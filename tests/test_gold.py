"""Gold correlation, metric rules and Delta replacement integration tests."""

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DecimalType, DoubleType, IntegerType, LongType,
    StringType, StructField, StructType, TimestampType,
)

from src.gold import build_gold, correlate_calls, daily_metrics, http_status_label, validate_transactions
from src.schemas import GOLD_AUDIT_SCHEMA, GOLD_METRICS_SCHEMA


COMMON = [
    StructField(name, StringType()) for name in (
        "transaction", "record_id", "idEmpresa", "resource", "action", "method",
        "path", "api_version", "environment", "ip", "host",
    )
] + [StructField("event_date", DateType()), StructField("event_timestamp", TimestampType())]
REQUEST = StructType(COMMON + [
    StructField("app_id", LongType()), StructField("app_homologado", BooleanType()),
    StructField("plano", StringType()), StructField("startTime", DecimalType(26, 9)),
])
RESPONSE = StructType(COMMON + [
    StructField("endTime", DecimalType(26, 9)), StructField("httpStatusCode", IntegerType()),
    StructField("period", StringType()), StructField("limit", IntegerType()),
    StructField("duration", DoubleType()),
])
DAY_1 = date(2026, 7, 26)
DAY_2 = date(2026, 7, 27)
TIMESTAMP = datetime(2026, 7, 27, 3, 0, 0, 123456, tzinfo=timezone.utc)


def _events(spark: SparkSession, rows: list[dict[str, Any]], *, response: bool = False) -> DataFrame:
    defaults = {
        "idEmpresa": "123", "resource": "Products", "action": "Read", "method": "GET",
        "path": "/products/{id}", "api_version": "v3", "environment": "api",
        "ip": "192.0.2.1", "host": "host.example", "event_date": DAY_1, "event_timestamp": TIMESTAMP,
    }
    defaults.update(
        {"endTime": Decimal("1001"), "httpStatusCode": 200, "duration": 1.0}
        if response else {"startTime": Decimal("1000")}
    )
    side = "res" if response else "req"
    return spark.createDataFrame(
        [defaults | {"record_id": f"{side}-{row['transaction']}"} | row for row in rows],
        RESPONSE if response else REQUEST,
    )


def test_http_labels(spark: SparkSession) -> None:
    """Map the contract statuses and keep invalid 429 windows out of labels."""
    examples = [
        (200, None, "200 - OK"), (201, None, "201 - Created"), (204, None, "204 - No Content"),
        (400, None, "400 - Bad Request"), (401, None, "401 - Unauthorized"), (404, None, "404 - Not Found"),
        (500, None, "500 - Internal Server Error"), (503, None, "503 - Service Unavailable"),
        (429, "segundo", "429 - Too Many Requests - segundo"),
        (429, "minuto", "429 - Too Many Requests - minuto"),
        (429, "hora", "429 - Too Many Requests - hora"),
        (429, "dia", "429 - Too Many Requests"), (429, None, "429 - Too Many Requests"),
        (418, None, "Não mapeado"), (None, None, "Não mapeado"),
    ]
    frame = spark.createDataFrame(examples, "code INT, period STRING, expected STRING")
    mismatch = frame.where(http_status_label(F.col("code"), F.col("period")) != F.col("expected"))
    assert mismatch.count() == 0


@pytest.mark.parametrize("keys", [[("x",), ("x",)], [(None,)]])
def test_invalid_silver_keys(spark: SparkSession, keys: list[tuple[str | None]]) -> None:
    """Stop before the join on many-to-many risk or on a null key."""
    frame = spark.createDataFrame(keys, "transaction STRING")
    with pytest.raises(ValueError, match="null or duplicate"):
        validate_transactions(frame, "api_request")


def test_gold_metrics_and_duration_quality(spark: SparkSession) -> None:
    """Count all matched calls and calculate latency only for usable durations."""
    options = [
        (1.0, Decimal("1001"), "VALID"),
        (2.0, Decimal("1002"), "VALID"),
        (3.0, Decimal("1003"), "VALID"),
        (None, Decimal("1001"), "NULL_DURATION"),
        (-1.0, Decimal("999"), "NEGATIVE_DURATION"),
        (9.0, Decimal("1001"), "INCONSISTENT_DURATION"),
        (float("nan"), Decimal("1001"), "NON_FINITE_DURATION"),
        (float("inf"), Decimal("1001"), "NON_FINITE_DURATION"),
        (1.0, None, "MISSING_EPOCH"),
    ]
    requests = _events(spark, [{"transaction": str(i)} for i in range(len(options))])
    responses = _events(spark, [
        {"transaction": str(i), "duration": duration, "endTime": end, "httpStatusCode": 429}
        for i, (duration, end, _) in enumerate(options)
    ], response=True)
    audit = correlate_calls(requests, responses, 1e-6)
    quality = {row.transaction: row.duration_quality
               for row in audit.select("transaction", "duration_quality").collect()}
    assert quality == {str(i): expected for i, (_, _, expected) in enumerate(options)}
    metrics = daily_metrics(audit, 10000).first()
    assert metrics.total_calls == len(options)
    assert metrics.avg_duration == 2.0 and metrics.p95_duration == 3.0
    assert metrics.app_id is None and metrics.app_homologado is None and metrics.plano is None
    assert metrics.status_code == "429 - Too Many Requests"
    assert audit.where("invalid_rate_limit_period").count() == len(options)
    invalid_only = daily_metrics(audit.where("duration_quality <> 'VALID'"), 10000).first()
    assert invalid_only.avg_duration is None and invalid_only.p95_duration is None


def test_gold_delta_lifecycle(spark: SparkSession, tmp_path: Path) -> None:
    """Publish, resolve both orphan directions, remove stale groups and replay."""
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    request_path, response_path = silver / "api_request", silver / "api_response"
    req_initial = [{"transaction": "both"}, {"transaction": "req"}]
    res_initial = [
        {"transaction": "both", "event_date": DAY_2, "idEmpresa": "999", "resource": "Other"},
        {"transaction": "res", "httpStatusCode": 404},
    ]
    _events(spark, req_initial).write.format("delta").save(str(request_path))
    _events(spark, res_initial, response=True).write.format("delta").save(str(response_path))

    first = build_gold(spark, silver, gold)
    assert first["silver_versions"] == {"api_request": 0, "api_response": 0}
    assert (first["transactions"], first["MATCHED"], first["REQUEST_ONLY"], first["RESPONSE_ONLY"]) == (3, 1, 1, 1)
    assert first["cross_midnight"] == first["total_calls"] == first["metric_rows"] == 1
    assert first["audit_delta"] == first["metrics_delta"] == {"version": 0, "commits": 1}
    assert first["common_field_mismatches"] == {"idEmpresa": 1, "resource": 1}
    audit_path, metrics_path = str(gold / "api_call_audit"), str(gold / "api_daily_metrics")
    audit = spark.read.format("delta").load(audit_path)
    assert audit.schema.simpleString() == GOLD_AUDIT_SCHEMA.simpleString()
    joined = audit.where("correlation_status = 'MATCHED'").first()
    assert joined.data == DAY_1 and joined.response_date == DAY_2
    assert (joined.request_record_id, joined.response_record_id) == ("req-both", "res-both")
    assert joined.idEmpresa == "123" and joined.resource == "Products"
    assert DeltaTable.forPath(spark, metrics_path).detail().first().partitionColumns == ["data"]
    assert (gold / "api_daily_metrics" / "data=2026-07-26").is_dir()

    requests = [
        {"transaction": "both", "event_date": DAY_2, "app_id": 10},
        req_initial[1], {"transaction": "res", "event_date": DAY_2},
    ]
    responses = [*res_initial, {
        "transaction": "req", "event_date": DAY_2, "httpStatusCode": 201,
        "duration": 2.0, "endTime": Decimal("1002"),
    }]
    _events(spark, requests).write.format("delta").mode("overwrite").save(str(request_path))
    _events(spark, responses, response=True).write.format("delta").mode("overwrite").save(str(response_path))
    changed = build_gold(spark, silver, gold)
    assert changed["silver_versions"] == {"api_request": 1, "api_response": 1}
    assert changed["audit_delta"] == changed["metrics_delta"] == {"version": 1, "commits": 1}
    assert (changed["MATCHED"], changed["REQUEST_ONLY"], changed["RESPONSE_ONLY"]) == (3, 0, 0)
    assert changed["daily_calls"] == {str(DAY_1): 1, str(DAY_2): 2}
    metrics = spark.read.format("delta").load(metrics_path)
    assert metrics.schema.simpleString() == GOLD_METRICS_SCHEMA.simpleString()
    surviving = {(row.data, row.app_id, row.status_code): row.total_calls for row in metrics.collect()}
    assert surviving == {
        (DAY_2, 10, "200 - OK"): 1, (DAY_1, None, "201 - Created"): 1, (DAY_2, None, "404 - Not Found"): 1,
    }
    assert changed["avg_duration"] == pytest.approx(4 / 3) and changed["p95_duration"] == 2.0
    replay = build_gold(spark, silver, gold)
    assert replay["audit_delta"] == replay["metrics_delta"] == {"version": 1, "commits": 0}
    for path in (request_path, response_path):
        assert DeltaTable.forPath(spark, str(path)).history(1).first().version == 1
