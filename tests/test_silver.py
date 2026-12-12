"""Silver invariants using an isolated append-only Bronze Delta fixture."""

import hashlib
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F

from src.bronze import parse_event
from src.schemas import BRONZE_SCHEMA
from src.silver import build_silver, select_winners, semantic_hash


def test_semantic_hash() -> None:
    """Normalize formatting, nested object order and numeric representation losslessly."""
    assert semantic_hash('{"b": [1.0, {"a": 0}], "a": "x"}') == semantic_hash(
        '{"a":"x","b":[1e0,{"a":-0.0}]}',
    )
    assert semantic_hash('{"n":123456789012345678901234567890}') != semantic_hash(
        '{"n":123456789012345678901234567891}',
    )
    assert semantic_hash('{"n":"1"}') != semantic_hash('{"n":1}')
    assert semantic_hash('{"a":[1,2]}') != semantic_hash('{"a":[2,1]}')


def _payload(
    transaction: str, stamp: str, *, env: str = "api", response: bool = False, app: bool = False,
) -> dict[str, Any]:
    integration = {
        "resource": "Products", "action": "ReadProduct", "method": "GET",
        "path": "/products/{id}", "api_version": "v3",
    }
    if response:
        data = {"endTime": 1785121200.654321, "httpStatusCode": 429, "period": "minuto", "limit": 120}
        integration["duration"] = 0.073272096
    else:
        data = {"startTime": 1785121199.123456, "usuario": {"id": 0}, "parameters": {"id": "0007"}}
        if app:
            data.update(aplicativo={"id": 3000000000, "homologado": False}, plano={"nome": "Standard"})
    return {
        "action": "API - Response" if response else "API - Request",
        "date": stamp, "transaction": transaction, "environment": env,
        "host": "example.test", "ip": "192.0.2.1", "userIdentifier": {"value": "000123"},
        "integration": {"in": integration}, "data": data,
    }


def _rows(payloads: list[bytes], file_hash: str) -> list[tuple]:
    rows = []
    for number, raw in enumerate(payloads, start=1):
        metadata = parse_event(raw)
        rows.append((
            hashlib.sha256(f"{file_hash}:{number}".encode()).hexdigest(),
            hashlib.sha256(raw).hexdigest(), file_hash, f"{file_hash[0]}.jsonl",
            number, file_hash, raw, *metadata[:-1], datetime(2026, 12, 9, tzinfo=timezone.utc),
            not metadata.validation_errors, metadata.validation_errors,
        ))
    return rows


def _raw(payload: dict[str, Any], **options: Any) -> bytes:
    return json.dumps(payload, **options).encode()


def test_silver_delta_lifecycle(spark: SparkSession, tmp_path: Path) -> None:
    """Reconcile successive snapshots and prove stable winners and lineage."""
    bronze_path, requests, responses = (tmp_path / name for name in ("bronze", "api_request", "api_response"))
    request_key, tie_key, new_key = "a" * 32, "b" * 32, "c" * 32
    before = "2026-07-26T23:59:59.123456-03:00"
    after = "2026-07-27T00:00:00.654321-03:00"
    original = _payload(request_key, before)
    tie_high = _payload(tie_key, before)
    first_rows = _rows([
        _raw(original), _raw(original), _raw(original, sort_keys=True, indent=1), _raw(tie_high),
        _raw(_payload(request_key, after, response=True)),
        _raw(_payload(request_key, after, env="q-api", app=True)), b"{broken",
    ], "f" * 64)
    first = spark.createDataFrame(first_rows, BRONZE_SCHEMA)
    first.write.format("delta").partitionBy("event_date").save(str(bronze_path))

    initial = build_silver(spark, bronze_path, requests, "api_request")
    assert (initial["candidate_count"], initial["selected_rows"], initial["inserted_rows"]) == (4, 2, 2)
    assert (initial["exact_duplicate_count"], initial["semantic_duplicate_count"]) == (1, 1)
    assert initial["divergent_payload_count"] == 0
    initial_request = spark.read.format("delta").load(str(requests)).where(
        F.col("transaction") == request_key,
    ).first()
    assert initial_request.source_file == "f.jsonl" and initial_request.line_number == 1
    assert initial_request.app_id is None
    assert initial_request.app_homologado is None and initial_request.plano is None
    assert initial_request.user_id == 0 and initial_request.idEmpresa == "000123"
    assert initial_request.startTime == Decimal("1785121199.123456")
    assert json.loads(initial_request.parameters) == {"id": "0007"}
    assert initial_request.event_type == "API - Request" and initial_request.action == "ReadProduct"
    assert initial_request.resource == "Products" and initial_request.method == "GET"
    assert initial_request.path == "/products/{id}" and initial_request.api_version == "v3"

    response_result = build_silver(spark, bronze_path, responses, "api_response")
    assert response_result["selected_rows"] == 1
    response = spark.read.format("delta").load(str(responses)).first()
    assert response.event_type == "API - Response" and response.environment == "api"
    assert response.endTime == Decimal("1785121200.654321")
    assert (response.httpStatusCode, response.duration, response.period, response.limit) == (
        429, 0.073272096, "minuto", 120,
    )

    latest = _payload(request_key, after, app=True)
    tie_low = _payload(tie_key, before, app=True)
    later_rows = _rows([
        _raw(latest), _raw(tie_low), _raw(_payload(new_key, before)),
    ], "1" * 64)
    spark.createDataFrame(later_rows, BRONZE_SCHEMA).write.format("delta").mode("append").save(str(bronze_path))
    update = build_silver(spark, bronze_path, requests, "api_request")
    assert (update["inserted_rows"], update["updated_rows"], update["selected_rows"]) == (1, 2, 3)
    assert update["divergent_payload_count"] == update["conflicting_transactions"] == 2
    assert update["bronze_version"] == 1

    # A late, older event changes the audit counters but keeps the same survivor.
    late_rows = _rows([_raw(_payload(request_key, "2026-07-25T12:00:00-03:00", app=True))], "0" * 64)
    spark.createDataFrame(late_rows, BRONZE_SCHEMA).write.format("delta").mode("append").save(str(bronze_path))
    late = build_silver(spark, bronze_path, requests, "api_request")
    assert (late["inserted_rows"], late["updated_rows"], late["selected_rows"]) == (0, 1, 3)
    assert late["divergent_payload_count"] == 3
    table = spark.read.format("delta").load(str(requests))
    survivors = {row.transaction: row for row in table.collect()}
    winner = survivors[request_key]
    assert winner.app_id == 3000000000 and winner.app_homologado is False and winner.environment == "api"
    assert winner.plano == "Standard" and winner.record_id == later_rows[0][0]
    assert winner.file_hash == "1" * 64 and winner.line_number == 1
    assert winner.event_date == date(2026, 7, 27)
    utc = table.where(F.col("transaction") == request_key).select(
        F.date_format("event_timestamp", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
    ).first()[0]
    assert utc == "2026-07-27 03:00:00.654321"
    assert survivors[tie_key].record_id == later_rows[1][0]
    assert survivors[new_key].record_id == later_rows[2][0]
    assert DeltaTable.forPath(spark, str(requests)).detail().first().partitionColumns == ["event_date"]
    assert (requests / "event_date=2026-07-27").is_dir()

    reversed_input = spark.createDataFrame(list(reversed(first_rows + later_rows + late_rows)), BRONZE_SCHEMA)
    reversed_selection = {
        row.transaction: row.record_id
        for row in select_winners(reversed_input, "api_request").select("transaction", "record_id").collect()
    }
    assert reversed_selection == {key: row.record_id for key, row in survivors.items()}
    replay = build_silver(spark, bronze_path, requests, "api_request")
    assert (replay["inserted_rows"], replay["updated_rows"], replay["commits"]) == (0, 0, 0)
    assert replay["version"] == late["version"]
    assert spark.read.format("delta").load(str(bronze_path)).count() == 11
