"""Serving publication lifecycle, snapshot evidence and independent SQL reads."""

from dataclasses import replace
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from delta.tables import DeltaTable
import duckdb
import pytest
from pyspark.sql import SparkSession

from src import serving
from src.config import Settings
from src.quality_rules import GOLD_AUDIT, GOLD_METRICS
from src.schemas import GOLD_AUDIT_SCHEMA, GOLD_METRICS_SCHEMA


def _fixture(spark: SparkSession, settings: Settings, day: date, *, overwrite: bool = False) -> Path:
    """Create tiny Gold snapshots and a corresponding gate report."""
    timestamp = datetime(2026, 7, 26, 3, 1, 2, 123456, tzinfo=timezone.utc)
    dimensions = {"data": day, "idEmpresa": "fixture", "status_code": "200 - OK"}
    audit = [
        dimensions | {"transaction": str(i), "correlation_status": "MATCHED", "duration": value,
                      "duration_quality": "VALID", "httpStatusCode": 200,
                      "request_timestamp": timestamp, "response_timestamp": timestamp,
                      "crosses_midnight": False}
        for i, value in enumerate((1.0, 2.0, 3.0))
    ] + [{"transaction": "response-only", "correlation_status": "RESPONSE_ONLY", "crosses_midnight": False}]
    metrics = [dimensions | {"total_calls": 3, "avg_duration": 2.0, "p95_duration": 3.0}]
    versions, identities, outcomes = {}, {}, []
    for name, values, schema, rules in (
        (serving.METRICS, metrics, GOLD_METRICS_SCHEMA, GOLD_METRICS),
        (serving.AUDIT, audit, GOLD_AUDIT_SCHEMA, GOLD_AUDIT),
    ):
        path = str(settings.gold_root / name)
        spark.createDataFrame(values, schema).write.format("delta").mode(
            "overwrite" if overwrite else "errorifexists",
        ).save(path)
        table = DeltaTable.forPath(spark, path)
        key = f"gold.{name}"
        versions[key] = table.history(1).first().version
        identities[key] = table.detail().first().id
        observed = {"total_calls": 3, "transactions": 4}
        outcomes.extend({"check_id": f"{key}.{rule}", "status": "PASS",
                         "severity": "ERROR", "observed_value": observed}
                        for rule, (_, severity, _) in rules.items() if severity == "ERROR")
    outcomes.append({"check_id": "gold.snapshots", "status": "PASS", "severity": "ERROR", "observed_value": {}})
    path = settings.lake_root / "quality_reports" / f"quality-{int(overwrite)}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "gate": "gold", "run_id": "fixture", "report_id": path.stem, "source_versions": versions,
        "source_table_ids": identities, "summary": {"blocking_failures": 0, "blocking_not_run": 0},
        "checks": outcomes,
    }), encoding="utf-8")
    return path


def test_query_serializes_timezone_without_python_addon(tmp_path: Path) -> None:
    """Keep the six fractional digits when a SQL file selects TIMESTAMPTZ directly."""
    database, query = tmp_path / "utc.duckdb", tmp_path / "utc.sql"
    with duckdb.connect(str(database)) as connection:
        connection.execute("CREATE TABLE example AS SELECT TIMESTAMPTZ '2026-07-26 03:01:02.123456+00' AS instant")
    query.write_text("SELECT instant FROM example;", encoding="utf-8")
    result = serving.query_database(database, query)[0]
    assert result["columns"] == ["instant"]
    assert datetime.fromisoformat(result["rows"][0][0]) == datetime(
        2026, 7, 26, 3, 1, 2, 123456, tzinfo=timezone.utc,
    )


def test_serving_lifecycle(spark: SparkSession, settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Publish, read without Spark, replay, recover from failure, and remove stale groups."""
    settings = replace(settings, lake_root=tmp_path)
    monkeypatch.setenv("SERVING_DB_PATH", str(tmp_path / "serving" / "test.duckdb"))
    day1, day2 = date(2026, 7, 26), date(2026, 7, 27)
    first_report = _fixture(spark, settings, day1)
    first = serving.publish(spark, settings, quality_report=first_report)
    path = settings.serving_db_path
    first_digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert (first["action"], first["metrics_rows"], first["audit_rows"], first["total_calls"]) == ("published", 1, 4, 3)
    assert serving.publish(spark, settings)["action"] == "unchanged"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == first_digest
    with duckdb.connect(str(path), read_only=True) as connection:
        count, median, disc, continuous = connection.execute("""
            SELECT matched_calls, avg_duration, p95_discrete, p95_continuous FROM global_latency
        """).fetchone()
        assert (count, median, disc) == (3, 2.0, 3.0)
        assert continuous == pytest.approx(2.9)
        assert connection.execute("""
            SELECT app_id, plano, p95_duration FROM api_daily_metrics
        """).fetchone() == (None, None, 3.0)
        assert connection.execute("""
            SELECT epoch_us(request_timestamp) FROM matched_calls LIMIT 1
        """).fetchone()[0] == 1785034862123456
        metadata = connection.execute("""
            SELECT source_snapshots, quality_report_id, contract_version FROM serving_metadata
        """).fetchone()
        assert metadata[1:] == (first_report.stem, 1)
        assert {entry["version"] for entry in json.loads(metadata[0]).values()} == {0}
    command = """
import sys
from src.serving import main
sys.argv = ["serving", "query"]
assert main() == 0
assert "pyspark" not in sys.modules
"""
    consumer = subprocess.run(
        [sys.executable, "-c", command], capture_output=True, text=True, check=True,
        env=os.environ | {"SERVING_DB_PATH": str(path)},
    )
    results = [json.loads(line) for line in consumer.stdout.splitlines()]
    assert len(results) == 11 and results[0]["rows"] == [[day1.isoformat(), 3]]

    next_report = _fixture(spark, settings, day2, overwrite=True)
    rejected = json.loads(next_report.read_text())
    rejected["summary"]["blocking_failures"] = 1
    blocked = next_report.with_name("blocked.json")
    blocked.write_text(json.dumps(rejected))
    with pytest.raises(ValueError, match="No successful quality report"):
        serving.publish(spark, settings, quality_report=blocked)
    with pytest.raises(ValueError, match="No successful quality report"):
        serving.publish(spark, settings, quality_report=first_report)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == first_digest

    def fail_replace(*args: object) -> None:
        raise OSError("Injected replacement failure")

    with monkeypatch.context() as context:
        context.setattr(serving.os, "replace", fail_replace)
        with pytest.raises(OSError, match="Injected"):
            serving.publish(spark, settings, quality_report=next_report)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == first_digest
    assert not list(path.parent.glob(".serving-*"))
    with duckdb.connect(str(path), read_only=True) as old_reader:
        retry = serving.publish(spark, settings, quality_report=next_report)
        assert old_reader.execute("SELECT data FROM api_daily_metrics").fetchone()[0] == day1
    assert retry["publication_id"] != first["publication_id"]
    with duckdb.connect(str(path), read_only=True) as connection:
        assert connection.execute("SELECT data FROM api_daily_metrics").fetchall() == [(day2,)]
    for name in serving.CONTRACTS:
        versions = DeltaTable.forPath(spark, str(settings.gold_root / name)).history().select("version").collect()
        assert sorted(row.version for row in versions) == [0, 1]
