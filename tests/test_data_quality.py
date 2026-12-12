"""Quality contract, process exits, and controlled rule violations."""

import json
import os
from pathlib import Path
import subprocess
import sys

from pyspark.sql import SparkSession

from src.data_quality import Report, Rule
from src.quality_rules import GOLD_METRICS, TableChecks, _metrics, _versions, Snapshot
from src.schemas import GOLD_AUDIT_SCHEMA, GOLD_METRICS_SCHEMA


def _checks(report: Report) -> dict:
    return {item["check_id"]: item for item in report.document()["checks"]}


def test_report_history_and_severity(tmp_path: Path) -> None:
    """Separate failed warnings from failed or unavailable blocking rules."""
    report = Report("same-run", "gold")
    warning = Rule("warning", "gold", "audit", "validity", "WARNING", "Synthetic warning")
    blocker = Rule("error", "gold", "audit", "integrity", "ERROR", "Synthetic error")
    unavailable = Rule("unavailable", "gold", "audit", "schema", "ERROR", "Synthetic dependency")
    report.add(warning, 3, 0, passed=False, affected=3)
    report.add(blocker, 1, 0, passed=False, affected=1)
    report.skip_pending([unavailable], "unavailable")
    old_path, document = report.save(tmp_path)
    assert document["summary"] == {
        "executed": 2, "passed": 0, "blocking_failures": 1, "warnings": 1, "not_run": 1, "blocking_not_run": 1,
    }
    data = _checks(report)
    assert data["error"]["status"] == "FAIL"
    assert data["unavailable"]["status"] == "NOT_RUN" and data["unavailable"]["checked_at"] is None
    assert data["warning"]["run_id"] == "same-run"
    new_path, _ = Report("same-run", "gold").save(tmp_path)
    assert old_path != new_path and len(list(tmp_path.glob("*.json"))) == 2


def test_source_cli_exit_and_report(tmp_path: Path) -> None:
    """An empty fixture blocks the CLI and a readable fixture passes on retry."""
    source = tmp_path / "source.jsonl"
    lake, reports = tmp_path / "lake", tmp_path / "reports"
    lake.mkdir()
    env = os.environ | {
        "DATA_INPUT_PATH": str(source), "DATA_LAKE_ROOT": str(lake), "PYSPARK_PYTHON": sys.executable,
    }
    command = [sys.executable, "-m", "src.data_quality", "source", "--report-dir", str(reports), "--run-id", "fixture"]
    source.write_bytes(b"")
    failed = subprocess.run(command, env=env, capture_output=True, check=False)
    assert failed.returncode == 1
    source.write_bytes(b'{"fixture":true}\n')
    passed = subprocess.run(command, env=env, capture_output=True, check=False)
    assert passed.returncode == 0
    docs = [json.loads(path.read_text(encoding="utf-8")) for path in reports.glob("*.json")]
    assert {item["checks"][0]["status"] for item in docs} == {"FAIL", "PASS"}
    assert all(item["run_id"] == "fixture" for item in docs)


def test_negative_gold_metrics(spark: SparkSession) -> None:
    """Duplicate nullable keys, zero calls and invalid latency must block."""
    from datetime import date

    key = {"transaction": "fixture", "data": date(2026, 7, 26), "idEmpresa": "fixture",
           "resource": "Products", "method": "GET", "api_version": "v3", "status_code": "200 - OK"}
    audit = spark.createDataFrame([
        key | {"correlation_status": "MATCHED", "duration_quality": "VALID", "duration": 1.0},
    ], GOLD_AUDIT_SCHEMA)
    frame = spark.createDataFrame([
        key | {"total_calls": 0, "avg_duration": -1.0, "p95_duration": 1.0},
        key | {"total_calls": 1, "avg_duration": 1.0, "p95_duration": 1.0},
    ], GOLD_METRICS_SCHEMA)
    report = Report("fixture", "gold")
    _metrics(frame, audit, TableChecks(report, "gold", "api_daily_metrics", GOLD_METRICS))
    checks = _checks(report)
    for rule in ("grain", "positive_calls", "reconciliation", "latency"):
        assert checks[f"gold.api_daily_metrics.{rule}"]["status"] == "FAIL"
    assert report.document()["summary"]["blocking_failures"] == 4


def test_snapshot_compatibility(spark: SparkSession) -> None:
    """A stale Silver receipt is blocked and a current replay receipt passes."""
    data = spark.createDataFrame([], "id INT")
    silver = {name: Snapshot(data, 2, [], None) for name in ("api_request", "api_response")}
    gold = {name: Snapshot(data, 0, [], None) for name in ("api_call_audit", "api_daily_metrics")}
    for version, status in ((1, "FAIL"), (2, "PASS")):
        report = Report("fixture", "gold")
        receipt = json.dumps({"silver_versions": {name: version for name in silver},
                              "gold_versions": {name: 0 for name in gold}})
        _versions(report, silver, gold, receipt)
        assert _checks(report)["gold.snapshots"]["status"] == status
