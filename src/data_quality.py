"""Operational quality gates and append-only JSON reporting."""

import argparse
import hashlib
import json
import logging
import os
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryFile
from time import perf_counter
from typing import Any, Iterable
from uuid import uuid4

from src.config import Settings
from src.utils import log_status


LOGGER = logging.getLogger(__name__)
SILVER_NAMES = ("api_request", "api_response")


@dataclass(frozen=True)
class Rule:
    check_id: str
    layer: str
    table_name: str
    dimension: str
    severity: str
    message: str


@dataclass(frozen=True)
class CheckResult:
    rule: Rule
    status: str
    observed_value: Any
    expected_value: Any
    affected_records: int | None
    checked_at: str | None


class Report:
    """Collect rule outcomes and persist them without replacing earlier runs."""

    def __init__(self, run_id: str, gate: str) -> None:
        self.run_id = run_id
        self.gate = gate
        self.started = perf_counter()
        self.report_id = uuid4().hex
        self.versions: dict[str, int] = {}
        self.table_ids: dict[str, str] = {}
        self.results: list[CheckResult] = []

    def add(
        self, rule: Rule, observed: Any, expected: Any, *, passed: bool = True, affected: int | None = None,
    ) -> None:
        """Record an executed check with explicitly defined success."""
        self.results.append(CheckResult(
            rule, "PASS" if passed else "FAIL", observed, expected, affected,
            datetime.now(timezone.utc).isoformat(),
        ))

    def skip_pending(self, rules: Iterable[Rule], reason: str) -> None:
        """Mark checks prevented by missing or incompatible prerequisites."""
        complete = {result.rule.check_id for result in self.results}
        self.results.extend(CheckResult(rule, "NOT_RUN", reason, None, None, None)
                            for rule in rules if rule.check_id not in complete)

    def document(self) -> dict[str, Any]:
        """Return a JSON-safe summary and ordered check results."""
        failures = [item for item in self.results if item.status == "FAIL"]
        skipped = [item for item in self.results if item.status == "NOT_RUN"]
        summary = {
            "executed": len(self.results) - len(skipped),
            "passed": sum(item.status == "PASS" for item in self.results),
            "blocking_failures": sum(item.rule.severity == "ERROR" for item in failures),
            "warnings": sum(item.rule.severity == "WARNING" for item in failures),
            "not_run": len(skipped),
            "blocking_not_run": sum(item.rule.severity == "ERROR" for item in skipped),
        }
        return {
            "report_id": self.report_id, "run_id": self.run_id, "gate": self.gate,
            "source_versions": self.versions, "source_table_ids": self.table_ids,
            "duration_seconds": round(perf_counter() - self.started, 3),
            "summary": summary, "checks": [
                {**asdict(item.rule), **{key: value for key, value in asdict(item).items() if key != "rule"},
                 "run_id": self.run_id, "source_versions": self.versions}
                for item in self.results
            ],
        }

    def save(self, directory: Path) -> tuple[Path, dict[str, Any]]:
        """Publish a uniquely named JSON report with no replacement of prior files."""
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{self.gate}-{self.report_id}.json"
        temporary = target.with_suffix(".tmp")
        document = self.document()
        try:
            with temporary.open("x", encoding="utf-8") as stream:
                json.dump(document, stream, ensure_ascii=False, allow_nan=False, indent=2)
                stream.write("\n")
            os.link(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)
        return target, document


SOURCE = Rule("landing.source", "landing", "landing", "availability", "ERROR",
              "A entrada configurada deve ser legível, não vazia e separada das saídas graváveis.")


def validate_source(settings: Settings) -> dict[str, Any]:
    """Check required runtime configuration, storage writes and input readability."""
    for name in ("DATA_INPUT_PATH", "DATA_LAKE_ROOT", "PYSPARK_PYTHON"):
        if not os.environ.get(name):
            raise ValueError(f"Missing required setting: {name}")
    interpreter = Path(os.environ["PYSPARK_PYTHON"])
    if not interpreter.is_file() or not os.access(interpreter, os.X_OK):
        raise ValueError("Configured pipeline interpreter is unavailable")
    if not settings.input_path.is_file():
        raise ValueError("Input is not a readable regular file")

    source = settings.input_path.resolve()
    targets = tuple(path.resolve() for path in (
        settings.bronze_table_path, settings.silver_root, settings.gold_root,
    ))
    for index, path in enumerate(targets):
        if path == source or path in source.parents:
            raise ValueError("Input overlaps an output path")
        if any(path == earlier or path in earlier.parents or earlier in path.parents for earlier in targets[:index]):
            raise ValueError("Layer paths overlap")
        directory = next(parent for parent in (path, *path.parents) if parent.exists())
        with TemporaryFile(dir=directory) as probe:
            probe.write(b"ok")
            probe.flush()

    digest = hashlib.sha256()
    size = 0
    nonblank = False
    with source.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
            size += len(block)
            nonblank = nonblank or bool(block.strip())
        if not nonblank or size != os.fstat(stream.fileno()).st_size:
            raise ValueError("Input is empty, blank, or changed during validation")
    return {"input_bytes": size, "file_hash": digest.hexdigest()}


def forward_gold_receipt(lines: Iterable[str]) -> dict[str, dict[str, int]]:
    """Forward Gold CLI logs and return only four version numbers for XCom."""
    receipt = None
    for line in lines:
        print(line, end="", flush=True)
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("event") == "gold_transform" and message.get("status") == "succeeded":
            receipt = {
                "silver_versions": {name: message["silver_versions"][name] for name in SILVER_NAMES},
                "gold_versions": {
                    "api_call_audit": message["audit_delta"]["version"],
                    "api_daily_metrics": message["metrics_delta"]["version"],
                },
            }
    if receipt is None:
        raise ValueError("Missing successful Gold publication report")
    return receipt


def _report_directory(settings: Settings, override: Path | None) -> Path:
    directory = (override or Path(os.getenv("DQ_REPORT_DIR", str(settings.lake_root / "quality_reports")))).resolve()
    for path in (settings.bronze_table_path, settings.silver_root, settings.gold_root):
        table = path.resolve()
        if directory == table or directory in table.parents or table in directory.parents:
            raise ValueError("Report path overlaps a business table")
    return directory


def main() -> int:
    """Run and report a gate, returning nonzero on failed or skipped ERROR rules."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gate", choices=("source", "bronze", "silver", "gold", "all", "gold-receipt"))
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    gate = args.gate
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if gate == "gold-receipt":
        try:
            print(json.dumps(forward_gold_receipt(sys.stdin)), flush=True)
            return 0
        except (ValueError, KeyError, TypeError) as error:
            log_status(LOGGER, "failed", event="orchestration_validation", gate=gate,
                       error_type=type(error).__name__)
            return 1

    report = Report(args.run_id or os.getenv("AIRFLOW_CTX_DAG_RUN_ID") or uuid4().hex, gate)
    try:
        settings = Settings.from_env()
        directory = _report_directory(settings, args.report_dir)
        if gate in ("source", "all"):
            try:
                report.add(SOURCE, validate_source(settings), "readable input and writable output paths")
            except (OSError, ValueError) as error:
                report.add(SOURCE, type(error).__name__, "readable input and writable output paths", passed=False)
        if gate != "source":
            from src.quality_rules import evaluate
            from src.spark_session import create_spark_session

            spark = create_spark_session(f"validate-{gate}", settings)
            try:
                evaluate(spark, settings, report, gate, os.getenv("GOLD_RUN_RECEIPT"))
            finally:
                spark.stop()
        path, document = report.save(directory)
        summary = document["summary"]
        blocked = bool(summary["blocking_failures"] or summary["blocking_not_run"])
        print(f"DQ {gate}: {summary['passed']}/{summary['executed']} PASS | "
              f"{summary['blocking_failures']} ERROR | {summary['warnings']} WARNING | "
              f"{summary['not_run']} NOT_RUN | {document['duration_seconds']} s | {path.name}", flush=True)
        log_status(LOGGER, "failed" if blocked else "succeeded", event="orchestration_validation",
                   gate=gate, run_id=report.run_id, report_id=report.report_id, **summary)
        return int(blocked)
    except Exception as error:
        log_status(LOGGER, "failed", event="orchestration_validation", gate=gate,
                   error_type=type(error).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
