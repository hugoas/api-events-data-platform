"""Publish validated Gold snapshots into a standalone, read-only analytics catalog."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import duckdb

from src.config import Settings
from src.utils import log_status

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


CONTRACT_VERSION = 1
SQL_ROOT = Path(__file__).resolve().parents[1] / "sql"
METRICS = "api_daily_metrics"
AUDIT = "api_call_audit"
CONTRACTS = {
    METRICS: {
        "data": "DATE", "idEmpresa": "VARCHAR", "app_id": "BIGINT", "app_homologado": "BOOLEAN",
        "plano": "VARCHAR", "resource": "VARCHAR", "method": "VARCHAR", "api_version": "VARCHAR",
        "status_code": "VARCHAR", "total_calls": "BIGINT", "avg_duration": "DOUBLE", "p95_duration": "DOUBLE",
    },
    AUDIT: {
        "transaction": "VARCHAR", "correlation_status": "VARCHAR", "data": "DATE", "response_date": "DATE",
        "request_timestamp": "TIMESTAMP WITH TIME ZONE", "response_timestamp": "TIMESTAMP WITH TIME ZONE",
        "httpStatusCode": "INTEGER", "period": "VARCHAR", "status_code": "VARCHAR", "duration": "DOUBLE",
        "duration_quality": "VARCHAR", "crosses_midnight": "BOOLEAN",
    },
}
LOGGER = logging.getLogger(__name__)


def _approved_report(
    directory: Path, versions: dict[str, int], table_ids: dict[str, str],
    receipt: dict[str, Any] | None, run_id: str | None, explicit: Path | None,
) -> dict[str, Any]:
    """Find successful Gold DQ evidence for this exact snapshot pair and table identities."""
    from src.quality_rules import GOLD_AUDIT, GOLD_METRICS

    required = {"gold.snapshots"} | {
        f"gold.{table}.{name}"
        for table, specs in ((AUDIT, GOLD_AUDIT), (METRICS, GOLD_METRICS))
        for name, (_, severity, _) in specs.items() if severity == "ERROR"
    }
    paths = [explicit] if explicit else sorted(
        directory.glob("*.json"), key=lambda path: (path.stat().st_mtime_ns, path.name), reverse=True,
    )
    for path in paths:
        try:
            report = json.loads(path.read_text(encoding="utf-8"))
            if report["gate"] not in ("all", "gold"):
                continue
            if run_id and (report["gate"] != "gold" or report["run_id"] != run_id):
                continue
            summary = report["summary"]
            if summary["blocking_failures"] or summary["blocking_not_run"]:
                continue
            versions_match = all(report["source_versions"][f"gold.{name}"] == version
                                 for name, version in versions.items())
            identities_match = all(report["source_table_ids"][f"gold.{name}"] == identity
                                   for name, identity in table_ids.items())
            if not versions_match or not identities_match:
                continue
            if receipt and any(report["source_versions"][f"silver.{name}"] != version
                               for name, version in receipt["silver_versions"].items()):
                continue
            outcomes = {check["check_id"]: check for check in report["checks"]}
            if any(outcomes[name]["status"] != "PASS" or outcomes[name]["severity"] != "ERROR"
                   for name in required):
                continue
            return report
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            continue
    raise ValueError("No successful quality report for the requested Gold snapshots")


def _inspect(connection: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    metrics_rows, metric_calls = connection.execute(
        "SELECT count(*), coalesce(sum(total_calls), 0) FROM api_daily_metrics",
    ).fetchone()
    audit_rows, unique_transactions, matched = connection.execute(
        """SELECT count(*), count(DISTINCT transaction),
                  count(*) FILTER (WHERE correlation_status = 'MATCHED') FROM api_call_audit""",
    ).fetchone()
    if metric_calls != matched or unique_transactions != audit_rows:
        raise ValueError("Serving counts do not reconcile")
    differences = connection.execute("""
        WITH metrics AS (
            SELECT data, status_code, sum(total_calls) AS calls FROM api_daily_metrics GROUP BY ALL
        ), audit AS (
            SELECT data, status_code, count(*) AS calls FROM api_call_audit
            WHERE correlation_status = 'MATCHED' GROUP BY ALL
        )
        SELECT count(*) FROM (
            (SELECT * FROM metrics EXCEPT ALL SELECT * FROM audit)
            UNION ALL
            (SELECT * FROM audit EXCEPT ALL SELECT * FROM metrics)
        )
    """).fetchone()[0]
    if differences:
        raise ValueError("Serving date/status groups do not reconcile")
    digests = {}
    for table, contract in CONTRACTS.items():
        schema = {row[0]: row[1] for row in connection.execute(f"DESCRIBE {table}").fetchall()}
        if schema != contract:
            raise ValueError("Serving data types or projection changed")
        digests[table] = connection.execute(
            f"""SELECT sha256(coalesce(string_agg(row_hash, '' ORDER BY row_hash), ''))
                FROM (SELECT sha256(to_json(record)) AS row_hash FROM {table} AS record)""",
        ).fetchone()[0]
    views = connection.execute("""
        SELECT view_name, sql FROM duckdb_views() WHERE NOT internal
        AND view_name IN ('matched_calls', 'global_latency') ORDER BY view_name
    """).fetchall()
    if len(views) != 2:
        raise ValueError("Serving view contract is incomplete")
    digests["views"] = hashlib.sha256(json.dumps(views).encode()).hexdigest()
    return {"metrics_rows": metrics_rows, "audit_rows": audit_rows, "total_calls": matched, "digests": digests}


def _existing(path: Path, source: dict[str, Any], approved: dict[str, int]) -> dict[str, Any] | None:
    if not path.exists():
        return None
    with duckdb.connect(str(path), read_only=True) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        try:
            rows = connection.execute("""
                SELECT publication_id, contract_version, source_snapshots, cardinalities, validation_result
                FROM serving_metadata
            """).fetchall()
            if len(rows) != 1:
                return None
            publication, contract, snapshots, cardinalities, validation = rows[0]
            if contract != CONTRACT_VERSION or json.loads(snapshots) != source:
                return None
            metadata = json.loads(validation)
            observed = _inspect(connection)
            if (observed["digests"] != metadata["digests"]
                    or any(observed[key] != value for key, value in json.loads(cardinalities).items())
                    or any(observed[key] != value for key, value in approved.items())):
                return None
            return {"publication_id": publication,
                    **{key: observed[key] for key in ("metrics_rows", "audit_rows", "total_calls")}}
        except (ValueError, KeyError, TypeError, duckdb.CatalogException, duckdb.BinderException):
            return None


def _build_database(
    path: Path, parquet: dict[str, Path], source: dict[str, Any], report: dict[str, Any], expected: dict[str, int],
) -> dict[str, Any]:
    publication_id = uuid4().hex
    with duckdb.connect(str(path)) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.execute("BEGIN")
        for table, columns in CONTRACTS.items():
            projection = ", ".join(f'CAST("{name}" AS {kind}) AS "{name}"' for name, kind in columns.items())
            connection.execute(
                f"CREATE TABLE {table} AS SELECT {projection} FROM read_parquet(?)",
                [str(parquet[table] / "*.parquet")],
            )
        connection.execute((SQL_ROOT / "views.sql").read_text(encoding="utf-8"))
        observed = _inspect(connection)
        if any(observed[key] != value for key, value in expected.items()):
            raise ValueError("Serving output differs from the validated Gold snapshots")
        cardinalities = {key: observed[key] for key in ("metrics_rows", "audit_rows", "total_calls")}
        validation = {"status": "PASS", "quality_summary": report["summary"], "digests": observed["digests"]}
        connection.execute("""
            CREATE TABLE serving_metadata (
                publication_id VARCHAR, published_at TIMESTAMPTZ, contract_version INTEGER,
                source_snapshots JSON, quality_report_id VARCHAR, quality_run_id VARCHAR,
                cardinalities JSON, validation_result JSON
            )
        """)
        connection.execute("INSERT INTO serving_metadata VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [
            publication_id, datetime.now(timezone.utc), CONTRACT_VERSION, json.dumps(source),
            report["report_id"], report["run_id"], json.dumps(cardinalities), json.dumps(validation),
        ])
        connection.execute("COMMIT")
        connection.execute("CHECKPOINT")
    return {"publication_id": publication_id, **cardinalities}


def publish(
    spark: "SparkSession", settings: Settings, *, receipt: dict[str, Any] | None = None,
    run_id: str | None = None, quality_report: Path | None = None,
) -> dict[str, Any]:
    """Read versioned Delta snapshots and atomically replace one local DuckDB file."""
    import fcntl

    from delta.tables import DeltaTable

    from src.data_quality import _report_directory

    started = perf_counter()
    target = settings.serving_db_path.resolve()
    for source_path in (settings.bronze_table_path, settings.silver_root, settings.gold_root, settings.input_path):
        source_path = source_path.resolve()
        if target == source_path or source_path in target.parents or target in source_path.parents:
            raise ValueError("Serving path overlaps an upstream path")
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.with_suffix(target.suffix + ".lock").open("ab") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        versions, table_ids = {}, {}
        for name in CONTRACTS:
            table = DeltaTable.forPath(spark, str(settings.gold_root / name))
            version = receipt["gold_versions"][name] if receipt else table.history(1).first().version
            if type(version) is not int or version < 0:
                raise ValueError("Invalid Gold version")
            versions[name] = version
            table_ids[name] = table.detail().first().id
        if run_id and receipt is None:
            raise ValueError("An Airflow publication requires the current run receipt")
        report = _approved_report(_report_directory(settings, None), versions, table_ids, receipt, run_id, quality_report)
        source = {name: {"table_id": table_ids[name], "version": versions[name]} for name in CONTRACTS}
        checks = {check["check_id"]: check["observed_value"] for check in report["checks"]}
        expected = {
            "audit_rows": checks["gold.api_call_audit.reconciliation"]["transactions"],
            "total_calls": checks["gold.api_daily_metrics.reconciliation"]["total_calls"],
        }
        if target.with_suffix(target.suffix + ".wal").exists():
            raise ValueError("Serving destination has an active WAL")
        current = _existing(target, source, expected)
        if current is None:
            with TemporaryDirectory(prefix=".serving-", dir=target.parent) as temporary:
                work = Path(temporary)
                parquet = {}
                for name, columns in CONTRACTS.items():
                    frame = spark.read.format("delta").option("versionAsOf", versions[name]).load(
                        str(settings.gold_root / name),
                    ).select(*columns)
                    expected["metrics_rows" if name == METRICS else "audit_rows"] = rows = frame.count()
                    if name == AUDIT and rows != checks["gold.api_call_audit.reconciliation"]["transactions"]:
                        raise ValueError("Gold audit row count changed")
                    parquet[name] = work / name
                    frame.write.option("parquet.outputTimestampType", "TIMESTAMP_MICROS").parquet(str(parquet[name]))
                candidate = work / target.name
                current = _build_database(candidate, parquet, source, report, expected)
                candidate.chmod(0o640)
                os.replace(candidate, target)
            action = "published"
        else:
            action = "unchanged"
        return {
            **current, "action": action, "versions": versions, "bytes": target.stat().st_size,
            "elapsed_seconds": round(perf_counter() - started, 3),
        }


def query_database(path: Path, sql_path: Path) -> list[dict[str, Any]]:
    """Execute local read-only SELECT examples without importing Spark."""
    sql = sql_path.read_text(encoding="utf-8")
    results = []
    with duckdb.connect(str(path), read_only=True) as connection:
        connection.execute("SET TimeZone = 'UTC'")
        connection.execute("SET enable_external_access = false")
        for statement in connection.extract_statements(sql):
            if statement.type != duckdb.StatementType.SELECT:
                raise ValueError("SQL examples must be read-only SELECT statements")
            relation = connection.sql(statement.query)
            columns = relation.columns
            if any(str(kind) == "TIMESTAMP WITH TIME ZONE" for kind in relation.types):
                # Serialize timezone-aware values in DuckDB so the CLI needs no Python timezone add-on.
                select_sql = statement.query.rstrip().removesuffix(";")
                serialized = connection.sql(f"SELECT to_json(serving_result) FROM (\n{select_sql}\n) AS serving_result")
                rows = [tuple(json.loads(value).values()) for (value,) in serialized.fetchall()]
            else:
                rows = relation.fetchall()
            results.append({"columns": columns, "rows": rows})
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    publisher = commands.add_parser("publish")
    publisher.add_argument("--quality-report", type=Path)
    consumer = commands.add_parser("query")
    consumer.add_argument("--sql-file", type=Path, default=SQL_ROOT / "queries.sql")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        settings = Settings.from_env()
        if args.command == "query":
            for index, result in enumerate(query_database(settings.serving_db_path, args.sql_file), 1):
                print(json.dumps({"query": index, **result}, ensure_ascii=False, default=str))
            return 0
        from src.spark_session import create_spark_session

        raw_receipt = os.getenv("GOLD_RUN_RECEIPT")
        spark = create_spark_session("publish-duckdb-serving", settings)
        try:
            result = publish(
                spark, settings, receipt=json.loads(raw_receipt) if raw_receipt else None,
                run_id=os.getenv("AIRFLOW_CTX_DAG_RUN_ID"), quality_report=args.quality_report,
            )
        finally:
            spark.stop()
        log_status(LOGGER, "succeeded", event="serving_publication", **result)
        return 0
    except Exception as error:
        log_status(LOGGER, "failed", event="serving_publication", error_type=type(error).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
