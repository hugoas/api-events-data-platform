"""Ingest immutable JSON Lines occurrences into the local Bronze Delta table."""

import argparse
import fcntl
import json
import logging
import math
import re
from datetime import date, datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any, NamedTuple

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from src.config import Settings
from src.schemas import BRONZE_SCHEMA, EVENT_METADATA_SCHEMA, RAW_LINE_SCHEMA
from src.spark_session import create_spark_session
from src.utils import log_status, read_file_lines


LOGGER = logging.getLogger(__name__)
REQUEST = "API - Request"
RESPONSE = "API - Response"
COMMON_REQUIRED = {
    "action": (str,), "date": (str,), "environment": (str,), "host": (str,),
    "ip": (str,), "transaction": (str,), "userIdentifier.value": (str,),
    **{f"integration.in.{name}": (str,) for name in
       ("resource", "action", "method", "path", "api_version")},
}
TYPE_REQUIRED = {
    REQUEST: {
        "data.startTime": (int, float), "data.usuario.id": (int,), "data.parameters": (dict,),
    },
    RESPONSE: {
        "data.endTime": (int, float), "data.httpStatusCode": (int,),
        "integration.in.duration": (int, float),
    },
}
TYPE_OPTIONAL = {
    REQUEST: {
        "data.aplicativo.id": (int,), "data.aplicativo.homologado": (bool,),
        "data.plano.nome": (str,),
    },
    RESPONSE: {"data.period": (str,), "data.limit": (int,)},
}


class EventMetadata(NamedTuple):
    """Extracted metadata and ordered validation codes for one raw record."""

    event_type: str | None
    transaction: str | None
    environment: str | None
    event_timestamp: datetime | None
    event_date: date | None
    validation_errors: list[str]


def _field(payload: dict[str, Any], path: str) -> Any:
    value: Any = payload
    for part in path.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def _finite_number(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Non-finite number")
    return number


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Repeated object key")
        result[key] = value
    return result


def parse_event(raw: bytes) -> EventMetadata:
    """Validate a UTF-8 JSON object without modifying its raw bytes."""
    if not raw.strip():
        return EventMetadata(None, None, None, None, None, ["blank_line"])
    try:
        payload = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_unique_object,
            parse_float=_finite_number, parse_constant=_finite_number,
        )
    except UnicodeDecodeError:
        return EventMetadata(None, None, None, None, None, ["invalid_utf8"])
    except (ValueError, RecursionError):
        return EventMetadata(None, None, None, None, None, ["invalid_or_ambiguous_json"])
    if not isinstance(payload, dict):
        return EventMetadata(None, None, None, None, None, ["json_root_not_object"])

    errors = []
    event_type, transaction, environment = (
        payload.get(name) if isinstance(payload.get(name), str) else None
        for name in ("action", "transaction", "environment")
    )
    if event_type not in TYPE_REQUIRED:
        errors.append("unknown_action")
    if environment not in ("api", "q-api"):
        errors.append("unknown_environment")
    if transaction is None or re.fullmatch(r"[0-9a-fA-F]{32}", transaction) is None:
        errors.append("invalid_transaction")
    company = _field(payload, "userIdentifier.value")
    if not isinstance(company, str) or re.fullmatch(r"[0-9]+", company) is None:
        errors.append("invalid_company_identifier")

    required = COMMON_REQUIRED | TYPE_REQUIRED.get(event_type, {})
    optional = TYPE_OPTIONAL.get(event_type, {})
    for path, types in (required | optional).items():
        value = _field(payload, path)
        if value is None:
            if path in required:
                errors.append(f"required:{path}")
        elif type(value) not in types or (isinstance(value, str) and not value.strip()):
            errors.append(f"type_or_empty:{path}")

    timestamp = business_date = None
    raw_date = payload.get("date")
    if isinstance(raw_date, str):
        try:
            local_time = datetime.fromisoformat(raw_date)
            if local_time.utcoffset() is not None:
                timestamp = local_time.astimezone(timezone.utc)
                business_date = local_time.date()
        except (ValueError, OverflowError):
            pass
    if timestamp is None:
        errors.append("invalid_date")
    # JSON string escapes may contain isolated surrogates that Spark cannot encode.
    metadata_strings = (
        value.encode("utf-8", errors="replace").decode("utf-8") if value is not None else None
        for value in (event_type, transaction, environment)
    )
    return EventMetadata(*metadata_strings, timestamp, business_date, errors)


def _prepare_batch(
    spark: SparkSession, lines: list[tuple[int, bytes]], file_hash: str, source_file: str,
) -> DataFrame:
    parse_metadata = F.udf(parse_event, EVENT_METADATA_SCHEMA)
    return (
        spark.createDataFrame(lines, RAW_LINE_SCHEMA)
        .withColumn("file_hash", F.lit(file_hash))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("batch_id", F.col("file_hash"))
        .withColumn("record_id", F.sha2(F.concat_ws(":", "file_hash", "line_number"), 256))
        .withColumn("event_hash", F.sha2("raw_payload", 256))
        .withColumn("metadata", parse_metadata("raw_payload"))
        .select("*", "metadata.*")
        .withColumn("is_valid", F.size("validation_errors") == 0)
        .withColumn("ingestion_timestamp", F.lit(datetime.now(timezone.utc)))
        .select(*BRONZE_SCHEMA.fieldNames())
    )


def ingest_bronze(
    spark: SparkSession, input_path: Path, table_path: Path, *, source_file: str | None = None,
) -> dict[str, Any]:
    """Preserve each physical occurrence, inserting unseen record IDs atomically."""
    started = perf_counter()
    file_hash = None
    try:
        table_path = table_path.resolve()
        resolved_input = input_path.resolve()
        if table_path == resolved_input or table_path in resolved_input.parents:
            raise ValueError("The Bronze path must not contain the input file")
        file_hash, lines = read_file_lines(input_path)
        log_status(LOGGER, "started", batch_id=file_hash, input_rows=len(lines))
        table_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = table_path.parent / f".{table_path.name}.lock"
        with lock_path.open("ab") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            location = str(table_path)
            if not DeltaTable.isDeltaTable(spark, location):
                (
                    spark.createDataFrame([], BRONZE_SCHEMA).write
                    .format("delta").mode("errorifexists").partitionBy("event_date").save(location)
                )
            table = DeltaTable.forPath(spark, location)
            invalid_rows = inserted_rows = 0
            if lines:
                batch = _prepare_batch(spark, lines, file_hash, source_file or input_path.name).persist()
                try:
                    invalid_rows = batch.where(~F.col("is_valid")).count()
                    before_version = table.history(1).select("version").first().version
                    (
                        table.alias("target")
                        .merge(batch.alias("source"), "target.record_id = source.record_id")
                        .whenNotMatchedInsertAll()
                        .execute()
                    )
                    commit = table.history(1).select("version", "operationMetrics").first()
                    if commit.version != before_version:
                        inserted_rows = int(commit.operationMetrics["numTargetRowsInserted"])
                finally:
                    batch.unpersist()
            total_rows = table.toDF().count()
        result = {
            "batch_id": file_hash, "input_rows": len(lines), "invalid_rows": invalid_rows,
            "inserted_rows": inserted_rows, "existing_rows": len(lines) - inserted_rows,
            "table_rows": total_rows, "elapsed_seconds": round(perf_counter() - started, 3),
        }
        log_status(LOGGER, "succeeded", **result)
        return result
    except Exception as error:
        log_status(
            LOGGER, "failed", batch_id=file_hash, error_type=type(error).__name__,
            elapsed_seconds=round(perf_counter() - started, 3),
        )
        raise


def main() -> int:
    """Run Bronze without Airflow using the configured Spark runtime."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, help="Override DATA_INPUT_PATH")
    parser.add_argument("--output", type=Path, help="Override BRONZE_TABLE_PATH")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        settings = Settings.from_env()
        spark = create_spark_session("bronze-ingestion", settings)
    except Exception as error:
        log_status(LOGGER, "failed", error_type=type(error).__name__)
        return 1
    try:
        ingest_bronze(
            spark, args.input or settings.input_path, args.output or settings.bronze_table_path,
            source_file=None if args.input else settings.input_source_name,
        )
    except Exception:
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
