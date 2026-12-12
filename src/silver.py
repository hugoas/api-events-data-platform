"""Normalize and reconcile one API event type from an immutable Bronze snapshot."""

import argparse
import fcntl
import hashlib
import json
import logging
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.config import Settings
from src.schemas import REQUEST_PAYLOAD_SCHEMA, RESPONSE_PAYLOAD_SCHEMA
from src.spark_session import create_spark_session
from src.utils import log_status


LOGGER = logging.getLogger(__name__)
EVENT_TYPES = {"api_request": "API - Request", "api_response": "API - Response"}
LINEAGE = (
    "transaction", "event_type", "environment", "event_timestamp", "event_date",
    "record_id", "event_hash", "file_hash", "source_file", "line_number",
    "batch_id", "ingestion_timestamp",
)
AUDIT = ("candidate_count", "exact_duplicate_count", "semantic_duplicate_count", "divergent_payload_count")
TIE_BREAKERS = ("file_hash", "line_number", "record_id")


def _canonical_value(value: Any) -> str:
    if isinstance(value, Decimal):
        if not value:
            return "0"
        sign, digits, exponent = value.as_tuple()
        coefficient = "".join(map(str, digits))
        stripped = coefficient.rstrip("0")
        exponent += len(coefficient) - len(stripped)
        return f"{'-' if sign else ''}{stripped}e{exponent}"
    if isinstance(value, dict):
        return "{" + ",".join(
            f"{json.dumps(key)}:{_canonical_value(value[key])}" for key in sorted(value)
        ) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(_canonical_value, value)) + "]"
    return json.dumps(value)


def semantic_hash(payload: str) -> str:
    """Hash canonical JSON with ordered object keys and lossless numeric equivalence."""
    value = json.loads(payload, parse_int=Decimal, parse_float=Decimal)
    return hashlib.sha256(_canonical_value(value).encode("ascii")).hexdigest()


def select_winners(bronze: DataFrame, table_name: str) -> DataFrame:
    """Select one production occurrence per key and retain duplicate statistics."""
    eligible = (
        bronze.where(
            F.col("is_valid") & (F.col("environment") == "api")
            & (F.col("event_type") == EVENT_TYPES[table_name])
        )
        .select(*LINEAGE, F.decode("raw_payload", "UTF-8").alias("_json"))
    )
    order = Window.partitionBy("transaction").orderBy(
        F.col("event_timestamp").desc_nulls_last(), *(F.col(name).asc() for name in TIE_BREAKERS),
    )
    comparable = eligible.withColumn("_semantic_hash", F.udf(semantic_hash, "string")("_json"))
    stats = comparable.groupBy("transaction").agg(
        F.count("*").alias("candidate_count"),
        F.countDistinct("event_hash").alias("_raw_variants"),
        F.countDistinct("_semantic_hash").alias("_semantic_variants"),
    ).select(
        "transaction", "candidate_count",
        (F.col("candidate_count") - F.col("_raw_variants")).alias("exact_duplicate_count"),
        (F.col("_raw_variants") - F.col("_semantic_variants")).alias("semantic_duplicate_count"),
        (F.col("_semantic_variants") - 1).alias("divergent_payload_count"),
    )
    return (
        eligible.withColumn("_rank", F.row_number().over(order))
        .where(F.col("_rank") == 1).drop("_rank").join(stats, "transaction")
    )


def flatten_winners(winners: DataFrame, table_name: str) -> DataFrame:
    """Parse the surviving payloads using the event-specific schema."""
    response = table_name == "api_response"
    schema = RESPONSE_PAYLOAD_SCHEMA if response else REQUEST_PAYLOAD_SCHEMA
    parsed = winners.withColumn("_payload", F.from_json("_json", schema, {"mode": "PERMISSIVE"}))
    common = [
        F.col("_payload.userIdentifier.value").alias("idEmpresa"),
        *(F.col(f"_payload.{name}").alias(name) for name in ("host", "ip")),
        *(F.col(f"_payload.integration.in.{name}").alias(name)
          for name in ("resource", "action", "method", "path", "api_version")),
    ]
    if response:
        specific = [
            *(F.col(f"_payload.data.{name}").alias(name)
              for name in ("endTime", "httpStatusCode", "period", "limit")),
            F.col("_payload.integration.in.duration").alias("duration"),
        ]
        required = ("endTime", "httpStatusCode", "duration")
    else:
        specific = [
            F.col("_payload.data.aplicativo.id").alias("app_id"),
            F.col("_payload.data.aplicativo.homologado").alias("app_homologado"),
            F.col("_payload.data.plano.nome").alias("plano"),
            F.col("_payload.data.usuario.id").alias("user_id"),
            F.col("_payload.data.startTime").alias("startTime"),
            F.get_json_object("_json", "$.data.parameters").alias("parameters"),
        ]
        required = ("user_id", "startTime", "parameters")
    output = parsed.select(
        *LINEAGE, *common, *specific, *AUDIT,
        F.col("_payload._corrupt_record").isNotNull().alias("_corrupt"),
    )
    mismatch = F.col("_corrupt")
    for name in ("transaction", "event_date", "event_timestamp", "idEmpresa", "host", "ip",
                 "resource", "action", "method", "path", "api_version", *required):
        mismatch = mismatch | F.col(name).isNull()
    return output.withColumn("_schema_mismatch", mismatch).drop("_corrupt")


def _merge(spark: SparkSession, prepared: DataFrame, target: str) -> dict[str, int]:
    if not DeltaTable.isDeltaTable(spark, target):
        prepared.write.format("delta").mode("errorifexists").partitionBy("event_date").save(target)
        commit = DeltaTable.forPath(spark, target).history(1).first()
        return {"version": commit.version, "commits": 1,
                "inserted_rows": int(commit.operationMetrics["numOutputRows"]), "updated_rows": 0}
    table = DeltaTable.forPath(spark, target)
    previous = table.history(1).select("version").first().version
    identity_and_audit = ["transaction", "record_id", *AUDIT]
    unchanged = table.toDF().select(*identity_and_audit)
    changes = prepared.join(unchanged, identity_and_audit, "left_anti")
    if changes.isEmpty():
        return {"version": previous, "commits": 0, "inserted_rows": 0, "updated_rows": 0}
    (
        table.alias("target").merge(changes.alias("source"), "target.transaction = source.transaction")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll().execute()
    )
    latest = table.history(1).first()
    metrics = latest.operationMetrics if latest.version != previous else {}
    return {
        "version": latest.version, "commits": latest.version - previous,
        "inserted_rows": int(metrics.get("numTargetRowsInserted", 0)),
        "updated_rows": int(metrics.get("numTargetRowsUpdated", 0)),
    }


def build_silver(
    spark: SparkSession, bronze_path: Path, silver_path: Path, table_name: str,
) -> dict[str, Any]:
    """Reconcile a Silver table from the latest append-only Bronze snapshot."""
    started = perf_counter()
    version = None
    bronze_path, silver_path = bronze_path.resolve(), silver_path.resolve()
    try:
        if bronze_path == silver_path or bronze_path in silver_path.parents or silver_path in bronze_path.parents:
            raise ValueError("Bronze and Silver paths must be disjoint")
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = silver_path.parent / f".{silver_path.name}.lock"
        with lock_path.open("ab") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            version = DeltaTable.forPath(spark, str(bronze_path)).history(1).select("version").first().version
            log_status(LOGGER, "started", event="silver_transform", table=table_name, bronze_version=version)
            bronze = spark.read.format("delta").option("versionAsOf", version).load(str(bronze_path))
            prepared = flatten_winners(select_winners(bronze, table_name), table_name).persist()
            try:
                summary = prepared.agg(
                    F.count("*").alias("selected_rows"),
                    *(F.coalesce(F.sum(name), F.lit(0)).alias(name) for name in AUDIT),
                    F.count_if(F.col("divergent_payload_count") > 0).alias("conflicting_transactions"),
                    F.count_if("_schema_mismatch").alias("schema_mismatches"),
                ).first().asDict()
                if summary.pop("schema_mismatches"):
                    raise ValueError("A selected Bronze payload is incompatible with the Silver schema")
                operations = _merge(spark, prepared.drop("_schema_mismatch"), str(silver_path))
            finally:
                prepared.unpersist()
        result = {
            "table": table_name, "bronze_version": version, **summary, **operations,
            "elapsed_seconds": round(perf_counter() - started, 3),
        }
        log_status(LOGGER, "succeeded", event="silver_transform", **result)
        return result
    except Exception as error:
        log_status(
            LOGGER, "failed", event="silver_transform", table=table_name, bronze_version=version,
            error_type=type(error).__name__, elapsed_seconds=round(perf_counter() - started, 3),
        )
        raise


def main() -> int:
    """Run one Silver table independently of Airflow and Landing."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table", choices=EVENT_TYPES)
    parser.add_argument("--bronze", type=Path, help="Override BRONZE_TABLE_PATH")
    parser.add_argument("--output", type=Path, help="Override the individual Silver table path")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        settings = Settings.from_env()
        spark = create_spark_session(f"silver-{args.table}", settings)
    except Exception as error:
        log_status(LOGGER, "failed", event="silver_transform", table=args.table,
                   error_type=type(error).__name__)
        return 1
    try:
        build_silver(
            spark, args.bronze or settings.bronze_table_path,
            args.output or settings.silver_root / args.table, args.table,
        )
    except Exception:
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
