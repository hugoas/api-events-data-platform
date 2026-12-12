"""Correlate pinned Silver snapshots and publish Gold audit and metrics."""

import argparse
import fcntl
import json
import logging
import math
import os
from pathlib import Path
from time import perf_counter
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, functions as F

from src.config import Settings
from src.schemas import GOLD_AUDIT_SCHEMA, GOLD_METRICS_SCHEMA, GOLD_REQUEST_DIMENSIONS
from src.spark_session import create_spark_session
from src.utils import log_status


LOGGER = logging.getLogger(__name__)
HTTP_LABELS = {
    200: "200 - OK", 201: "201 - Created", 204: "204 - No Content",
    400: "400 - Bad Request", 401: "401 - Unauthorized", 404: "404 - Not Found",
    429: "429 - Too Many Requests", 500: "500 - Internal Server Error",
    503: "503 - Service Unavailable",
}
RATE_LIMIT_PERIODS = ("segundo", "minuto", "hora")
MATCHED = "MATCHED"
REQUEST_ONLY = "REQUEST_ONLY"
RESPONSE_ONLY = "RESPONSE_ONLY"
BUSINESS_DIMENSIONS = tuple(field.name for field in GOLD_REQUEST_DIMENSIONS)
METRIC_DIMENSIONS = ("data", *BUSINESS_DIMENSIONS, "status_code")
COMMON_FIELDS = ("idEmpresa", "resource", "action", "method", "path", "api_version", "environment", "ip", "host")


def http_status_label(code: Column, period: Column) -> Column:
    """Return the configured status label and an optional recognized 429 window."""
    mapping = F.create_map(*(F.lit(value) for item in HTTP_LABELS.items() for value in item))
    label = F.coalesce(F.element_at(mapping, code), F.lit("Não mapeado"))
    return F.when(
        (code == 429) & period.isin(*RATE_LIMIT_PERIODS), F.concat_ws(" - ", label, period),
    ).otherwise(label)


def validate_transactions(frame: DataFrame, name: str) -> int:
    """Return the row count after rejecting null and nonunique Silver keys."""
    values = frame.agg(
        F.count("*").alias("rows"), F.count("transaction").alias("non_null"),
        F.countDistinct("transaction").alias("unique_keys"),
    ).first()
    if values.rows != values.non_null or values.rows != values.unique_keys:
        raise ValueError(f"Silver {name} has null or duplicate transaction keys")
    return values.rows


def correlate_calls(requests: DataFrame, responses: DataFrame, tolerance: float) -> DataFrame:
    """Classify transactions using the validated key and retain both occurrences."""
    request_fields = ("transaction", "record_id", "event_date", "event_timestamp", "startTime",
                      *dict.fromkeys((*BUSINESS_DIMENSIONS, *COMMON_FIELDS)))
    response_fields = ("transaction", "record_id", "event_date", "event_timestamp", "endTime",
                       "httpStatusCode", "period", "limit", "duration", *COMMON_FIELDS)
    left = requests.select(*request_fields).withColumn("_present", F.lit(True)).alias("req")
    right = responses.select(*response_fields).withColumn("_present", F.lit(True)).alias("res")
    matched = F.col("req._present").isNotNull() & F.col("res._present").isNotNull()
    differences = F.filter(F.array(*(
        F.when(matched & ~F.col(f"req.{name}").eqNullSafe(F.col(f"res.{name}")), F.lit(name))
        for name in COMMON_FIELDS
    )), lambda value: value.isNotNull())
    classification = F.when(matched, MATCHED).when(F.col("req._present"), REQUEST_ONLY).otherwise(RESPONSE_ONLY)
    raw_status, period = F.col("res.httpStatusCode"), F.col("res.period")
    audit = left.join(right, "transaction", "full_outer").select(
        "transaction", classification.alias("correlation_status"),
        F.col("req.record_id").alias("request_record_id"), F.col("res.record_id").alias("response_record_id"),
        F.col("req.event_timestamp").alias("request_timestamp"), F.col("res.event_timestamp").alias("response_timestamp"),
        F.col("req.event_date").alias("data"), F.col("res.event_date").alias("response_date"),
        *(F.col(f"req.{name}").alias(name) for name in BUSINESS_DIMENSIONS),
        F.col("req.startTime").alias("startTime"), F.col("res.endTime").alias("endTime"),
        raw_status.alias("httpStatusCode"), period.alias("period"), F.col("res.limit").alias("limit"),
        F.when(F.col("res._present"), http_status_label(raw_status, period)).alias("status_code"),
        F.coalesce((raw_status == 429) & ~F.coalesce(period.isin(*RATE_LIMIT_PERIODS), F.lit(False)),
                   F.lit(False)).alias("invalid_rate_limit_period"),
        F.col("res.duration").alias("duration"), differences.alias("common_field_mismatches"),
    )
    audit = audit.withColumn("epoch_elapsed", F.col("endTime") - F.col("startTime"))
    duration = F.col("duration")
    elapsed = F.col("epoch_elapsed")
    quality = (
        F.when(F.col("correlation_status") != MATCHED, "NOT_APPLICABLE")
        .when(duration.isNull(), "NULL_DURATION")
        .when(F.isnan(duration) | (F.abs(duration) == float("inf")), "NON_FINITE_DURATION")
        .when(duration < 0, "NEGATIVE_DURATION")
        .when(elapsed.isNull(), "MISSING_EPOCH")
        .when((elapsed < 0) | (F.abs(duration - elapsed.cast("double")) > tolerance), "INCONSISTENT_DURATION")
        .otherwise("VALID")
    )
    return audit.withColumn("duration_quality", quality).withColumn(
        "crosses_midnight", (F.col("correlation_status") == MATCHED)
        & ~F.col("data").eqNullSafe(F.col("response_date")),
    )


def _latency_columns(accuracy: int) -> list[Column]:
    duration = F.when(F.col("duration_quality") == "VALID", F.col("duration"))
    return [
        F.avg(duration.cast("decimal(38,15)")).cast("double").alias("avg_duration"),
        F.percentile_approx(duration, 0.95, accuracy).alias("p95_duration"),
    ]


def daily_metrics(audit: DataFrame, accuracy: int) -> DataFrame:
    """Aggregate matched calls by request date and business dimensions."""
    return audit.where(F.col("correlation_status") == MATCHED).groupBy(*METRIC_DIMENSIONS).agg(
        F.count("*").alias("total_calls"), *_latency_columns(accuracy),
    )


def _publish(
    spark: SparkSession, frame: DataFrame, path: Path, metadata: str, *, partition: str | None = None,
) -> dict[str, int]:
    location = str(path)
    exists = DeltaTable.isDeltaTable(spark, location)
    if exists:
        table = DeltaTable.forPath(spark, location)
        current = table.toDF().select(*frame.columns)
        if frame.exceptAll(current).unionByName(current.exceptAll(frame)).isEmpty():
            return {"version": table.history(1).first().version, "commits": 0}
    writer = frame.write.format("delta").mode("overwrite" if exists else "errorifexists")
    if partition:
        writer = writer.partitionBy(partition)
    writer.option("userMetadata", metadata).save(location)
    return {"version": DeltaTable.forPath(spark, location).history(1).first().version, "commits": 1}


def build_gold(
    spark: SparkSession, silver_root: Path, gold_root: Path, *, accuracy: int = 10000, tolerance: float = 1e-6,
) -> dict[str, Any]:
    """Validate, reconcile and independently publish the two Gold tables."""
    started = perf_counter()
    versions = {}
    try:
        if not 0 < accuracy <= 2147483647 or not math.isfinite(tolerance) or tolerance < 0:
            raise ValueError("Invalid Gold accuracy or duration tolerance")
        silver_root, gold_root = silver_root.resolve(), gold_root.resolve()
        if silver_root == gold_root or silver_root in gold_root.parents or gold_root in silver_root.parents:
            raise ValueError("Silver and Gold paths must be disjoint")
        gold_root.mkdir(parents=True, exist_ok=True)
        with (gold_root / ".publication.lock").open("ab") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            inputs = {}
            for name in ("api_request", "api_response"):
                path = str(silver_root / name)
                version = DeltaTable.forPath(spark, path).history(1).first().version
                versions[name] = version
                inputs[name] = spark.read.format("delta").option("versionAsOf", version).load(path)
            log_status(LOGGER, "started", event="gold_transform", silver_versions=versions)
            requests, responses = inputs["api_request"], inputs["api_response"]
            request_count = validate_transactions(requests, "api_request")
            response_count = validate_transactions(responses, "api_response")
            audit = correlate_calls(requests, responses, tolerance).persist()
            metrics = daily_metrics(audit, accuracy).persist()
            try:
                if (audit.schema.simpleString() != GOLD_AUDIT_SCHEMA.simpleString()
                        or metrics.schema.simpleString() != GOLD_METRICS_SCHEMA.simpleString()):
                    raise ValueError("Gold publication schema mismatch")
                counts = audit.agg(
                    F.count("*").alias("transactions"),
                    *(F.count_if(F.col("correlation_status") == status).alias(status)
                      for status in (MATCHED, REQUEST_ONLY, RESPONSE_ONLY)),
                    F.count_if("crosses_midnight").alias("cross_midnight"),
                    F.count_if("invalid_rate_limit_period").alias("invalid_rate_limit_periods"),
                    F.count_if(F.size("common_field_mismatches") > 0).alias("common_field_conflicts"),
                ).first().asDict()
                metric_counts = metrics.agg(
                    F.count("*").alias("metric_rows"),
                    F.coalesce(F.sum("total_calls"), F.lit(0)).alias("total_calls"),
                    F.count_if(F.col("data").isNull()).alias("null_competence_groups"),
                ).first().asDict()
                matched, request_only, response_only = (counts[key] for key in (MATCHED, REQUEST_ONLY, RESPONSE_ONLY))
                if (request_count != matched + request_only or response_count != matched + response_only
                        or counts["transactions"] != matched + request_only + response_only
                        or metric_counts["total_calls"] != matched or metric_counts["null_competence_groups"]):
                    raise ValueError("Gold reconciliation failed")
                matched_calls = audit.where(F.col("correlation_status") == MATCHED)
                latency = matched_calls.agg(*_latency_columns(accuracy)).first().asDict()
                statuses = {row.status_code: row["count"] for row in matched_calls.groupBy("status_code").count().collect()}
                quality = {row.duration_quality: row["count"]
                           for row in matched_calls.groupBy("duration_quality").count().collect()}
                conflicts = {row.field: row["count"] for row in audit.select(
                    F.explode("common_field_mismatches").alias("field"),
                ).groupBy("field").count().collect()}
                days = {str(row.data): row["sum(total_calls)"]
                        for row in metrics.groupBy("data").sum("total_calls").collect()}
                metadata = json.dumps({"silver_versions": versions, "accuracy": accuracy, "duration_tolerance": tolerance})
                audit_publish = _publish(spark, audit, gold_root / "api_call_audit", metadata)
                metrics_publish = _publish(spark, metrics, gold_root / "api_daily_metrics", metadata, partition="data")
            finally:
                metrics.unpersist()
                audit.unpersist()
        result = {
            "silver_versions": versions, "requests": request_count, "responses": response_count,
            **counts, **metric_counts, **latency, "statuses": statuses, "duration_quality": quality,
            "common_field_mismatches": conflicts, "daily_calls": days,
            "audit_delta": audit_publish, "metrics_delta": metrics_publish,
            "elapsed_seconds": round(perf_counter() - started, 3),
        }
        log_status(LOGGER, "succeeded", event="gold_transform", **result)
        return result
    except Exception as error:
        log_status(LOGGER, "failed", event="gold_transform", silver_versions=versions,
                   error_type=type(error).__name__, elapsed_seconds=round(perf_counter() - started, 3))
        raise


def main() -> int:
    """Run Gold without starting Airflow."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--accuracy", type=int, help="Approximate percentile accuracy, default 10000")
    parser.add_argument("--duration-tolerance", type=float, help="Epoch comparison tolerance in seconds")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        settings = Settings.from_env()
        accuracy = args.accuracy if args.accuracy is not None else int(os.getenv("GOLD_P95_ACCURACY", "10000"))
        tolerance = (args.duration_tolerance if args.duration_tolerance is not None
                     else float(os.getenv("GOLD_DURATION_TOLERANCE", "0.000001")))
        spark = create_spark_session("gold-aggregation", settings)
    except Exception as error:
        log_status(LOGGER, "failed", event="gold_transform", error_type=type(error).__name__)
        return 1
    try:
        build_gold(spark, settings.silver_root, settings.gold_root, accuracy=accuracy, tolerance=tolerance)
    except Exception:
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
