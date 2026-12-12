"""Construct a local Spark session using the Delta JARs bundled in the image."""

import sys

from pyspark.sql import SparkSession

from src.config import Settings


def create_spark_session(app_name: str, settings: Settings) -> SparkSession:
    """Start Spark with UTC timestamps, Delta SQL support, and local resources."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", settings.spark_shuffle_partitions)
        .config("spark.databricks.delta.snapshotPartitions", settings.spark_shuffle_partitions)
        .config("spark.sql.warehouse.dir", (settings.lake_root / "warehouse").resolve().as_uri())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
