"""Smoke tests for the local Spark, Delta, DuckDB, and storage runtime."""

import os
import sys
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.config import Settings


def test_spark_runtime(spark: SparkSession, settings: Settings) -> None:
    """Check runtime versions, Spark resources, and timezone."""
    assert sys.version_info[:2] == (3, 11)
    assert spark.version == "3.5.3"
    assert version("delta-spark") == "3.2.1"
    assert version("pytest") == "8.3.5"
    assert spark.sparkContext.master == settings.spark_master
    assert spark.sparkContext.getConf().get("spark.driver.memory") == settings.spark_driver_memory
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.conf.get("spark.sql.shuffle.partitions") == str(settings.spark_shuffle_partitions)
    java_version = spark.sql(
        "SELECT java_method('java.lang.System', 'getProperty', 'java.specification.version')"
    )
    assert java_version.first()[0] == "17"


def test_delta_write_read_and_merge(spark: SparkSession, settings: Settings) -> None:
    """Verify a Delta write, snapshot scan, and transactional upsert on the shared lake."""
    with TemporaryDirectory(prefix="delta-smoke-", dir=settings.lake_root / "bronze") as directory:
        table_path = (Path(directory) / "table").as_uri()
        spark.createDataFrame([(1, "before")], ["id", "value"]).write.format("delta").save(table_path)
        assert spark.read.format("delta").load(table_path).first().value == "before"
        updates = spark.createDataFrame([(1, "after"), (2, "new")], ["id", "value"])
        (
            DeltaTable.forPath(spark, table_path).alias("target")
            .merge(updates.alias("source"), "target.id = source.id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        rows = spark.read.format("delta").load(table_path).orderBy("id").collect()
        assert [tuple(row) for row in rows] == [(1, "after"), (2, "new")]


def test_duckdb() -> None:
    """Run an in-memory DuckDB query without creating a persistent database."""
    assert version("duckdb") == "1.4.4"
    with duckdb.connect(":memory:") as connection:
        assert connection.execute("SELECT sum(i) FROM range(1, 4) AS t(i)").fetchone() == (6,)


def test_storage_permissions(settings: Settings) -> None:
    """Check that the source is read-only and that layer volumes are writable."""
    with settings.input_path.open("rb") as source:
        assert source.read(1)
    assert not os.access(settings.input_path, os.W_OK)
    for name in ("bronze", "silver", "gold", "serving"):
        with TemporaryDirectory(prefix="permissions-smoke-", dir=settings.lake_root / name) as directory:
            marker = Path(directory) / "write-check"
            marker.write_text("ok", encoding="utf-8")
            assert marker.read_text(encoding="utf-8") == "ok"
