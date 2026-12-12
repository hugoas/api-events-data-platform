"""Fixtures for smoke testing the containerized infrastructure."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from src.config import Settings
from src.spark_session import create_spark_session


@pytest.fixture(scope="session")
def settings() -> Settings:
    """Read the Compose settings once."""
    return Settings.from_env()


@pytest.fixture(scope="session")
def spark(settings: Settings) -> Iterator[SparkSession]:
    """Share one JVM across smoke tests and stop it on teardown."""
    session = create_spark_session("infrastructure-smoke-tests", settings)
    try:
        yield session
    finally:
        session.stop()
