"""Read runtime settings from the process environment."""

import os
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath


@dataclass(frozen=True)
class Settings:
    """Paths and resource settings shared by local jobs."""

    input_path: Path
    lake_root: Path
    spark_master: str
    spark_driver_memory: str
    spark_shuffle_partitions: int

    @property
    def bronze_table_path(self) -> Path:
        """Resolve the Bronze table independently of the Landing path."""
        return Path(os.getenv("BRONZE_TABLE_PATH", str(self.lake_root / "bronze" / "events")))

    @property
    def silver_root(self) -> Path:
        """Resolve the parent directory of the two Silver Delta tables."""
        return Path(os.getenv("SILVER_ROOT", str(self.lake_root / "silver")))

    @property
    def gold_root(self) -> Path:
        """Resolve the parent directory of the Gold Delta tables."""
        return Path(os.getenv("GOLD_ROOT", str(self.lake_root / "gold")))

    @property
    def serving_db_path(self) -> Path:
        """Resolve the published DuckDB file."""
        return Path(os.getenv("SERVING_DB_PATH", str(self.lake_root / "serving" / "api_analytics.duckdb")))

    @property
    def input_source_name(self) -> str:
        """Use the original basename when a bind mount gives the input an alias."""
        source = os.getenv("DATA_SOURCE_FILE")
        return PureWindowsPath(source).name if source else self.input_path.name

    @classmethod
    def from_env(cls) -> "Settings":
        """Resolve environment settings without performing I/O."""
        partitions = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        if partitions < 1:
            raise ValueError("SPARK_SHUFFLE_PARTITIONS must be positive")
        return cls(
            input_path=Path(os.getenv("DATA_INPUT_PATH", "eventos_api_10k (1).json")),
            lake_root=Path(os.getenv("DATA_LAKE_ROOT", "data")),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "1g"),
            spark_shuffle_partitions=partitions,
        )
