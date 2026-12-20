"""One Delta sink for Unity Catalog managed tables and local filesystem tests."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from databricks_notebooks.config.sources import Source, identifier

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class Target:
    spark: SparkSession
    catalog: str = ""
    schema: str = "walmart_bronze"
    root: Path | None = None

    def __post_init__(self) -> None:
        if self.root is None:
            if not self.catalog or not self.schema:
                raise ValueError("A catalog and Bronze schema are required")
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.namespace}")
        else:
            self.root.mkdir(parents=True, exist_ok=True)

    @property
    def namespace(self):
        return f"`{identifier(self.catalog)}`.`{identifier(self.schema)}`"

    def name(self, table: str) -> str:
        name = identifier(table)
        if self.root is not None:
            return f"delta.`{(self.root / name).resolve().as_uri()}`"
        return f"{self.namespace}.`{name}`"

    def exists(self, table: str) -> bool:
        if self.root is not None:
            return (self.root / identifier(table) / "_delta_log").is_dir()
        return self.spark.catalog.tableExists(self.name(table))

    def read(self, table: str) -> DataFrame:
        return self.spark.read.table(self.name(table))

    def write(self, table: str, frame: DataFrame, mode: str) -> None:
        writer = frame.write.format("delta").mode(mode)
        if self.root is None:
            writer.saveAsTable(self.name(table))
        else:
            writer.save((self.root / identifier(table)).resolve().as_uri())

    def merge(self, source: Source, frame: DataFrame) -> None:
        if not self.exists(source.name):
            self.write(source.name, frame, "errorifexists")
            return
        if set(self.read(source.name).columns) != set(frame.columns):
            raise ValueError(f"Unexpected target columns for {source.name}")
        key, stamp = identifier(source.key), identifier(source.watermark)
        view = "incoming_" + uuid4().hex
        frame.createOrReplaceTempView(view)
        try:
            self.spark.sql(
                f"""
                MERGE INTO {self.name(source.name)} AS current_row
                USING {view} AS incoming
                ON current_row.{key} = incoming.{key}
                WHEN MATCHED AND incoming.{stamp} > current_row.{stamp} THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """
            ).collect()
        finally:
            self.spark.catalog.dropTempView(view)
