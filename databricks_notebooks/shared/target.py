"""One Delta sink for Unity Catalog managed tables and local filesystem tests."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from databricks_notebooks.config.sources import Source, identifier, require_contract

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

    def version(self, table: str) -> int:
        """Read Delta's table version while this job is the only writer."""
        row = self.spark.sql(f"DESCRIBE HISTORY {self.name(table)} LIMIT 1").first()
        return int(row.version)

    def write(self, table: str, frame: DataFrame, mode: str, *, evolve: bool = False) -> None:
        writer = frame.write.format("delta").mode(mode)
        if evolve:
            writer = writer.option("mergeSchema", "true")
        if self.root is None:
            writer.saveAsTable(self.name(table))
        else:
            writer.save((self.root / identifier(table)).resolve().as_uri())

    def merge(self, source: Source, frame: DataFrame) -> int | None:
        """Return changed rows when the Delta runtime supplies MERGE metrics."""
        if not self.exists(source.name):
            self.write(source.name, frame, "errorifexists")
            return
        current = self.read(source.name)
        if set(current.columns) != set(frame.columns):
            raise ValueError(f"Unexpected target columns for {source.name}")
        require_contract(source, {k: t.upper() for k, t in current.dtypes if not k.startswith("_")})
        key, stamp = identifier(source.key), identifier(source.watermark)
        different = " OR ".join(
            f"NOT (current_row.{col} <=> incoming.{col})"
            for col in source.columns
            if col not in {key, stamp}
        )
        view = "incoming_" + uuid4().hex
        frame.createOrReplaceTempView(view)
        try:
            result = self.spark.sql(
                f"""
                MERGE INTO {self.name(source.name)} AS current_row
                USING {view} AS incoming
                ON current_row.{key} = incoming.{key}
                WHEN MATCHED AND (
                    (incoming.{stamp} = current_row.{stamp} AND ({different}))
                    OR (incoming.{stamp} > current_row.{stamp}
                        AND incoming.created_at <> current_row.created_at)
                ) THEN UPDATE SET {key} = CAST(raise_error('Conflicting source version') AS BIGINT)
                WHEN MATCHED AND incoming.{stamp} > current_row.{stamp} THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """  # noqa: S608 - identifiers and columns validated by the source registry
            ).collect()
            if result:
                metrics = result[0].asDict()
                if {"num_inserted_rows", "num_updated_rows"} <= metrics.keys():
                    return int(metrics["num_inserted_rows"]) + int(metrics["num_updated_rows"])
            return None
        finally:
            self.spark.catalog.dropTempView(view)
