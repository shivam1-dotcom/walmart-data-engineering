"""Load two small, immutable reference CSVs from S3 or an approved landing path."""

from __future__ import annotations

from typing import TYPE_CHECKING

from databricks_notebooks.config.sources import Lookup
from databricks_notebooks.shared.target import Target

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def read_lookup(target: Target, spec: Lookup, root: str) -> tuple[DataFrame, int]:
    from pyspark.sql import functions as F

    path = f"{root.rstrip('/')}/{spec.filename}"
    data = (
        target.spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .option("enforceSchema", False)
        .schema(", ".join(f"{name} STRING" for name in spec.columns))
        .csv(path)
    )
    bad = F.lit(False)
    for name in spec.columns:
        field = F.col(name)
        bad = bad | field.isNull() | (F.trim(field) == "") | (F.trim(field) != field)
    bad = bad | ~F.col(spec.key).rlike("^[A-Z_]+$")
    stats = data.agg(
        F.count("*").alias("rows"),
        F.countDistinct(spec.key).alias("keys"),
        F.sum(F.when(bad, 1).otherwise(0)).alias("bad"),
    ).first()
    if stats.rows == 0 or stats.rows != stats.keys or stats.bad:
        raise ValueError(f"Empty, malformed or duplicate reference data in {spec.filename}")
    return data, stats.rows


def replace_lookup(target: Target, spec: Lookup, data: DataFrame, run: str, size: int) -> int:
    from pyspark.sql import functions as F

    columns = list(spec.columns)
    if target.exists(spec.name):
        existing = target.read(spec.name)
        if set(existing.columns) != {*columns, "_run_id", "_source", "_ingested_at"}:
            raise ValueError(f"Refusing to replace an unrelated table: {spec.name}")
        old = existing.select(*columns)
        if not data.exceptAll(old).unionByName(old.exceptAll(data)).take(1):
            return 0
    enriched = (
        data.withColumn("_run_id", F.lit(run))
        .withColumn("_source", F.lit(spec.filename))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    target.write(spec.name, enriched, "overwrite")
    return size
