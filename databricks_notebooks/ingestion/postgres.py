"""Read bounded source projections using JDBC or an immutable staged snapshot."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from databricks_notebooks.config.sources import Source, identifier, require_contract
from databricks_notebooks.shared.windows import Window

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def local_jdbc_options(url: str) -> dict[str, str]:
    """Local integration only. Never print credentials or ship them to a notebook."""
    from psycopg.conninfo import conninfo_to_dict

    cfg = conninfo_to_dict(url)
    host = cfg.get("host")
    if host not in {"127.0.0.1", "localhost"}:
        raise ValueError(
            "Local Spark JDBC is restricted to loopback. Use staging for remote sources."
        )
    if not all(cfg.get(k) for k in ("dbname", "user", "password")):
        raise ValueError("Local Spark JDBC requires database, user and password")
    database, port = identifier(cfg["dbname"]), int(cfg.get("port", 5432))
    if not 1 <= port <= 65535:
        raise ValueError("Invalid PostgreSQL port")
    return {
        "url": f"jdbc:postgresql://{host}:{port}/{database}",
        "driver": "org.postgresql.Driver",
        "user": cfg["user"],
        "password": cfg["password"],
        "fetchsize": "5000",
    }


def read_source(
    spark: SparkSession,
    source: Source,
    window: Window,
    *,
    jdbc: dict[str, str] | None = None,
    batch: Path | None = None,
) -> DataFrame:
    from pyspark.sql import functions as F

    if (batch is None) == (jdbc is None):
        raise ValueError("Choose one PostgreSQL input")
    if batch is not None:
        path = batch / (source.name + ".parquet")
        frame = spark.read.parquet(path.as_posix())
        stamp = F.col(source.watermark)
        frame = frame.where((stamp >= F.lit(window.start)) & (stamp < F.lit(window.end)))
    else:
        frame = (
            spark.read.format("jdbc").options(**jdbc).option("query", window.query(source)).load()
        )
    require_contract(source, {k: t.upper() for k, t in frame.dtypes}, jdbc=batch is None)
    return frame.select(
        *(F.col(name).cast(dtype).alias(name) for name, dtype in source.columns.items())
    )
