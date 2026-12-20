"""Run the actual JDBC, staged file, PySpark and Delta paths with WALMART_TEST_SPARK=1."""

import os
from datetime import timedelta

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from databricks_notebooks.__main__ import LOOKUP_ROOT
from databricks_notebooks.config.sources import SOURCES
from databricks_notebooks.ingestion.pipeline import ingest, inspect_rows, watermarks
from databricks_notebooks.ingestion.postgres import local_jdbc_options
from databricks_notebooks.shared.local_spark import local_session
from databricks_notebooks.shared.lookups import read_release
from databricks_notebooks.shared.staging import stage
from databricks_notebooks.shared.target import Target
from databricks_notebooks.shared.windows import Window, parse_utc
from databricks_notebooks.verify import reconcile
from scripts.warehouse import copy_bronze
from sql_source import database
from sql_source.database import migrate
from sql_source.seed.generate import SeedConfig
from sql_source.seed.load import demo_change, seed

pytestmark = pytest.mark.skipif(
    os.environ.get("WALMART_TEST_SPARK") != "1", reason="Set WALMART_TEST_SPARK=1 for local Spark"
)


def test_full_retry_change_and_recovery(isolated_database, scratch, monkeypatch):
    config = SeedConfig(customers=40, orders=300)
    with psycopg.connect(**isolated_database) as conn:
        migrate(conn)
        seed(conn, config)
    old = scratch / "old"
    release = read_release(LOOKUP_ROOT)
    with psycopg.connect(**isolated_database) as conn:
        original = stage(conn, old, release)

    spark = local_session()
    try:
        lake = Target(spark, root=scratch / "delta")
        initial = ingest(lake, batch=old)
        assert len(initial) == 7
        assert all(r["delta_version"] == 0 and r["duration_ms"] >= 0 for r in initial)
        assert all(r["rows_read"] == r["rows_written"] for r in initial)
        monkeypatch.setattr(database, "connect", lambda: psycopg.connect(**isolated_database))
        assert reconcile(lake.root)["completed_orders"] > 0
        stores = lake.read("stores").select(*SOURCES[0].columns)
        with pytest.raises(ValueError, match="duplicate"):
            inspect_rows(stores.unionByName(stores.limit(1)), SOURCES[0])
        from pyspark.sql import functions as F

        with pytest.raises(ValueError, match="Missing"):
            inspect_rows(stores.withColumn("city", F.lit(" ")), SOURCES[0])
        copy_bronze(lake.root, scratch / "committed.duckdb")
        assert [r["rows_written"] for r in initial] == [*original["counts"].values(), 8, 11]
        assert ingest(lake, batch=old) == []
        high = watermarks(lake)
        assert len(high) == 5
        assert set(high.values()) == {parse_utc(original["end"])}
        assert lake.read("stores").where("postal_code = '01608'").count() == 1

        with psycopg.connect(**isolated_database) as conn:
            changes = demo_change(conn, "new-sale")
        latest = scratch / "latest"
        with psycopg.connect(**isolated_database) as conn:
            staged = stage(conn, latest, release, min(high.values()) - timedelta(minutes=5))
        assert staged["counts"] == {
            "stores": 0,
            "customers": 1,
            "products": 1,
            "orders": 1,
            "order_items": 1,
        }
        updated = ingest(lake, batch=latest)
        assert [r["rows_written"] for r in updated] == [0, 1, 1, 1, 1, 0, 0]
        assert lake.read("orders").count() == config.orders + 1
        assert (
            lake.read("order_items").where(f"order_item_id = {changes['order_item_id']}").count()
            == 1
        )
        new_price = lake.read("products").where("product_id = 1").first().unit_price
        cursors = watermarks(lake)
        assert all(cursors[s] > high[s] for s in high)

        # A historical full image must not roll a more recent product version back.
        history = Window(parse_utc(original["start"]), parse_utc(original["end"]), "backfill")
        records = ingest(lake, batch=old, backfill=history, tables=("products",))
        assert records[0]["rows_written"] == 0
        assert lake.read("products").where("product_id = 1").first().unit_price == new_price
        assert watermarks(lake) == cursors

        # Cut a JDBC run after one merge. Recovery must finish without a duplicate order.
        with psycopg.connect(**isolated_database) as conn:
            demo_change(conn, "next-sale")
        jdbc = local_jdbc_options(make_conninfo(**isolated_database))
        kwargs = {"jdbc": jdbc, "lookup_root": LOOKUP_ROOT.as_uri()}
        merge = Target.merge

        def fail_after_customer(self, source, frame):
            if source.name == "products":
                raise RuntimeError("simulated partial run")
            merge(self, source, frame)

        with monkeypatch.context() as patch:
            patch.setattr(Target, "merge", fail_after_customer)
            with pytest.raises(RuntimeError, match="simulated partial run"):
                ingest(lake, **kwargs)
        assert watermarks(lake) == cursors
        with pytest.raises(ValueError, match="Uncommitted"):
            copy_bronze(lake.root, scratch / "committed.duckdb")
        recovery = ingest(lake, **kwargs)
        assert copy_bronze(lake.root, scratch / "committed.duckdb")["orders"] == config.orders + 2
        assert [r["rows_written"] for r in recovery] == [0, 0, 1, 1, 1, 0, 0]
        assert lake.read("orders").count() == config.orders + 2
        assert lake.read("order_items").count() == original["counts"]["order_items"] + 2
        assert not any(row["rows_written"] for row in ingest(lake, **kwargs))
        # Simulate a transaction that commits with a timestamp just below the last upper bound.
        before = watermarks(lake)["orders"]
        with psycopg.connect(**isolated_database) as conn:
            conn.execute(
                """insert into retail.orders (customer_id,store_id,ordered_at,created_at,updated_at,
                   sales_channel,payment_method,status)
                   select 1,1,t,t,t,'pickup','debit_card','pending' from (values (%s)) v(t)""",
                (before - timedelta(seconds=25),),
            )
        late = ingest(lake, **kwargs)
        assert sum(row["rows_written"] for row in late) == 1
        assert lake.read("orders").count() == config.orders + 3
    finally:
        spark.stop()
