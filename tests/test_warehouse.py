"""Configuration checks and a disposable PostgreSQL → Spark → dbt history exercise."""

import json
import os
from decimal import Decimal

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from databricks_notebooks.__main__ import LOOKUP_ROOT
from databricks_notebooks.ingestion.pipeline import ingest
from databricks_notebooks.ingestion.postgres import local_jdbc_options
from databricks_notebooks.shared.local_spark import local_session
from databricks_notebooks.shared.target import Target
from scripts import check_spark_sql, warehouse
from sql_source.database import migrate
from sql_source.seed.generate import SeedConfig
from sql_source.seed.load import demo_change, seed


def test_offline_compiler_uses_no_workspace_credentials(monkeypatch):
    monkeypatch.setenv("DATABRICKS_TOKEN", "synthetic")
    monkeypatch.setenv("DBT_ENV_SECRET_DATABRICKS_TOKEN", "synthetic")
    env = warehouse.dbt_environment("check")
    assert "DATABRICKS_TOKEN" not in env
    assert "DBT_ENV_SECRET_DATABRICKS_TOKEN" not in env
    assert env["DATABRICKS_HOST"] == "https://offline.invalid"
    assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
    with pytest.raises(ValueError, match="only supports compilation"):
        warehouse.run_dbt("check", "run")


def test_warehouse_validates_namespace(monkeypatch):
    monkeypatch.setattr(warehouse, "dotenv_values", lambda *args, **kwargs: {})
    monkeypatch.setenv("DATABRICKS_HOST", "https://offline.invalid")
    monkeypatch.setenv("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/example")
    monkeypatch.setenv("DATABRICKS_CATALOG", "portfolio")
    monkeypatch.setenv("DBT_SCHEMA", "a.b")
    with pytest.raises(ValueError, match="Invalid SQL identifier"):
        warehouse.dbt_environment("databricks")


def test_runner_keeps_existing_profile(scratch, monkeypatch):
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    monkeypatch.setattr(warehouse, "PROJECT", scratch)
    (scratch / "profiles.yml.example").write_text("template")
    assert warehouse.profile_dir() == scratch
    profile = scratch / "profiles.yml"
    assert profile.read_text() == "template"
    profile.write_text("my settings")
    assert warehouse.profile_dir() == scratch
    assert profile.read_text() == "my settings"


@pytest.mark.skipif(
    os.environ.get("WALMART_TEST_WAREHOUSE") != "1",
    reason="Requires the local PostgreSQL server and the Spark dependency group",
)
def test_versioned_sales_and_late_rows(isolated_database, scratch):
    import duckdb

    database = scratch / "history.duckdb"
    outputs = scratch / "dbt"
    delta = scratch / "bronze"
    options = local_jdbc_options(make_conninfo(**isolated_database))
    settings = SeedConfig(customers=40, orders=300)
    with psycopg.connect(**isolated_database) as conn:
        migrate(conn)
        seed(conn, settings)
        member = conn.execute(
            "select is_member from retail.customers where customer_id=1"
        ).fetchone()[0]
        price = conn.execute(
            "select unit_price from retail.products where product_id=1"
        ).fetchone()[0]

    def transform(steps):
        for step in steps:
            warehouse.run_dbt("local", step, database=database, artifacts=outputs, quiet=True)

    spark = local_session()
    try:
        sink = Target(spark, root=delta)
        ingest(sink, jdbc=options, lookup_root=LOOKUP_ROOT.as_uri())
        warehouse.copy_bronze(delta, database)
        transform(("snapshot", "run"))
        with duckdb.connect(str(database)) as db:
            db.execute("create table baseline as select * from walmart_dev_gold.obt_sales")
            # Simulate a delayed row whose source time is below a global high watermark.
            db.execute("""
                delete from walmart_dev_silver.stg_orders
                where order_id = (select order_id from walmart_dev_silver.stg_orders
                                  order by updated_at, order_id limit 1)
            """)
        with psycopg.connect(**isolated_database) as conn:
            change = demo_change(conn, "history")
            assert demo_change(conn, "history")["replayed"]
        ingest(sink, jdbc=options, lookup_root=LOOKUP_ROOT.as_uri())
        warehouse.copy_bronze(delta, database)
    finally:
        spark.stop()

    transform(warehouse.STEPS)
    transform(("snapshot", "run"))  # A retry must not create another version or duplicate sale.
    with duckdb.connect(str(database)) as db:
        db.execute("use walmart_dev_gold")
        assert (
            db.execute("select count(*) from dim_customer").fetchone()[0] == settings.customers + 1
        )
        assert db.execute("select count(*) from dim_product").fetchone()[0] == 241
        assert db.execute("""
            select is_member, is_current from dim_customer where customer_id=1 order by valid_from
        """).fetchall() == [(member, False), (not member, True)]
        new_price = price + Decimal("0.25")
        assert db.execute("""
            select list_price, is_current from dim_product where product_id=1 order by valid_from
        """).fetchall() == [(price, False), (new_price, True)]
        assert db.execute(
            """
            select is_member, list_price, unit_price, net_sales from obt_sales where order_id=?
        """,
            [change["order_id"]],
        ).fetchall() == [(not member, new_price, new_price, 2 * new_price)]
        assert (
            db.execute("""
            select count(*) from (select * from main.baseline except all select * from obt_sales)
        """).fetchone()[0]
            == 0
        )
        assert (
            db.execute("""
            select (select count(*) from obt_sales) - (select count(*) from main.baseline)
        """).fetchone()[0]
            == 1
        )

    # Run the alternate adapter's compiled SELECTs against the *same* isolated
    # history. Do not accidentally certify data from a developer's demo lake.
    compiled = scratch / "compiled"
    warehouse.run_dbt("check", "compile", artifacts=compiled, quiet=True)
    manifest = json.loads((compiled / "manifest.json").read_text("utf8"))
    spark = local_session()
    try:
        with duckdb.connect(str(database), read_only=True) as db:
            db.execute("set timezone='UTC'")
            result = check_spark_sql.verify(spark, db, scratch, manifest, bronze=delta)
            tests = [n for n in manifest["nodes"].values() if n["resource_type"] == "test"]
            assert result["spark_tests"] == len(tests) > 0
            assert result["spark_rows"]["dim_customer"] == settings.customers + 1
            assert result["spark_rows"]["obt_sales"] > 0
    finally:
        spark.stop()
