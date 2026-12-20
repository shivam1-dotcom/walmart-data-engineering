"""Exercise the actual SQL on DuckDB, including errors which leave totals unchanged."""

from pathlib import Path

import pytest
from jinja2 import Environment, StrictUndefined

from scripts.benchmark import evaluate

ROOT = Path(__file__).resolve().parents[1] / "dbt_walmart"


def test_late_keys_survive_prefilter():
    pytest.importorskip("duckdb")
    actual = evaluate("duckdb", 1000, 3)
    assert actual["selected"] == 11
    assert all(len(series) == 3 for series in actual["samples_ms"].values())
    with pytest.raises(ValueError):
        evaluate("duckdb", 0, 1)


def test_offsetting_profit_errors_and_missing_lines_are_visible():
    duckdb = pytest.importorskip("duckdb")
    sql = (ROOT / "tests/reconcile_bronze_to_gold.sql").read_text("utf8")
    template = Environment(undefined=StrictUndefined, autoescape=False).from_string(sql)  # noqa: S701
    statement = template.render(source=lambda _, table: table, ref=lambda t: t)
    with duckdb.connect() as conn:
        conn.execute("""
            create table orders as select 1 as order_id, 4 as customer_id, 3 as store_id,
                timestamp '2025-03-01' as ordered_at, 'completed' as status;
            create table order_items as
                select i as order_item_id, 1 as order_id, i as product_id,
                       2 as quantity, 10 as unit_price, 3 as unit_cost, 1 as discount_amount
                from range(1, 3) t(i);
            create table fct_sales as select i.*, o.store_id, o.customer_id, o.ordered_at,
                status as order_status, true as is_completed, 19 as line_total,
                19 as net_sales, 13 as gross_profit, 2 as units_sold, 6 as cost_of_goods,
                20 as gross_sales, 1 as sales_discount
                from order_items i join orders o using(order_id);
            create table obt_sales as select * from fct_sales
        """)
        assert conn.execute(statement).fetchall() == []
        conn.execute("update obt_sales set gross_profit=10+order_item_id*2")
        assert conn.execute("select sum(gross_profit) from obt_sales").fetchone() == (26,)
        assert sorted(conn.execute(statement).fetchall()) == [(1,), (2,)]
        conn.execute("update obt_sales set gross_profit=13")
        conn.execute("delete from fct_sales where order_item_id=1")
        conn.execute("update obt_sales set units_sold=null where order_item_id=2")
        assert sorted(conn.execute(statement).fetchall()) == [(1,), (2,)]


def test_scd_boundaries_half_open():
    duckdb = pytest.importorskip("duckdb")
    macros = (ROOT / "macros/versioning.sql").read_text("utf8")
    # Use the project's real dbt macro, including its comparisons at equality.
    context = Environment(autoescape=False).from_string(macros).make_module()  # noqa: S701
    condition = context.valid_at("d", "t")
    query = f"""
        select t, d.version from (values (9),(10),(19),(20),(21)) times(t)
        left join (values (1,10,20),(2,20,null)) d(version,valid_from,valid_to)
        on {condition} order by t
    """  # noqa: S608 - local macro
    with duckdb.connect() as conn:
        assert conn.execute(query).fetchall() == [(9, None), (10, 1), (19, 1), (20, 2), (21, 2)]
