"""Opt-in tests on a disposable database in the project-local cluster only."""

import os
from decimal import Decimal

import psycopg
import pytest
from psycopg.errors import CheckViolation, ForeignKeyViolation, UniqueViolation

from sql_source.database import SourceError, counts, migrate, recorded, sales_summary, validate
from sql_source.seed.generate import RetailGenerator, SeedConfig
from sql_source.seed.load import demo_change, seed

pytestmark = pytest.mark.skipif(
    os.environ.get("WALMART_TEST_LOCAL") != "1", reason="Set WALMART_TEST_LOCAL=1 for PostgreSQL"
)
CONFIG = SeedConfig(customers=25, orders=100)


@pytest.fixture
def db(isolated_database):
    with psycopg.connect(**isolated_database) as connection:
        with connection.transaction(force_rollback=True):
            assert migrate(connection) == ["001_retail.sql"]
            yield connection


def test_migration_and_seed_retries(db):
    assert migrate(db) == []
    assert seed(db, CONFIG)
    baseline = counts(db)
    assert baseline["orders"] == 100
    assert baseline["stores"] == 12
    assert baseline["order_items"] >= 100
    assert not any(validate(db).values())
    assert not seed(db, CONFIG)
    assert counts(db) == baseline
    with pytest.raises(SourceError, match="Different seed"):
        seed(db, SeedConfig(orders=5))
    assert counts(db) == baseline


def test_partial_seed_rolls_back(db, monkeypatch):
    original = RetailGenerator.batches

    def broken_batch(self):
        yield next(original(self, batch_size=3))
        raise RuntimeError("interrupted after a COPY batch")

    monkeypatch.setattr(RetailGenerator, "batches", broken_batch)
    with pytest.raises(RuntimeError, match="interrupted"), db.transaction():
        seed(db, CONFIG)
    assert not any(counts(db).values())
    assert recorded(db, "initial_seed") is None


def test_missing_seed_rows_are_reported_without_rewriting(db):
    seed(db, CONFIG)
    db.execute("DELETE FROM retail.order_items WHERE order_id=1")
    db.execute("DELETE FROM retail.orders WHERE order_id=1")
    with pytest.raises(SourceError, match="Row counts fell"):
        seed(db, CONFIG)
    assert counts(db)["orders"] == CONFIG.orders - 1


def test_ddl_drift_is_detected(db):
    db.execute("UPDATE walmart_setup.history SET details = jsonb_build_object('sha256', 'changed')")
    with pytest.raises(SourceError, match="changed after deployment"):
        migrate(db)


def test_existing_rows_are_protected(db):
    db.execute(
        """
        INSERT INTO retail.stores
            (store_number, store_type, city, state_code, postal_code, time_zone)
        VALUES ('TEST', 'supercenter', 'Seattle', 'WA', '98101', 'America/Los_Angeles')
        """
    )
    with pytest.raises(SourceError, match="already contains data"):
        seed(db, CONFIG)
    assert counts(db)["stores"] == 1


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("UPDATE retail.order_items SET quantity=0 WHERE order_item_id=1", CheckViolation),
        (
            "UPDATE retail.order_items SET discount_amount=999999 WHERE order_item_id=1",
            CheckViolation,
        ),
        ("UPDATE retail.customers SET created_at=now() WHERE customer_id=1", CheckViolation),
        ("UPDATE retail.orders SET customer_id=-10 WHERE order_id=1", ForeignKeyViolation),
        ("UPDATE retail.orders SET status='lost' WHERE order_id=1", CheckViolation),
        ("UPDATE retail.products SET sku='SKU-000002' WHERE product_id=1", UniqueViolation),
    ],
)
def test_constraints_reject_invalid_writes(db, statement, error):
    seed(db, CONFIG)
    with pytest.raises(error), db.transaction():
        db.execute(statement)
    assert not any(validate(db).values())


def test_incremental_change_keeps_historical_prices_and_retries(db):
    seed(db, CONFIG)
    before = counts(db)
    member, customer_time = db.execute(
        "SELECT is_member, updated_at FROM retail.customers WHERE customer_id=1"
    ).fetchone()
    price, product_time = db.execute(
        "SELECT unit_price, updated_at FROM retail.products WHERE product_id=1"
    ).fetchone()
    old_total = db.execute("SELECT sum(line_total) FROM retail.order_items").fetchone()[0]
    change = demo_change(db, "batch_1")
    assert change["order_id"] == before["orders"] + 1
    assert change["order_item_id"] == before["order_items"] + 1
    assert db.execute(
        """
        SELECT o.ordered_at >= greatest(c.updated_at, p.updated_at),
               o.ordered_at = i.created_at
        FROM retail.orders o
        JOIN retail.order_items i USING (order_id)
        JOIN retail.customers c USING (customer_id)
        JOIN retail.products p USING (product_id)
        WHERE o.order_id = %s
        """,
        (change["order_id"],),
    ).fetchone() == (True, True)
    assert not change["replayed"]
    assert demo_change(db, "batch_1") == {**change, "replayed": True}
    assert not seed(db, CONFIG)
    assert counts(db)["orders"] == before["orders"] + 1
    assert counts(db)["order_items"] == before["order_items"] + 1
    assert db.execute(
        "SELECT is_member, updated_at > %s FROM retail.customers WHERE customer_id=1",
        (customer_time,),
    ).fetchone() == (not member, True)
    new_price = price + Decimal("0.25")
    assert db.execute(
        "SELECT unit_price, updated_at > %s FROM retail.products WHERE product_id=1",
        (product_time,),
    ).fetchone() == (new_price, True)
    assert (
        db.execute(
            "SELECT sum(line_total) FROM retail.order_items WHERE order_id < %s",
            (change["order_id"],),
        ).fetchone()[0]
        == old_total
    )
    assert (
        db.execute(
            "SELECT line_total FROM retail.order_items WHERE order_item_id=%s",
            (change["order_item_id"],),
        ).fetchone()[0]
        == new_price * 2
    )


def test_watermark_ties_and_stale_client_timestamp(db):
    seed(db, CONFIG)
    rows = db.execute(
        """
        SELECT updated_at, order_item_id FROM retail.order_items
        ORDER BY updated_at, order_item_id
        """
    ).fetchall()
    assert len({stamp for stamp, _ in rows}) < len(rows)
    page = db.execute(
        """
        SELECT updated_at, order_item_id FROM retail.order_items
        WHERE (updated_at, order_item_id) > (%s, %s)
        ORDER BY updated_at, order_item_id
        """,
        rows[0],
    ).fetchall()
    assert page == rows[1:]
    changed = db.execute(
        """
        UPDATE retail.order_items SET updated_at = '2001-01-01'
        WHERE order_item_id = %s RETURNING updated_at
        """,
        (rows[0][1],),
    ).fetchone()[0]
    assert changed > rows[0][0]


def test_full_reference_totals_and_status_rules(db):
    seed(db, SeedConfig())
    assert counts(db) == {
        "customers": 2000,
        "stores": 12,
        "products": 240,
        "orders": 20000,
        "order_items": 80951,
    }
    summaries = {row["status"]: row for row in sales_summary(db)}
    completed = summaries.pop("completed")
    assert completed["orders"] == 18806
    assert completed["sales_usd"] == Decimal("829283.04")
    assert completed["gross_usd"] - completed["discount_usd"] == completed["sales_usd"]
    assert set(summaries) == {"pending", "returned", "cancelled"}
    assert all(row["sales_usd"] == 0 for row in summaries.values())


def test_physical_source_drift_and_custom_namespace(db):
    from databricks_notebooks.config.sources import sources_for
    from databricks_notebooks.shared.staging import validate_postgres

    db.execute("alter schema retail rename to outlet")
    tables = sources_for("outlet")
    validate_postgres(db, tables)
    db.execute("alter table outlet.stores add column extra text")
    with pytest.raises(ValueError, match="1 unexpected"):
        validate_postgres(db, tables)
    db.execute("alter table outlet.stores drop column extra")
    db.execute("alter table outlet.products alter column unit_price type numeric(11,2)")
    with pytest.raises(ValueError, match="1 incompatible"):
        validate_postgres(db, tables)
