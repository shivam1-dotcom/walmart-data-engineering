"""Load an initial dataset using PostgreSQL COPY, preserving later source edits."""

import re
from dataclasses import asdict

import psycopg
from psycopg import sql

from ..database import TABLES, SourceError, counts, lock_setup, record, recorded, validate
from .generate import RetailGenerator, SeedConfig

KEYS = {
    "stores": "store_id",
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}


def copy_rows(conn: psycopg.Connection, table: str, rows: list) -> None:
    columns = sql.SQL(", ").join(map(sql.Identifier, rows[0]._fields))
    statement = sql.SQL("COPY retail.{} ({}) FROM STDIN").format(sql.Identifier(table), columns)
    with conn.cursor() as cur, cur.copy(statement) as sink:
        for row in rows:
            sink.write_row(row)


def seed(conn: psycopg.Connection, config: SeedConfig) -> bool:
    """Return False for an identical retry. Never truncate or replace existing sales."""
    lock_setup(conn)
    previous = recorded(conn, "initial_seed")
    if previous:
        if previous["config"] != asdict(config):
            raise SourceError("Different seed already loaded. Choose a new empty database.")
        current = counts(conn)
        if any(current[table] < initial for table, initial in previous["counts"].items()):
            raise SourceError("Row counts fell below the initial seed. Check for deletions.")
        validate(conn)
        return False

    names = sql.SQL(", ").join(sql.Identifier("retail", table) for table in TABLES)
    conn.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(names))
    if any(counts(conn).values()):
        raise SourceError("The source already contains data. Refusing to overwrite it.")

    data = RetailGenerator(config)
    copy_rows(conn, "stores", data.stores)
    copy_rows(conn, "customers", data.customers)
    copy_rows(conn, "products", data.products)
    line_count = 0
    for orders, items in data.batches():
        copy_rows(conn, "orders", orders)
        copy_rows(conn, "order_items", items)
        line_count += len(items)

    expected = {
        "stores": len(data.stores),
        "customers": config.customers,
        "products": len(data.products),
        "orders": config.orders,
        "order_items": line_count,
    }
    if counts(conn) != expected:
        raise SourceError("Loaded row counts differ from the generated batches.")
    # COPY supplied contiguous IDs starting at one. Restart each identity transactionally.
    for table, key in KEYS.items():
        conn.execute(
            sql.SQL("ALTER TABLE retail.{} ALTER COLUMN {} RESTART WITH {}").format(
                sql.Identifier(table), sql.Identifier(key), sql.Literal(expected[table] + 1)
            )
        )
    validate(conn)
    record(conn, "initial_seed", {"config": asdict(config), "counts": expected})
    return True


def demo_change(conn: psycopg.Connection, batch_id: str) -> dict:
    """A retry-safe source change for practicing inserts, updates and dimension history."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", batch_id):
        raise SourceError("Use a short alphanumeric batch ID with optional dashes or underscores.")
    lock_setup(conn)
    if not recorded(conn, "initial_seed"):
        raise SourceError("Run the initial seed before creating sample changes.")
    key = f"demo:{batch_id}"
    if previous := recorded(conn, key):
        return {**previous, "replayed": True}

    row = conn.execute(
        """
        WITH buyer AS (
            UPDATE retail.customers SET is_member = NOT is_member
            WHERE customer_id = 1 AND is_active
            RETURNING customer_id, home_store_id, updated_at
        ), offer AS (
            UPDATE retail.products SET unit_price = unit_price + 0.25
            WHERE product_id = 1 AND is_active
            RETURNING product_id, unit_price, unit_cost, updated_at
        ), checkout AS MATERIALIZED (
            -- The update triggers run after statement_timestamp(). Establish a new
            -- checkout instant so this sale joins to the two newly effective versions.
            SELECT buyer.customer_id, buyer.home_store_id,
                   greatest(clock_timestamp(), buyer.updated_at, offer.updated_at) AS placed
            FROM buyer CROSS JOIN offer
        ), purchase AS (
            INSERT INTO retail.orders (
                customer_id, store_id, sales_channel, payment_method, status,
                ordered_at, created_at, updated_at
            )
            SELECT customer_id, home_store_id, 'in_store', 'debit_card', 'completed',
                   placed, placed, placed FROM checkout
            RETURNING order_id, ordered_at
        )
        INSERT INTO retail.order_items (
            order_id, line_number, product_id, quantity, unit_price, unit_cost,
            created_at, updated_at
        )
        SELECT order_id, 1, product_id, 2, unit_price, unit_cost, ordered_at, ordered_at
        FROM purchase CROSS JOIN offer
        RETURNING order_id, order_item_id
        """
    ).fetchone()
    if not row:
        raise SourceError("The demo requires active customer 1 and product 1.")
    result = {"batch_id": batch_id, "order_id": row[0], "order_item_id": row[1]}
    validate(conn)
    record(conn, key, result)
    return {**result, "replayed": False}
