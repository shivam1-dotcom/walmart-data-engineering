"""Read bounded, complete CSV images into the same typed contracts as PostgreSQL."""

from __future__ import annotations

import csv
import io
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from databricks_notebooks.config.sources import LOOKUPS, SOURCES
from databricks_notebooks.shared.lookups import validate_csv
from databricks_notebooks.shared.staging import arrow_schema, finish_batch
from databricks_notebooks.shared.windows import FLOOR, UTC, parse_utc
from retail.config import DOMAINS, ContractError, Dataset

if TYPE_CHECKING:
    import pyarrow as pa


def typed(value: str, kind: str) -> str | bool | int | Decimal | datetime:
    if not value or value.strip() != value or "\x00" in value:
        raise ValueError("Missing or padded value")
    if kind == "STRING":
        return value
    if kind == "BOOLEAN":
        if value.lower() not in {"true", "false"}:
            raise ValueError("Expected a boolean")
        return value.lower() == "true"
    if kind == "TIMESTAMP":
        stamp = parse_utc(value)
        if stamp < FLOOR:
            raise ValueError("Timestamp predates the ingestion floor")
        return stamp
    if kind.startswith("DECIMAL"):
        if not re.fullmatch(r"\d+(?:\.\d{1,2})?", value):
            raise ValueError("Expected nonnegative decimal money")
        if len(value.split(".")[0].lstrip("0")) > int(kind[8:].split(",")[0]) - 2:
            raise ValueError("Outside decimal precision")
        return Decimal(value)
    if not re.fullmatch(r"[0-9]+", value):
        raise ValueError("Expected an integer")
    result = int(value)
    if not 0 < result <= {"BIGINT": 2**63 - 1, "SMALLINT": 32767, "INT": 2**31 - 1}[kind]:
        raise ValueError("Out of range")
    return result


def read_table(cfg: Dataset, name: str, types: dict[str, str], key: str) -> list[dict[str, Any]]:
    """Return canonical rows. Errors identify a cell without printing any customer data."""
    mapping = cfg.columns[name]
    seen = set()
    result = []
    try:
        with cfg.files[name].open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream, strict=True)
            header = reader.fieldnames or []
            if len(header) != len(mapping) or set(header) != set(mapping.values()):
                raise ContractError(f"Schema drift in {name}. Check headers and aliases")
            for row in reader:
                if None in row:
                    raise ContractError(f"Extra field in {name} at row {reader.line_num}")
                out = {}
                for column, alias in mapping.items():
                    field = f"{name}.{column}"
                    value = cfg.values.get(field, {}).get(row[alias], row[alias])
                    try:
                        out[column] = typed(value, types[column])
                        if field in DOMAINS and out[column] not in DOMAINS[field]:
                            raise ValueError("Unknown enum")
                        if field == "stores.time_zone":
                            ZoneInfo(value)
                    except (ValueError, ZoneInfoNotFoundError, OverflowError):
                        raise ContractError(f"Invalid {field} at row {reader.line_num}") from None
                if out[key] in seen:
                    raise ContractError(f"Duplicate key in {name} at row {reader.line_num}")
                seen.add(out[key])
                if "updated_at" in out and out["updated_at"] < out["created_at"]:
                    raise ContractError(f"Invalid version time in {name} at row {reader.line_num}")
                result.append(out)
    except (csv.Error, OSError, UnicodeError):
        raise ContractError(f"Unreadable or malformed CSV for {name}") from None
    if not result:
        raise ContractError(f"Empty table {name}")
    return result


def check_relations(rows: dict[str, list[dict]]) -> None:
    """Validate keys and checkout arithmetic before producing a reusable batch."""
    index = {s.name: {r[s.key]: r for r in rows[s.name]} for s in (*SOURCES, *LOOKUPS)}
    parents = [
        ("stores", "state_code", "state_regions"),
        ("customers", "home_store_id", "stores"),
        ("products", "category_code", "category_map"),
        ("orders", "customer_id", "customers"),
        ("orders", "store_id", "stores"),
        ("order_items", "order_id", "orders"),
        ("order_items", "product_id", "products"),
    ]
    for table, field, parent in parents:
        if any(row[field] not in index[parent] for row in rows[table]):
            raise ContractError(f"Missing {parent} reference for {table}.{field}")
    if any(p["unit_price"] <= 0 for p in rows["products"]):
        raise ContractError("Invalid product price")
    if len({c["email"].lower() for c in rows["customers"]}) != len(rows["customers"]):
        raise ContractError("Duplicate customer email")
    for table, column in (("stores", "store_number"), ("products", "sku")):
        if len({r[column].upper() for r in rows[table]}) != len(rows[table]):
            raise ContractError(f"Duplicate {table}.{column}")
    numbers = {order: set() for order in index["orders"]}
    products = set()
    for line in rows["order_items"]:
        order = line["order_id"]
        product = line["product_id"]
        number = line["line_number"]
        if number in numbers[order] or (order, product) in products:
            raise ContractError("Duplicate basket line or product")
        numbers[order].add(number)
        products.add((order, product))
        if (
            line["unit_price"] <= 0
            or line["quantity"] > 999
            or line["line_total"] != line["quantity"] * line["unit_price"] - line["discount_amount"]
        ):
            raise ContractError("Checkout line does not reconcile")
        if (
            line["created_at"] < index["orders"][order]["created_at"]
            or index["orders"][order]["ordered_at"] < index["products"][product]["created_at"]
        ):
            raise ContractError("Invalid item history")
    for order in rows["orders"]:
        lines = numbers[order["order_id"]]
        if not lines or max(lines) != len(lines):
            raise ContractError("Missing order items or nonconsecutive line numbers")
        if (
            order["ordered_at"] > order["created_at"]
            or order["ordered_at"] < index["customers"][order["customer_id"]]["created_at"]
            or order["ordered_at"] < index["stores"][order["store_id"]]["created_at"]
        ):
            raise ContractError("Invalid order history")
        if order["payment_method"] == "cash" and order["sales_channel"] != "in_store":
            raise ContractError("Cash is only valid for in-store orders")


def as_csv(rows: list[dict]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf8")


def read(cfg: Dataset) -> dict[str, pa.Table]:
    """Load one small complete image in memory. Use PostgreSQL staging at larger scale."""
    import pyarrow as pa

    rows = {s.name: read_table(cfg, s.name, s.columns, s.key) for s in SOURCES}
    for ref in LOOKUPS:
        raw = read_table(cfg, ref.name, dict.fromkeys(ref.columns, "STRING"), ref.key)
        rows[ref.name] = validate_csv(ref, as_csv(raw))
    check_relations(rows)
    tables = {s.name: pa.Table.from_pylist(rows[s.name], schema=arrow_schema(s)) for s in SOURCES}
    for ref in LOOKUPS:
        tables[ref.name] = pa.Table.from_pylist(rows[ref.name])
    return tables


def stage_csv(tables: dict[str, pa.Table], directory: Path, end: datetime) -> dict:
    """Create an immutable Spark input under the same contract as PostgreSQL stage."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    if end.tzinfo is None or end <= FLOOR or end > datetime.now(UTC):
        raise ContractError("A closed snapshot needs a past UTC boundary")
    if any(pc.max(tables[s.name][s.watermark]).as_py() >= end for s in SOURCES):
        raise ContractError("The exclusive snapshot end must cover all input versions")
    directory.mkdir(parents=True, exist_ok=False)
    counts = {}
    for s in SOURCES:
        pq.write_table(tables[s.name], directory / f"{s.name}.parquet", compression="snappy")
        counts[s.name] = len(tables[s.name])
    lookups = {ref.filename: as_csv(tables[ref.name].to_pylist()) for ref in LOOKUPS}
    for name, content in lookups.items():
        (directory / name).write_bytes(content)
    info = {
        "start": FLOOR.isoformat(),
        "end": end.isoformat(),
        "counts": counts,
        "source_schema": "retail",
    }
    return finish_batch(directory, info, lookups)
