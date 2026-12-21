"""A small, strict TOML contract. All paths are relative to the profile file."""

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

from databricks_notebooks.config.runtime import DEFAULT_BRONZE, DEFAULT_SCHEMA
from databricks_notebooks.config.sources import LOOKUPS, SOURCES, identifier

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "corner-market" / "retail.toml"
TABLES = {spec.name: tuple(spec.columns) for spec in (*SOURCES, *LOOKUPS)}
OPTIONS = {"id", "title", "input", "bronze_schema", "schema_prefix", "files", "columns", "values"}
DOMAINS = {
    "orders.status": {"completed", "returned", "cancelled", "pending"},
    "orders.sales_channel": {"in_store", "delivery", "pickup"},
    "orders.payment_method": {"cash", "debit_card", "credit_card", "gift_card", "digital_wallet"},
    "stores.store_type": {"supercenter", "neighborhood_market"},
    "state_regions.region": {"South", "Midwest", "Northeast", "West"},
}


class ContractError(ValueError):
    """An input problem safe to report without echoing the offending value."""


@dataclass(frozen=True)
class Dataset:
    id: str
    title: str
    bronze_schema: str
    schema_prefix: str
    files: dict[str, Path]
    columns: dict[str, dict[str, str]]
    values: dict[str, dict[str, str]]


def mapping(value: object, allowed: set[str] | None = None) -> dict:
    if not isinstance(value, dict) or (allowed is not None and value.keys() - allowed):
        raise ContractError("Unknown or invalid configuration key")
    return value


def load(path: Path) -> Dataset:
    """Validate schema names and explicit aliases. Unknown fields never disappear silently."""
    try:
        raw = tomllib.loads(path.read_text("utf8"))
    except (OSError, ValueError) as exc:
        raise ContractError("Cannot read a valid TOML profile") from exc
    mapping(raw, OPTIONS)
    name = raw.get("id")
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,47}", name):
        raise ContractError("Use a lowercase dataset id starting with a letter")
    if name in {"aux", "prn", "nul", "con"} or re.fullmatch(r"(com|lpt)[1-9]", name):
        raise ContractError("Reserved dataset id")
    title = raw.get("title", name)
    if not isinstance(title, str) or not 1 <= len(title.strip()) <= 64 or not title.isprintable():
        raise ContractError("Use a printable title of 1 to 64 characters")
    bronze = raw.get("bronze_schema", DEFAULT_BRONZE)
    prefix = raw.get("schema_prefix", DEFAULT_SCHEMA)
    for value in (bronze, prefix):
        try:
            identifier(value)
        except ValueError:
            raise ContractError("Invalid schema name") from None
        if not re.fullmatch("[a-z][a-z0-9_]{0,47}", value):
            raise ContractError("Use lowercase schema names up to 48 characters")
    if bronze in {prefix + s for s in ("", "_gold", "_silver", "_history")} or bronze in {
        "information_schema",
        "main",
        "pg_catalog",
        "temp",
    }:
        raise ContractError("Choose a dedicated Bronze schema")
    directory = raw.get("input", ".")
    if not isinstance(directory, str) or not directory.strip():
        raise ContractError("Specify the input directory")
    root = (path.resolve().parent / directory).resolve()
    overrides = mapping(raw.get("files", {}), set(TABLES))
    aliases = mapping(raw.get("columns", {}), set(TABLES))
    files = {}
    columns = {}
    for table, fields in TABLES.items():
        basename = overrides.get(table, table + ".csv")
        if not isinstance(basename, str) or not re.fullmatch(
            r"[a-zA-Z0-9][a-zA-Z0-9._ -]*\.csv", basename
        ):
            raise ContractError(f"Invalid CSV filename for {table}")
        file = root / basename
        if file.is_symlink() or not file.is_file() or file.resolve().parent != root:
            raise ContractError(f"Missing or unsafe input file for {table}")
        files[table] = file
        names = mapping(aliases.get(table, {}), set(fields))
        header = [names.get(k, k) for k in fields]
        if any(not isinstance(k, str) or not k.strip() for k in header) or len(set(header)) != len(
            header
        ):
            raise ContractError(f"Invalid or duplicate column mappings for {table}")
        columns[table] = dict(zip(fields, header, strict=True))
    if len(set(files.values())) != len(files):
        raise ContractError("Each table needs a separate file")
    values = mapping(raw.get("values", {}), set(DOMAINS))
    for field, translations in values.items():
        if any(
            not key.strip() or not isinstance(v, str) or v not in DOMAINS[field]
            for key, v in mapping(translations).items()
        ):
            raise ContractError(f"Invalid canonical value for {field}")
    return Dataset(name, title.strip(), bronze, prefix, files, columns, values)
