"""Source contracts shared by PostgreSQL, Parquet staging and Spark."""

import re
from dataclasses import dataclass, replace


def identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch("[A-Za-z_][A-Za-z0-9_]{0,62}", value):
        raise ValueError("Invalid SQL identifier. Use 1 to 63 letters, digits or underscores.")
    return value


@dataclass(frozen=True)
class Source:
    name: str
    key: str
    fields: str
    schema: str = "retail"
    watermark: str = "updated_at"

    @property
    def columns(self) -> dict[str, str]:
        pairs = [field.split() for field in self.fields.split("|")]
        return {
            identifier(self.key): "BIGINT",
            **{identifier(key): dtype for key, dtype in pairs},
            "created_at": "TIMESTAMP",
            identifier(self.watermark): "TIMESTAMP",
        }

    @property
    def relation(self) -> str:
        return f"{identifier(self.schema)}.{identifier(self.name)}"


@dataclass(frozen=True)
class Lookup:
    name: str
    key: str
    attributes: tuple[str, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.key, *self.attributes)

    @property
    def filename(self) -> str:
        return f"{identifier(self.name)}.csv"


SOURCES = (
    Source(
        "stores",
        "store_id",
        "store_number STRING|store_type STRING|city STRING|state_code STRING|"
        "postal_code STRING|time_zone STRING|is_active BOOLEAN",
    ),
    Source(
        "customers",
        "customer_id",
        "first_name STRING|last_name STRING|email STRING|city STRING|state_code STRING|"
        "home_store_id BIGINT|is_member BOOLEAN|is_active BOOLEAN",
    ),
    Source(
        "products",
        "product_id",
        "sku STRING|product_name STRING|brand STRING|category_code STRING|"
        "unit_price DECIMAL(10,2)|unit_cost DECIMAL(10,2)|is_active BOOLEAN",
    ),
    Source(
        "orders",
        "order_id",
        "customer_id BIGINT|store_id BIGINT|ordered_at TIMESTAMP|sales_channel STRING|"
        "payment_method STRING|status STRING",
    ),
    Source(
        "order_items",
        "order_item_id",
        "order_id BIGINT|line_number SMALLINT|product_id BIGINT|quantity INT|"
        "unit_price DECIMAL(10,2)|unit_cost DECIMAL(10,2)|discount_amount DECIMAL(13,2)|"
        "line_total DECIMAL(13,2)",
    ),
)
LOOKUPS = (
    Lookup("category_map", "category_code", ("category_name", "department")),
    Lookup("state_regions", "state_code", ("state_name", "region")),
)


def sources_for(schema: str) -> tuple[Source, ...]:
    """Keep the canonical target names while selecting a retailer's PostgreSQL schema."""
    name = identifier(schema)
    if name != name.lower():
        raise ValueError("The PostgreSQL schema must be lowercase")
    return tuple(replace(spec, schema=name) for spec in SOURCES)


def require_contract(spec: Source, actual: dict[str, str], *, jdbc: bool = False) -> None:
    """Reject missing, unexpected and retyped fields before any lossy cast."""
    expected = spec.columns
    missing = expected.keys() - actual.keys()
    extra = actual.keys() - expected.keys()
    invalid = [
        column
        for column, dtype in expected.items()
        if column in actual
        and actual[column] != dtype
        # PostgreSQL int2 can be widened to int by Spark's JDBC reader.
        and not (jdbc and dtype == "SMALLINT" and actual[column] == "INT")
    ]
    if missing or extra or invalid:
        raise ValueError(
            f"Schema drift in {spec.name}: {len(missing)} missing, {len(extra)} unexpected, "
            f"{len(invalid)} incompatible columns"
        )
