"""Cross-engine validation of the small portfolio dataset using Delta Lake's Rust reader."""

from decimal import Decimal
from pathlib import Path

from databricks_notebooks.config.sources import LOOKUPS, sources_for
from databricks_notebooks.shared.lookups import validate_csv
from databricks_notebooks.shared.staging import arrow_schema


def reconcile(root: Path, *, source_schema: str = "retail") -> dict:
    import pyarrow as pa
    from deltalake import DeltaTable
    from psycopg import sql
    from psycopg.rows import dict_row

    from sql_source.database import connect

    if not (root / "_bronze_runs" / "_delta_log").exists():
        raise ValueError("No completed local ingestion. Run the local command first.")
    counts = {}
    lookup_keys = {}
    for spec in LOOKUPS:
        rows = DeltaTable(str(root / spec.name)).to_pyarrow_table(
            engine="datafusion", columns=list(spec.columns)
        )
        expected = validate_csv(
            spec,
            (Path(__file__).resolve().parents[1] / "data" / "lookups" / spec.filename).read_bytes(),
        )
        if sorted(rows.to_pylist(), key=lambda r: r[spec.key]) != sorted(
            expected, key=lambda r: r[spec.key]
        ):
            raise ValueError(f"Lookup mismatch: {spec.name}")
        lookup_keys[spec.key] = set(rows[spec.key].to_pylist())
        counts[spec.name] = len(rows)

    completed = set()
    total = Decimal("0.00")
    with connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        conn.execute("SET LOCAL TIME ZONE 'UTC'")
        for source in sources_for(source_schema):
            schema = arrow_schema(source)
            data = DeltaTable(str(root / source.name)).to_pyarrow_table(
                engine="datafusion", columns=schema.names
            )
            data = data.cast(schema).sort_by([(source.key, "ascending")])
            columns = sql.SQL(", ").join(map(sql.Identifier, schema.names))
            query = sql.SQL("SELECT {} FROM {} ORDER BY {}").format(
                columns, sql.Identifier(source.schema, source.name), sql.Identifier(source.key)
            )
            offset = 0
            with conn.cursor(name=f"verify_{source.name}", row_factory=dict_row) as cur:
                cur.execute(query)
                while batch := cur.fetchmany(5000):
                    expected = pa.Table.from_pylist(batch, schema=schema)
                    if not data.slice(offset, len(batch)).equals(expected):
                        raise ValueError(f"Source values differ: {source.name} at batch {offset}")
                    offset += len(batch)
            if offset != len(data):
                raise ValueError(f"Unexpected extra rows in {source.name}")
            counts[source.name] = offset
            for key, valid in lookup_keys.items():
                if key in schema.names and set(data[key].to_pylist()) - valid:
                    raise ValueError(f"Unmapped {key} in {source.name}")
            if source.name == "orders":
                completed = {
                    row["order_id"]
                    for row in data.select(["status", "order_id"]).to_pylist()
                    if row["status"] == "completed"
                }
            if source.name == "order_items":
                total = sum(
                    (
                        r["line_total"]
                        for r in data.select(["order_id", "line_total"]).to_pylist()
                        if r["order_id"] in completed
                    ),
                    Decimal("0.00"),
                )
        expected_sales = conn.execute(
            sql.SQL("""
            SELECT count(DISTINCT order_id),
                   coalesce(sum(quantity * unit_price - discount_amount), 0)
            FROM {0}.orders JOIN {0}.order_items USING (order_id)
            WHERE status = 'completed'
            """).format(sql.Identifier(source_schema))
        ).fetchone()
        if expected_sales != (len(completed), total):
            raise ValueError("Completed order totals do not reconcile")
    return {
        "matched_rows": counts,
        "completed_orders": len(completed),
        "completed_sales_usd": total,
    }
