"""Build a portable, network-free report from tested Gold aggregates or the included sample."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from databricks_notebooks.config.sources import LOOKUPS, SOURCES, identifier

ROOT = Path(__file__).resolve().parents[1]
ASSETS = ROOT / "dashboard"
REPORT = ROOT / "data" / "generated" / "retail-sales.html"
SAMPLE = ASSETS / "sample.json"


def dbt_counts(artifacts: Path) -> dict:
    counts = {}
    previous = None
    for step in ("snapshot", "run", "test"):
        path = artifacts / f"results-{step}.json"
        result = json.loads(path.read_text("utf-8"))
        timestamp = result["metadata"]["generated_at"]
        if not timestamp:
            raise ValueError(f"Pending or failed dbt {step}. Run the full pipeline first.")
        # Compare instants, including offsets and optional fractional seconds.
        instant = datetime.fromisoformat(timestamp)
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=UTC)
        if previous is not None and instant < previous:
            raise ValueError("Run snapshot, run and test in that order before reporting")
        previous = instant
        rows = result["results"]
        if not rows or any(row["status"] not in {"success", "pass"} for row in rows):
            raise ValueError(f"Missing or failed dbt {step} results")
        counts[step] = len(rows)
    return counts


def performance(artifacts: Path) -> dict:
    """Capture the time of the verified build, never the time a viewer opens the HTML."""
    timings = {}
    for step in ("snapshot", "run", "test"):
        result = json.loads((artifacts / f"results-{step}.json").read_text("utf8"))
        timings[step] = round(result["elapsed_time"] * 1000) if "elapsed_time" in result else None
    return {"dbt_ms": timings, "checked_at": result["metadata"]["generated_at"]}


def collect(
    conn,
    artifacts: Path,
    *,
    bronze_schema: str = "walmart_bronze",
    gold_schema: str = "walmart_dev_gold",
    title: str = "Walmart retail",
    origin: str = "local",
) -> dict:
    """Cross-check baskets, quantities, profit and sales in integer cents before export."""
    gold = identifier(gold_schema)
    bronze = identifier(bronze_schema)
    if origin not in {"sample", "example", "local", "csv"}:
        raise ValueError("Invalid report origin")
    counts = dbt_counts(artifacts)
    stores = {}
    groups = {}
    statement = (
        (ASSETS / "aggregate.sql").read_text("utf-8").replace("walmart_dev_gold.", f'"{gold}".')
    )
    for row in conn.execute(statement).fetchall():
        year, month, store, city, state, region, channel, category, orders, sales, profit, units = (
            row
        )
        stores[str(store)] = {"city": city, "state": state, "region": region}
        if any(abs(v) > 2**53 - 1 for v in (orders, sales, profit, units, store)):
            raise ValueError("Aggregate exceeds browser integer precision")
        key = (year, month, store, channel)
        if category is None:
            groups[key] = {
                "year": year,
                "month": month,
                "store": store,
                "channel": channel,
                "orders": orders,
                "sales": sales,
                "profit": profit,
                "units": units,
                "categories": {},
            }
        else:
            groups[key]["categories"][category] = [sales, units, profit]
    if not groups:
        raise ValueError("No completed sales available")
    for group in groups.values():
        for i, name in enumerate(("sales", "units", "profit")):
            if sum(x[i] for x in group["categories"].values()) != group[name]:
                raise ValueError("Invalid category allocation")

    overview = dict(
        conn.execute(f"""
        select order_status, count(distinct order_id)
        from "{gold}".obt_sales group by order_status order by order_status
    """).fetchall()  # noqa: S608 - checked schema
    )
    if sum(row["orders"] for row in groups.values()) != overview.get("completed"):
        raise ValueError("The same checkout appears in multiple buckets")
    sums = tuple(sum(r[k] for r in groups.values()) for k in ("sales", "profit", "units"))
    if any(
        sum(abs(r[key]) for r in groups.values()) > 2**53 - 1
        for key in ("sales", "profit", "units")
    ):
        raise ValueError("Report exceeds browser integer precision")
    for table in ("fct_sales", "obt_sales"):
        actual = conn.execute(f"""
            select count(*),count(distinct order_item_id),cast(sum(net_sales)*100 as bigint),
                   cast(sum(gross_profit)*100 as bigint),sum(units_sold)
            from "{gold}".{table}
        """).fetchone()  # noqa: S608 - checked schema and fixed table names
        if actual[0] != actual[1] or sums != actual[2:]:
            raise ValueError(f"Duplicate keys or inconsistent amounts in {table}")
        if actual[0] != counts.setdefault("lines", actual[0]):
            raise ValueError("Missing BI lines")
    counts["bronze"] = {}
    for spec in (*SOURCES, *LOOKUPS):
        counts["bronze"][spec.name] = conn.execute(
            f'select count(*) from "{bronze}".{spec.name}'  # noqa: S608 - checked identifiers
        ).fetchone()[0]
    if (
        counts["bronze"]["orders"] != sum(overview.values())
        or counts["bronze"]["order_items"] != counts["lines"]
    ):
        raise ValueError("Missing orders or lines in Gold")
    health = performance(artifacts)
    recent = conn.execute(f"""
        select table_name, rows_read, rows_written, duration_ms
        from "{bronze}"._bronze_runs
        qualify row_number() over(partition by table_name order by completed_at desc,run_id desc)=1
        order by table_name
    """).fetchall()  # noqa: S608 - checked schema
    health["tables"] = {name: {"read": n, "written": w, "ms": ms} for name, n, w, ms in recent}
    return {
        "title": title,
        "origin": origin,
        "stores": stores,
        "rows": list(groups.values()),
        "orders": overview,
        "counts": counts,
        "health": health,
    }


def render(report: dict) -> str:
    payload = json.dumps(report, separators=(",", ":"), ensure_ascii=True).replace("<", r"\u003c")
    template = (ASSETS / "template.html").read_text("utf-8")
    return (
        template.replace("/* STYLES */", (ASSETS / "styles.css").read_text("utf-8"))
        .replace("/* APPLICATION */", (ASSETS / "app.js").read_text("utf-8"))
        .replace("/* AGGREGATES */", payload)
    )


def write_report(data: dict, destination: Path) -> None:
    """Keep a previous report usable if HTML generation fails."""
    from tempfile import NamedTemporaryFile

    html = render(data)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf8", dir=destination.parent, suffix=".tmp", delete=False
    ) as stream:
        stream.write(html)
    Path(stream.name).replace(destination)


def sample() -> Path:
    write_report(json.loads(SAMPLE.read_text("utf-8")), REPORT)
    return REPORT


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--sample", action="store_true", help="Use the aggregate fixture without dbt")
    mode.add_argument("--save-sample", action="store_true", help="Refresh the synthetic fixture")
    args = parser.parse_args()
    if args.sample:
        print(sample())
        return
    else:
        import duckdb

        from scripts.warehouse import DATABASE, PROJECT

        with duckdb.connect(str(DATABASE), read_only=True) as db:
            data = collect(db, PROJECT / "target" / "local")
        if args.save_sample:
            if (
                data["orders"].get("completed") != 18806
                or len(data["rows"]) != 432
                or sum(row["sales"] for row in data["rows"]) != 82_928_304
                or sum(row["profit"] for row in data["rows"]) != 23_317_385
            ):
                raise ValueError("Only refresh the public fixture from the reference seed")
            data["origin"] = "sample"
            SAMPLE.write_text(json.dumps(data, separators=(",", ":")) + "\n", encoding="utf-8")
    write_report(data, REPORT)
    print(REPORT)


if __name__ == "__main__":
    main()
