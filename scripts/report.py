"""Build a portable, network-free report from tested Gold aggregates or the included sample."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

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


def collect(conn, artifacts: Path) -> dict:
    counts = dbt_counts(artifacts)
    stores = {}
    groups = {}
    for row in conn.execute((ASSETS / "aggregate.sql").read_text("utf-8")).fetchall():
        year, month, store, city, state, region, channel, category, orders, sales, profit, units = (
            row
        )
        stores[str(store)] = {"city": city, "state": state, "region": region}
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
            groups[key]["categories"][category] = [sales, units]
    if not groups:
        raise ValueError("No completed sales available")
    for group in groups.values():
        for i, name in enumerate(("sales", "units")):
            if sum(x[i] for x in group["categories"].values()) != group[name]:
                raise ValueError("Invalid category allocation")

    overview = dict(
        conn.execute("""
        select order_status, count(distinct order_id)
        from walmart_dev_gold.obt_sales group by order_status order by order_status
    """).fetchall()
    )
    if sum(row["orders"] for row in groups.values()) != overview["completed"]:
        raise ValueError("The same checkout appears in multiple buckets")
    counts["lines"], revenue = conn.execute("""
        select count(*), cast(sum(net_sales)*100 as bigint) from walmart_dev_gold.fct_sales
    """).fetchone()
    if sum(row["sales"] for row in groups.values()) != revenue:
        raise ValueError("BI aggregates disagree with the sales fact")
    counts["bronze"] = dict(
        conn.execute("""
        select 'stores', count(*) from walmart_bronze.stores
        union all select 'customers', count(*) from walmart_bronze.customers
        union all select 'products', count(*) from walmart_bronze.products
        union all select 'orders', count(*) from walmart_bronze.orders
        union all select 'order_items', count(*) from walmart_bronze.order_items
        union all select 'category_map', count(*) from walmart_bronze.category_map
        union all select 'state_regions', count(*) from walmart_bronze.state_regions
    """).fetchall()
    )
    return {"stores": stores, "rows": list(groups.values()), "orders": overview, "counts": counts}


def render(report: dict) -> str:
    payload = json.dumps(report, separators=(",", ":"), ensure_ascii=True).replace("<", r"\u003c")
    template = (ASSETS / "template.html").read_text("utf-8")
    return (
        template.replace("/* STYLES */", (ASSETS / "styles.css").read_text("utf-8"))
        .replace("/* APPLICATION */", (ASSETS / "app.js").read_text("utf-8"))
        .replace("/* AGGREGATES */", payload)
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--sample", action="store_true", help="Use the aggregate fixture without dbt")
    mode.add_argument("--save-sample", action="store_true", help="Refresh the synthetic fixture")
    args = parser.parse_args()
    if args.sample:
        data = json.loads(SAMPLE.read_text("utf-8"))
    else:
        import duckdb

        from scripts.warehouse import DATABASE, PROJECT

        with duckdb.connect(str(DATABASE), read_only=True) as db:
            data = collect(db, PROJECT / "target" / "local")
        if args.save_sample:
            SAMPLE.write_text(json.dumps(data, separators=(",", ":")) + "\n", encoding="utf-8")
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(render(data), encoding="utf-8")
    print(REPORT)


if __name__ == "__main__":
    main()
