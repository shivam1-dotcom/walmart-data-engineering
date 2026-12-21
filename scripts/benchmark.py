"""Compare incremental selection plans on identical deterministic rows, without cloud access."""

import argparse
import json
from pathlib import Path
from statistics import median
from time import perf_counter
from types import SimpleNamespace

from jinja2 import Environment, StrictUndefined

ROOT = Path(__file__).resolve().parents[1]
# Baseline is the incremental expansion at bf090d7 for a table with an id key.
BASELINE = """
with ranked as (
    select b.*, row_number() over (
        partition by id order by updated_at desc, _ingested_at desc, _run_id desc
    ) as version_rank
    from bench_bronze b
), changed as (
    select b.* from ranked b left join bench_silver existing on b.id=existing.id
    where b.version_rank=1 and (existing.id is null or b.updated_at>existing.updated_at)
)
"""


def candidate() -> str:
    """Expand the real dbt macro with local benchmark relations."""
    source = (ROOT / "dbt_walmart/macros/changed_rows.sql").read_text("utf8")
    template = Environment(undefined=StrictUndefined, autoescape=False).from_string(source)  # noqa: S701
    context = template.make_module(
        {
            "flags": SimpleNamespace(FULL_REFRESH=False),
            "is_incremental": lambda: True,
            "this": "bench_silver",
            "source": lambda *_: "bench_bronze",
        }
    )
    return context.changed_rows("bench", "id")


def evaluate(engine: str, size: int, repeats: int) -> dict:
    if size < 1000 or repeats < 3:
        raise ValueError("Use at least 1,000 keys and three repetitions")
    if engine == "spark":
        from databricks_notebooks.shared.local_spark import local_session

        session = local_session()
        session.range(1, size + 1).createOrReplaceTempView("bench_keys")

        def execute(sql):
            return [tuple(row) for row in session.sql(sql).collect()]

        setup = "cache table"
        close = session.stop
    else:
        import duckdb

        session = duckdb.connect(config={"threads": 2})
        session.execute("create table bench_keys as select range as id from range(1,?)", [size + 1])

        def execute(sql):
            return session.execute(sql).fetchall()

        setup = "create temp table"
        close = session.close

    try:
        # Synthetic ordinal timestamps: 1% updated, some missing keys and old duplicates.
        execute(f"""{setup} bench_bronze as
            select id,case when id%100=0 then 2 else 1 end updated_at,
                   id _ingested_at, 'new' _run_id from bench_keys
            union all select id,0,id,'old' from bench_keys where id%20=0""")  # noqa: S608
        execute(f"""{setup} bench_silver as
            select id,1 updated_at from bench_keys where id%997<>0""")  # noqa: S608
        queries = {"baseline": BASELINE, "candidate": candidate()}
        expected = [
            (i, 2 if i % 100 == 0 else 1, i, "new", 1)
            for i in range(1, size + 1)
            if i % 100 == 0 or i % 997 == 0
        ]
        for name, plan in queries.items():
            result = execute(plan + " select * from changed order by id")  # noqa: S608 - fixed SQL
            if result != expected:
                raise ValueError(f"Incorrect output in {name}")
        times = {name: [] for name in queries}
        for i in range(repeats + 1):
            for name in list(queries) if i % 2 else list(reversed(queries)):
                start = perf_counter()
                observed = execute(queries[name] + " select count(*),sum(id) from changed")  # noqa: S608
                elapsed = round((perf_counter() - start) * 1000, 2)
                if observed != [(len(expected), sum(row[0] for row in expected))]:
                    raise ValueError("Benchmark result changed")
                if i:
                    times[name].append(elapsed)
        return {
            "engine": engine,
            "keys": size,
            "input_rows": size + size // 20,
            "selected": len(expected),
            "samples_ms": times,
            "median_ms": {k: median(v) for k, v in times.items()},
        }
    finally:
        close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb")
    parser.add_argument("--keys", type=int, default=200000)
    parser.add_argument("--repeats", type=int, default=9)
    args = parser.parse_args()
    print(json.dumps(evaluate(args.engine, args.keys, args.repeats), indent=2))


if __name__ == "__main__":
    main()
