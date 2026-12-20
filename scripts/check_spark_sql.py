"""Run the Databricks-compiled SELECTs in local Spark and compare every Gold row."""

import json
from graphlib import TopologicalSorter
from pathlib import Path
from tempfile import TemporaryDirectory

from databricks_notebooks.config.sources import identifier
from databricks_notebooks.shared.events import event
from databricks_notebooks.shared.local_spark import local_session
from databricks_notebooks.shared.target import Target
from scripts.warehouse import DATABASE, LOCAL, PROJECT, run_dbt


def verify(spark, conn, workspace: Path, manifest: dict, *, bronze: Path | None = None) -> dict:
    """Replace UC relation names only. Retain the adapter's compiled SQL expressions."""
    lake = Target(spark, root=bronze or LOCAL / "bronze")
    nodes = manifest["nodes"]
    names = {}

    def register(node, frame):
        name = "retail_" + identifier(node["name"])
        frame.createOrReplaceTempView(name)
        names[node["relation_name"]] = name

    def compiled(node):
        sql = node["compiled_code"]
        for qualified, local in names.items():
            sql = sql.replace(qualified, local)
        return sql

    def reference(node):
        # Use the exact observed snapshot history, including any pre-existing versions.
        schema, table = identifier(node["schema"]), identifier(node["name"])
        path = workspace / f"{table}.parquet"
        conn.table(f"{schema}.{table}").to_parquet(str(path))
        return spark.read.parquet(path.as_uri())

    for node in manifest["sources"].values():
        register(node, lake.read(node["name"]))
    for node in nodes.values():
        if node["resource_type"] == "snapshot":
            register(node, reference(node))

    plan = {key: n["depends_on"]["nodes"] for key, n in nodes.items()}
    counts = {}
    for key in TopologicalSorter(plan).static_order():
        if not key.startswith("model."):
            continue
        node = nodes[key]
        if node["config"]["materialized"] == "ephemeral":
            continue
        frame = spark.sql(compiled(node)).localCheckpoint(eager=True)
        register(node, frame)
        counts[node["name"]] = frame.count()
        if "gold" in node["tags"]:
            expected = reference(node)
            if frame.columns != expected.columns:
                raise ValueError(f"Columns differ for {key}")
            if not frame.exceptAll(expected).isEmpty() or not expected.exceptAll(frame).isEmpty():
                raise ValueError(f"Spark and dbt-local disagree on {key}")
        event("spark_sql", table=node["name"], count=counts[node["name"]])

    checked = 0
    for key, node in nodes.items():
        if node["resource_type"] == "test":
            violations = spark.sql(compiled(node))
            if not violations.isEmpty():
                raise ValueError(f"Failed Spark SQL check: {key}")
            checked += 1
    if not counts or not checked:
        raise ValueError("Empty dbt manifest")
    return {"spark_rows": counts, "spark_tests": checked}


def main() -> None:
    import duckdb

    if not DATABASE.exists():
        raise ValueError("Run python -m scripts.warehouse local first")
    run_dbt("check", "compile")
    path = PROJECT / "target" / "check" / "manifest.json"
    manifest = json.loads(path.read_text("utf-8"))
    with (
        TemporaryDirectory(dir=LOCAL) as folder,
        duckdb.connect(str(DATABASE), read_only=True) as db,
    ):
        db.execute("set timezone='UTC'")
        spark = local_session()
        try:
            print(json.dumps(verify(spark, db, Path(folder), manifest), indent=2))
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
