"""Exercise the complete synthetic pipeline and the provider SQL adapter without cloud access."""

import os
from uuid import uuid4

import duckdb
import pytest

from databricks_notebooks.shared.target import Target
from deployment import cloud_run as cr
from deployment import common
from deployment import local_run as local
from deployment import prepare_source as prep


def test_failed_replay_cannot_advance_the_verified_pointer(scratch, monkeypatch):
    monkeypatch.setattr(local, "ROOT", scratch)
    common.save(scratch / "verified.json", {"batch": "old"})
    monkeypatch.setattr(
        local,
        "build",
        lambda: (
            {"source_tables": {}, "lookup_rows": {}, "manifest_sha256": "test"},
            scratch / "new",
        ),
    )

    class Session:
        stopped = False

        def stop(self):
            self.stopped = True

    spark = Session()
    monkeypatch.setattr(local, "local_session", lambda: spark)
    monkeypatch.setattr(local, "Target", lambda *args, **kwargs: None)

    def broken(*args):
        raise ValueError("interrupted replay")

    monkeypatch.setattr(local, "bronze", broken)
    with pytest.raises(ValueError, match="interrupted"):
        local.verify()
    assert spark.stopped
    assert common.load(scratch / "verified.json") == {"batch": "old"}


def test_dirty_or_stale_code_rejected(monkeypatch):
    monkeypatch.setattr(common, "git", lambda *args: "M databricks.yml")
    with pytest.raises(cr.Stop, match="commit"):
        common.revision(clean=True)
    monkeypatch.setattr(common, "git", lambda *args: "" if args[0] == "status" else "revision")
    assert common.revision(clean=True) == "revision"


@pytest.mark.skipif(
    os.environ.get("WALMART_TEST_WAREHOUSE") != "1",
    reason="Requires loopback PostgreSQL, Java 21 and the Spark dependency group",
)
def test_full_fixture_and_cloud_report_queries(monkeypatch, scratch):
    """Run real dbt and Spark, then feed real aggregate rows through the SQL API adapter."""
    monkeypatch.setattr(local, "ROOT", scratch)
    monkeypatch.setattr(prep, "ROOT", scratch)
    root = local.verify()
    state, batch, p = prep.inputs()
    assert common.load(root / "bronze-replay.json")["delta_versions_unchanged"]
    assert common.load(root / "local-spark-parity.json")["spark_tests"] == 125
    assert common.load(root / "local-warehouse.json")["first_load_rows"] == 103_222
    monkeypatch.setattr(prep, "revision", lambda **kwargs: state["commit"])
    assert prep.inputs(live=True)[1] == batch
    tmp_path = scratch / "remote"
    with duckdb.connect(str(root / "local.duckdb"), read_only=True) as conn:

        def sqlfn(_, __, statement):
            q = statement.replace(f"`workspace`.`{p}_bronze`.", "walmart_bronze.").replace(
                f"`workspace`.`{p}_gold`.", "walmart_dev_gold."
            )
            return [
                [None if c is None else str(c) for c in row] for row in conn.execute(q).fetchall()
            ]

        monkeypatch.setattr(cr, "execute", sqlfn)
        monkeypatch.setattr(cr, "delivery", tmp_path)
        verified = cr.report_checks(None, "x", "workspace", p, root / "dbt-local")
        assert (
            verified["sales_cents"] == 82928304
            and verified["profit_cents"] == 23317385
            and verified["groups"] == 432
        )
    proof = root / "local-warehouse.json"
    common.save(proof, {"manifest_sha256": "mismatch"})
    with pytest.raises(cr.Stop, match="Incomplete local validation"):
        prep.inputs(live=True)


@pytest.mark.skipif(
    os.environ.get("WALMART_TEST_WAREHOUSE") != "1",
    reason="Requires the local synthetic database and Spark",
)
def test_named_delta_tables_and_ledger_queries(monkeypatch, scratch):
    """Also exercise saveAsTable and the exact remote history queries on a local Spark catalog."""
    monkeypatch.setattr(prep, "ROOT", scratch)
    state, batch = prep.build()
    expected = {**state["source_tables"], **state["lookup_rows"]}
    prefix = "lab_" + uuid4().hex
    catalog, schema = "spark_catalog", prefix + "_bronze"
    path = (scratch / "managed").resolve().as_uri()
    spark = local.local_session()
    try:
        # The session catalog is in memory. All Delta data lives under the temporary fixture.
        spark.sql(f"CREATE SCHEMA `{catalog}`.`{schema}` LOCATION '{path}'")
        target = Target(spark, catalog=catalog, schema=schema)
        result = local.bronze(target, batch, expected)
        assert result["delta_versions_unchanged"]

        def statements(_client, _warehouse, statement):
            return [
                [None if cell is None else str(cell) for cell in row]
                for row in spark.sql(statement).collect()
            ]

        monkeypatch.setattr(cr, "execute", statements)
        history = cr.commit_evidence(None, "local", catalog, prefix)
        assert {name: int(n) for name, n, _, _ in history} == expected
        assert {name: target.read(name).count() for name in expected} == expected
    finally:
        spark.stop()
