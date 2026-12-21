"""Local retailer adapters and publication checks with no server or cloud credentials."""

import json
import shutil
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest

from databricks_notebooks.shared.staging import check_batch
from retail import __main__ as cli
from retail import runner
from retail.config import EXAMPLE, ContractError, load
from retail.inputs import read, stage_csv, typed
from scripts import report, warehouse


@pytest.fixture
def profile(scratch):
    return shutil.copytree(EXAMPLE.parent, scratch / "merchant") / "retail.toml"


def change(path: Path, old: str, new: str) -> None:
    src = path.read_text("utf8")
    assert old in src
    path.write_text(src.replace(old, new, 1), encoding="utf8")


@pytest.mark.parametrize(
    "new",
    [
        'id="../out"',
        'id="con"',
        "id=8",
        'schema_prefix="123"',
        'bronze_schema="market_silver"',
        'unknown="foo"',
        'title=""',
        'input=""',
        'bronze_schema="main"',
        'schema_prefix="bad.name"',
        'id="UPPER"',
        "[[",
        'files={"orders"="../orders.csv"}',
    ],
)
def test_invalid_profiles(profile, new):
    key = new.split("=")[0]
    lines = profile.read_text("utf8").splitlines()
    profile.write_text(
        new + "\n" + "\n".join(s for s in lines if not s.startswith(key + " =")), "utf8"
    )
    with pytest.raises(ContractError):
        load(profile)


@pytest.mark.parametrize(
    "old,new",
    [
        ('"receipts.csv"', '"unknown.csv"'),
        ('"receipts.csv"', '"../receipts.csv"'),
        ('"receipt"', '"status"'),
        ('settled = "completed"', 'settled = "unknown"'),
        ('order_id = "receipt"', 'wrong = "receipt"'),
        ('"receipts.csv"', '"products.csv"'),
    ],
)
def test_invalid_mapping(profile, old, new):
    change(profile, old, new)
    with pytest.raises(ContractError):
        load(profile)


@pytest.mark.parametrize(
    "table,old,new",
    [
        ("products", "CM-B", "CM-H"),
        ("products", "BAKERY", "UNMAPPED"),
        ("products", "4.00", "0.00"),
        ("products", "4.00", "004.002"),
        ("products", "sku,", "name,"),
        ("orders", "counter", "collect"),
        ("orders", "settled", "missing"),
        ("orders", "1,1,1,", "1,1,87,"),
        ("order_items", "7.00", "7.01"),
        ("order_items", "1,1,1,1,", "1,1,2,1,"),
        ("order_items", "1,1,1,1,", "1,1,3,1,"),
        ("order_items", "1,1,1,1,", "1,1,1,2,"),
        ("order_items", "1,1,1,1,", "2,1,1,1,"),
        ("order_items", "2025-01-03T18:00:00Z", "2020-01-01T00:00:00Z"),
        ("stores", "America/Los_Angeles", "Unknown/City"),
        ("stores", "Portland", ""),
        ("customers", "customer1@", "customer2@"),
        ("customers", "Jamie", "Jamie,excess"),
        ("customers", "2024-01-01T00:00:00Z", "2025-02-02T00:00:00Z"),
    ],
)
def test_invalid_csvs(profile, table, old, new):
    cfg = load(profile)
    change(cfg.files[table], old, new)
    with pytest.raises(ContractError) as err:
        read(cfg)
    assert "example.invalid" not in str(err.value)


@pytest.mark.parametrize(
    "value,kind",
    [
        ("yes", "BOOLEAN"),
        ("false ", "BOOLEAN"),
        ("999999999.00", "DECIMAL(10,2)"),
        ("-1", "BIGINT"),
        ("0", "INT"),
        ("32768", "SMALLINT"),
        ("1960-01-01T00:00:00Z", "TIMESTAMP"),
        ("2025-01-02", "TIMESTAMP"),
    ],
)
def test_invalid_cells(value, kind):
    with pytest.raises(ValueError):
        typed(value, kind)


def test_validation_and_spark_handoff(profile, scratch, monkeypatch, capsys):
    cfg = load(profile)
    tables = read(cfg)
    assert tables["stores"]["postal_code"].to_pylist() == ["97204", "04101"]
    assert tables["orders"]["status"][0].as_py() == "completed"
    assert tables["order_items"]["unit_price"][0].as_py() == Decimal("4.00")
    cli.main(["validate", "--config", str(profile)])
    assert json.loads(capsys.readouterr().out)["rows"]["order_items"] == 13
    monkeypatch.setattr(cli, "ROOT", scratch)
    args = ["stage", "--config", str(profile), "--end", "2026-01-01T00:00:00Z", "--batch"]
    cli.main([*args, "initial"])
    assert check_batch(scratch / "data/landing/initial") == json.loads(capsys.readouterr().out)
    with pytest.raises(SystemExit, match="simple batch"):
        cli.main([*args, "../not_allowed"])
    with pytest.raises(SystemExit, match="FileExistsError"):
        cli.main([*args, "initial"])
    for cutoff in [datetime(2025, 1, 1, tzinfo=UTC), datetime(2050, 1, 1, tzinfo=UTC)]:
        with pytest.raises(ContractError):
            stage_csv(tables, scratch / "reject", cutoff)


def test_checked_csv_and_immutable_pointer(profile, scratch):
    cfg = load(profile)
    directory = scratch / "release"
    with runner.exclusive(directory):
        with pytest.raises(ContractError, match="locked"), runner.exclusive(directory):
            pass
    assert not (directory / "writer.lock").exists()
    (directory / "current.json").write_text('{"release":"../unsafe"}')
    with pytest.raises(ContractError, match="Invalid release"):
        runner.current(directory, cfg)
    change(cfg.files["products"], "CM-B", '"unfinished')
    with pytest.raises(ContractError):
        read(cfg)


def test_cli_offline_options(monkeypatch, scratch, capsys):
    monkeypatch.setattr(report, "REPORT", scratch / "test.html")
    cli.main(["sample"])
    assert Path(json.loads(capsys.readouterr().out)["report"]).is_file()
    cli.main(["doctor"])
    assert "dbt-core" in json.loads(capsys.readouterr().out)["packages"]
    monkeypatch.setattr(runner, "run", Mock(side_effect=ModuleNotFoundError()))
    with pytest.raises(SystemExit, match="uv sync"):
        cli.main(["demo"])


def test_transaction_rejects_missing_and_conflicting_versions(profile):
    duckdb = pytest.importorskip("duckdb")
    cfg = load(profile)
    tables = read(cfg)
    with duckdb.connect() as db:
        counts = runner.merge_image(db, cfg, tables, "one")
        assert counts["order_items"] == 13
        assert not any(runner.merge_image(db, cfg, tables, "two").values())
        with pytest.raises(ContractError, match="Missing"):
            runner.merge_image(db, cfg, tables | {"orders": tables["orders"].slice(1)}, "bad")
        change(cfg.files["products"], "4.00", "4.50")
        with pytest.raises(ContractError, match="conflicting"):
            runner.merge_image(db, cfg, read(cfg), "bad2")
        assert db.execute("from market_raw._bronze_runs select count(*)").fetchone() == (14,)
        assert db.execute("select min(unit_price) from market_raw.products").fetchone() == (
            Decimal("3.50"),
        )


def test_retail_release_and_recovery(profile, scratch, monkeypatch):
    duckdb = pytest.importorskip("duckdb")
    monkeypatch.setattr(runner, "OUTPUT", scratch / "output")
    cfg = load(profile)
    root = runner.OUTPUT / cfg.id
    first = runner.run(cfg)
    assert first["completed_orders"] == 6 and first["net_sales_cents"] == 8350
    published = runner.current(root, cfg)
    assert published is not None and (published / "retail-sales.html").is_file()
    assert "example.invalid" not in (published / "retail-sales.html").read_text("utf8")
    with pytest.raises(ContractError):
        runner.current(root, replace(cfg, schema_prefix="other"))
    # A failed quality gate must not replace the last tested release.
    with monkeypatch.context() as patch:
        patch.setattr(warehouse, "run_dbt", Mock(side_effect=RuntimeError("stopped")))
        with pytest.raises(RuntimeError, match="stopped"):
            runner.run(cfg)
    assert runner.current(root, cfg) == published and not (root / "writer.lock").exists()
    change(cfg.files["products"], "4.00,2.00", "4.50,2.00")
    change(cfg.files["products"], "2024-01-01T00:00:00Z\n", "2025-06-01T00:00:00Z\n")
    second = cli.execute(cli.arguments(["run", "--config", str(profile)]))
    assert sum(second["rows_written"].values()) == 1
    assert second["net_sales_cents"] == first["net_sales_cents"]
    new_dir = runner.current(root, cfg)
    assert new_dir != published
    with duckdb.connect(str(new_dir / "retail.duckdb")) as db:
        assert db.execute("select count(*) from market_gold.dim_product").fetchone() == (4,)
        assert db.execute("""
            select distinct unit_price,list_price from market_gold.obt_sales
            where product_id=1 order by list_price
        """).fetchall() == [(4, 4), (4, Decimal("4.50"))]
        db.execute("update market_gold.fct_sales set gross_profit=0")
        with pytest.raises(ValueError, match="inconsistent"):
            report.collect(
                db, new_dir / "dbt", bronze_schema="market_raw", gold_schema="market_gold"
            )
