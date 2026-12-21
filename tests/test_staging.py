"""A rehashed but invalid release must still fail before a Delta write."""

import json
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databricks_notebooks.__main__ import LOOKUP_ROOT
from databricks_notebooks.config.sources import SOURCES, require_contract, sources_for
from databricks_notebooks.shared import staging
from databricks_notebooks.shared.lookups import read_release
from databricks_notebooks.shared.windows import FLOOR


def test_registry_types_and_names():
    source = SOURCES[-1]
    require_contract(source, source.columns | {"line_number": "INT"}, jdbc=True)
    with pytest.raises(ValueError, match="incompatible"):
        require_contract(source, source.columns | {"line_total": "DOUBLE"})
    with pytest.raises(ValueError, match="lowercase"):
        sources_for("QuotedName")
    with pytest.raises(ValueError, match="Invalid SQL"):
        sources_for("invalid.name")


@pytest.mark.parametrize(
    "change,reason",
    [
        ("counts", "count"),
        ("missing", "Incomplete"),
        ("schema", "Schema drift"),
        ("time", "bounds"),
        ("time_no_stats", "bounds"),
        ("null_no_stats", "Null"),
        ("valid_no_stats", None),
        ("null", "Null"),
        ("release", "release"),
        ("bool", "count"),
        ("types", "field types"),
        ("bad_names", "counts"),
    ],
)
def test_untrusted_manifest(scratch, monkeypatch, change, reason):
    def emit(conn, directory, start, **kwargs):
        for spec in SOURCES:
            pq.write_table(
                staging.arrow_schema(spec).empty_table(), directory / f"{spec.name}.parquet"
            )
        return {
            "start": FLOOR.isoformat(),
            "end": "2025-01-01T00:00:00Z",
            "counts": {spec.name: 0 for spec in SOURCES},
        }

    monkeypatch.setattr(staging, "extract", emit)
    root = scratch / "stage"
    info = staging.stage(None, root, read_release(LOOKUP_ROOT))
    assert staging.check_batch(root) == info
    if change in {"null", "schema", "time"} or change.endswith("_no_stats"):
        spec = SOURCES[0]
        schema = staging.arrow_schema(spec)
        now = datetime(2026, 1, 1, tzinfo=UTC)
        row = dict(
            zip(
                schema.names,
                [1, "shop", "supercenter", "city", "WA", "00003", "UTC", True, FLOOR, now],
                strict=True,
            )
        )
        if change == "valid_no_stats":
            row.update(updated_at=FLOOR)
        if change.startswith("null"):
            row.update(updated_at=FLOOR, city=None)
        df = pa.Table.from_pylist([row], schema)
        if change == "schema":
            df = df.drop_columns(["city"])
        pq.write_table(
            df, root / "stores.parquet", write_statistics=not change.endswith("_no_stats")
        )
        info["counts"]["stores"] = 1
        info["files"]["stores.parquet"] = staging.checksum(root / "stores.parquet")
    elif change == "counts":
        info["counts"]["products"] = 5
    elif change == "bool":
        info["counts"]["products"] = False
    elif change == "missing":
        del info["end"]
    elif change == "types":
        info["end"] = 42
    elif change == "bad_names":
        info["counts"].pop("products")
    else:
        info["release"] = "invalid"
    (root / "manifest.json").write_text(json.dumps(info), "utf8")
    if reason is None:
        assert staging.check_batch(root) == info
        return
    with pytest.raises(ValueError, match=reason):
        staging.check_batch(root)
