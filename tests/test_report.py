"""Report data must reconcile, contain aggregates only and never reuse failed dbt outcomes."""

import json
from unittest.mock import Mock

import pytest

from scripts import report, warehouse


def test_demo_report_has_one_row_per_slice_and_no_shopper_details():
    data = json.loads(report.SAMPLE.read_text("utf-8"))
    rows = data["rows"]
    assert len({(r["year"], r["month"], r["store"], r["channel"]) for r in rows}) == len(rows)
    assert sum(r["orders"] for r in rows) == data["orders"]["completed"] == 18_806
    assert sum(r["sales"] for r in rows) == 82_928_304
    assert sum(r["profit"] for r in rows) == 23_317_385
    assert sum(r["units"] for r in rows) == 110_339
    assert sum(data["counts"]["bronze"].values()) == 103_222
    assert all(sum(c[0] for c in r["categories"].values()) == r["sales"] for r in rows)
    assert all(sum(c[1] for c in r["categories"].values()) == r["units"] for r in rows)
    html = report.render(data)
    for marker in ["/* AGGREGATES */", "/* APPLICATION */", "/* STYLES */", "@example.invalid"]:
        assert marker not in html
    assert "customer_id" not in html


def test_report_escapes_embedded_data():
    html = report.render({"unsafe": "</script><script>123</script>"})
    assert "</script><script>123" not in html
    assert r"\u003c/script>" in html


def test_interrupted_run_cannot_reuse_a_passing_report(scratch, monkeypatch):
    for i, step in enumerate(warehouse.STEPS):
        (scratch / f"results-{step}.json").write_text(
            json.dumps(
                {"metadata": {"generated_at": f"2025-01-0{i + 1}"}, "results": [{"status": "pass"}]}
            ),
            encoding="utf-8",
        )
    assert report.dbt_counts(scratch)["test"] == 1
    monkeypatch.setattr(warehouse, "profile_dir", lambda: scratch)
    monkeypatch.setattr(warehouse.subprocess, "run", Mock(side_effect=RuntimeError("interrupted")))
    with pytest.raises(RuntimeError, match="interrupted"):
        warehouse.run_dbt("local", "run", artifacts=scratch)
    with pytest.raises(ValueError, match="Pending or failed"):
        report.dbt_counts(scratch)


@pytest.mark.parametrize(
    ("run_at", "valid"),
    [
        ("2025-01-01T00:00:00.100Z", True),
        ("2025-01-01T01:00:00+01:00", True),
        ("2025-01-01T01:00:00+02:00", False),
    ],
)
def test_artifact_order_uses_actual_time(tmp_path, run_at, valid):
    times = ["2025-01-01T00:00:00Z", run_at, "2025-01-02T00:00:00Z"]
    for step, instant in zip(warehouse.STEPS, times, strict=True):
        result = {"metadata": {"generated_at": instant}, "results": [{"status": "pass"}]}
        (tmp_path / f"results-{step}.json").write_text(json.dumps(result), encoding="utf-8")
    if valid:
        assert report.dbt_counts(tmp_path)["test"] == 1
    else:
        with pytest.raises(ValueError, match="in that order"):
            report.dbt_counts(tmp_path)
