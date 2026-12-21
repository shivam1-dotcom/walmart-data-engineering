"""Check the downloadable offline tutorial, links and the Seattle example against the sample."""

import csv
import hashlib
import json
import re
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MEDIA = ROOT / "docs" / "walkthrough"


def test_tutorial_assets_and_chapters():
    paths = set()
    for line in (MEDIA / "SHA256SUMS").read_text("utf8").splitlines():
        checksum, name = line.split("  ", 1)
        assert Path(name).name == name
        assert hashlib.sha256((MEDIA / name).read_bytes()).hexdigest() == checksum
        paths.add(name)
    page = (MEDIA / "index.html").read_text("utf8")
    links = re.findall(r'(?:src|href|poster)="([^"]+)"', page)
    local = {link for link in links if not link.startswith(("#", "https://"))}
    assert local <= paths
    assert "retail-walkthrough.mp4" in local and "retail-sales.html" in local
    chapters = [float(value) for value in re.findall(r'data-start="([\d.]+)"', page)]
    assert chapters == sorted(set(chapters))
    assert len(chapters) == 10 and chapters[0] == 0 and chapters[-1] < 190
    for suffix in ("srt", "vtt"):
        lines = (MEDIA / f"retail-walkthrough.{suffix}").read_text("utf8")
        assert lines.count(" --> ") == 34


def test_seattle_pickup_export_matches_dashboard():
    with (MEDIA / "retail-2025-11.csv").open(encoding="utf8", newline="") as stream:
        (row,) = csv.DictReader(stream)
    data = json.loads((ROOT / "dashboard" / "sample.json").read_text("utf8"))
    (selected,) = [
        r
        for r in data["rows"]
        if (r["year"], r["month"], r["store"], r["channel"]) == (2025, 11, 10, "pickup")
    ]
    assert (row["year"], row["month"], row["store_id"], row["channel"]) == (
        "2025",
        "11",
        "10",
        "pickup",
    )
    assert {k: row[k] for k in ("city", "region", "state")} == data["stores"]["10"]
    assert int(row["orders"]) == selected["orders"] == 46
    assert int(row["units"]) == selected["units"]
    assert Decimal(row["net_sales_usd"]) * 100 == selected["sales"] == 191628
    assert Decimal(row["gross_profit_usd"]) * 100 == selected["profit"] == 50697
    assert Decimal(row["cost_usd"]) * 100 == selected["sales"] - selected["profit"]
