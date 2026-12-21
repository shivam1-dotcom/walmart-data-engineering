"""Keep the checked-in contract, operational guides and dependency inventory aligned."""

import json
import re
import tomllib
from pathlib import Path
from urllib.parse import unquote, urlsplit

from dotenv import dotenv_values

from retail.config import TABLES, load

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"


def test_inventory_covers_locked_packages_and_hashes():
    lock = tomllib.loads((ROOT / "uv.lock").read_text("utf8"))
    entries = {p["name"]: p for p in lock["package"] if "registry" in p["source"]}
    inventory = (DOCS / "dependencies.md").read_text("utf8")
    rows = re.findall(
        r"^\| \[([\w.-]+)\]\(https://pypi.org/project/[^)]+\) \| ([^ ]+) \| .+ \|$",
        inventory,
        re.MULTILINE,
    )
    assert len(rows) == len(entries)
    assert dict(rows) == {name: item["version"] for name, item in entries.items()}
    for item in entries.values():
        blobs = [*item.get("wheels", []), *([item["sdist"]] if "sdist" in item else [])]
        assert blobs
        for artifact in blobs:
            assert artifact["url"].startswith("https://files.pythonhosted.org/")
            assert re.fullmatch("sha256:[0-9a-f]{64}", artifact["hash"])


def test_profile_example_and_environment_keys(scratch):
    import shutil

    reference = (DOCS / "configuration.md").read_text("utf8")
    example = reference.split("```toml\n", 1)[1].split("```", 1)[0]
    shutil.copytree(ROOT / "examples" / "corner-market" / "csv", scratch / "csv")
    profile = scratch / "retail.toml"
    profile.write_text(example, "utf8")
    config = load(profile)
    assert set(config.files) == set(TABLES)
    assert config.columns["orders"]["order_id"] == "receipt"
    for file in (ROOT / ".env.example", ROOT / "airflow" / "include" / "runtime.env.example"):
        for key in dotenv_values(file, interpolate=False):
            assert f"`{key}`" in reference
    dictionary = (DOCS / "data-dictionary.md").read_text("utf8")
    for name, columns in TABLES.items():
        assert f"`{name}`" in dictionary
        assert all(f"`{column}`" in dictionary for column in columns)


def test_local_markdown_links_and_headings():
    docs = [*ROOT.glob("*.md"), *DOCS.rglob("*.md"), *list((ROOT / ".github").rglob("*.md"))]
    headings = {}
    for doc in docs:
        body = re.sub(r"^```.*?^```[ \t]*$", "", doc.read_text("utf8"), flags=re.S | re.M)
        headings[doc] = {
            re.sub(r"[^\w -]", "", title.lower()).replace(" ", "-")
            for title in re.findall(r"^#+ +(.+)$", body, re.M)
        }
    for doc in docs:
        for target in re.findall(r"\]\(([^()\s]+)\)", doc.read_text("utf8")):
            url = urlsplit(target)
            if url.scheme or url.netloc:
                continue
            file = (doc.parent / unquote(url.path)).resolve() if url.path else doc
            assert file.is_relative_to(ROOT) and file.exists(), (doc.name, target)
            if url.fragment and file.suffix == ".md":
                assert unquote(url.fragment) in headings[file], (doc.name, target)


def test_editor_tasks_select_an_available_entrypoint():
    tasks = json.loads((ROOT / ".vscode" / "tasks.json").read_text("utf8"))["tasks"]
    default = [t for t in tasks if isinstance(t.get("group"), dict) and t["group"].get("isDefault")]
    assert len(default) == 1 and default[0]["args"] == ["-m", "retail", "demo"]
    assert len({t["label"] for t in tasks}) == len(tasks)
