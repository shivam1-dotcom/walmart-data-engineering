"""Read a consistent local PostgreSQL snapshot and publish a bounded Parquet batch."""

import hashlib
import json
import re
from pathlib import Path

from databricks_notebooks.config.sources import LOOKUPS, SOURCES, Source
from databricks_notebooks.shared.lookups import release_id, validate_csv
from databricks_notebooks.shared.windows import FLOOR, UTC, Window, parse_utc


def arrow_schema(source: Source):
    import pyarrow as pa

    types = {
        "BIGINT": pa.int64(),
        "STRING": pa.string(),
        "BOOLEAN": pa.bool_(),
        "INT": pa.int32(),
        "SMALLINT": pa.int16(),
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "DECIMAL(10,2)": pa.decimal128(10, 2),
        "DECIMAL(13,2)": pa.decimal128(13, 2),
    }
    return pa.schema([(key, types[dtype]) for key, dtype in source.columns.items()])


def extract(conn, directory: Path, start=FLOOR) -> dict:
    """Call with a fresh connection so all source tables share one repeatable-read snapshot."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from psycopg.rows import dict_row

    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    end = conn.execute("SELECT transaction_timestamp()").fetchone()[0].astimezone(UTC)
    bounds = Window(start, end)
    counts = {}
    for spec in SOURCES:
        schema = arrow_schema(spec)
        path = directory / f"{spec.name}.parquet"
        total = 0
        with conn.cursor(name=f"stage_{spec.name}", row_factory=dict_row) as cur:
            cur.execute(bounds.query(spec))
            with pq.ParquetWriter(path, schema, compression="snappy") as writer:
                while batch := cur.fetchmany(5000):
                    writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                    total += len(batch)
        counts[spec.name] = total
    return {"start": start.isoformat(), "end": end.isoformat(), "counts": counts}


def filenames() -> list[str]:
    return [s.name + ".parquet" for s in SOURCES] + [s.filename for s in LOOKUPS]


def checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as content:
        for chunk in iter(lambda: content.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def stage(conn, directory: Path, lookups: dict[str, bytes], start=FLOOR) -> dict:
    directory.mkdir(parents=True, exist_ok=False)
    for spec in LOOKUPS:
        validate_csv(spec, lookups[spec.filename])
        (directory / spec.filename).write_bytes(lookups[spec.filename])
    manifest = extract(conn, directory, start)
    manifest["release"] = release_id(lookups)
    manifest["files"] = {name: checksum(directory / name) for name in filenames()}
    # This file is the completion marker and is always written or uploaded last.
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def check_batch(directory: Path) -> dict:
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    Window(parse_utc(manifest["start"]), parse_utc(manifest["end"]))
    expected = {name: checksum(directory / name) for name in filenames()}
    if manifest["files"] != expected:
        raise ValueError("Incomplete or corrupted batch")
    lookups = {s.filename: (directory / s.filename).read_bytes() for s in LOOKUPS}
    if manifest["release"] != release_id(lookups):
        raise ValueError("Unexpected lookup release")
    for spec in LOOKUPS:
        validate_csv(spec, lookups[spec.filename])
    return manifest


def upload_volume(files, directory: Path, volume: str) -> str:
    if not re.fullmatch(r"/Volumes/(?:[A-Za-z_][A-Za-z_0-9]*/){2}[A-Za-z_][A-Za-z_0-9]*", volume):
        raise ValueError("Use /Volumes/catalog/schema/volume")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", directory.name):
        raise ValueError("Use a simple batch name")
    check_batch(directory)
    target = f"{volume}/{directory.name}"
    files.create_directory(target)
    for name in [*filenames(), "manifest.json"]:
        with (directory / name).open("rb") as content:
            files.upload(f"{target}/{name}", content, overwrite=False)
    return target
