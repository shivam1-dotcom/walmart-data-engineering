"""Read a consistent local PostgreSQL snapshot and publish a bounded Parquet batch."""

import hashlib
import json
import re
from pathlib import Path

from databricks_notebooks.config.sources import (
    LOOKUPS,
    SOURCES,
    Source,
    require_contract,
    sources_for,
)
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


def validate_postgres(conn, sources: tuple[Source, ...]) -> None:
    """Check physical types and nullability in the same snapshot as the extraction."""
    types = {
        "bigint": "BIGINT",
        "integer": "INT",
        "smallint": "SMALLINT",
        "text": "STRING",
        "character varying": "STRING",
        "boolean": "BOOLEAN",
        "timestamp with time zone": "TIMESTAMP",
    }
    for spec in sources:
        rows = conn.execute(
            """SELECT column_name, data_type, numeric_precision, numeric_scale, is_nullable
               FROM information_schema.columns WHERE table_schema=%s AND table_name=%s""",
            (spec.schema, spec.name),
        )
        actual = {}
        for name, kind, precision, scale, nullable in rows:
            dtype = (
                f"DECIMAL({precision},{scale})"
                if kind == "numeric"
                else types.get(kind, "unsupported")
            )
            # PostgreSQL reports a stored generated total as nullable.
            actual[name] = (
                dtype
                if nullable == "NO" or (spec.name == "order_items" and name == "line_total")
                else "nullable"
            )
        require_contract(spec, actual)


def extract(conn, directory: Path, start=FLOOR, *, source_schema: str = "retail") -> dict:
    """Call with a fresh connection so all source tables share one repeatable-read snapshot."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from psycopg.rows import dict_row

    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    end = conn.execute("SELECT transaction_timestamp()").fetchone()[0].astimezone(UTC)
    bounds = Window(start, end)
    counts = {}
    sources = sources_for(source_schema)
    validate_postgres(conn, sources)
    for spec in sources:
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
    return {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "counts": counts,
        "source_schema": source_schema,
    }


def filenames() -> list[str]:
    return [s.name + ".parquet" for s in SOURCES] + [s.filename for s in LOOKUPS]


def checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as content:
        for chunk in iter(lambda: content.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def stage(
    conn, directory: Path, lookups: dict[str, bytes], start=FLOOR, *, source_schema: str = "retail"
) -> dict:
    directory.mkdir(parents=True, exist_ok=False)
    for spec in LOOKUPS:
        validate_csv(spec, lookups[spec.filename])
        (directory / spec.filename).write_bytes(lookups[spec.filename])
    manifest = extract(conn, directory, start, source_schema=source_schema)
    return finish_batch(directory, manifest, lookups)


def finish_batch(directory: Path, manifest: dict, lookups: dict[str, bytes]) -> dict:
    """Publish a completion marker only after every payload has been written."""
    manifest["release"] = release_id(lookups)
    manifest["files"] = {name: checksum(directory / name) for name in filenames()}
    # This file is the completion marker and is always written or uploaded last.
    pending = directory / "manifest.tmp"
    pending.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    pending.replace(directory / "manifest.json")
    return manifest


def check_batch(directory: Path) -> dict:
    """Inspect every file and footer before opening the first Delta transaction."""
    import pyarrow.parquet as pq

    files = [*filenames(), "manifest.json"]
    if any(not (directory / name).is_file() or (directory / name).is_symlink() for name in files):
        raise ValueError("Incomplete or corrupted batch")
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    required = {"start", "end", "counts", "files", "release"}
    if not isinstance(manifest, dict) or not required.issubset(manifest):
        raise ValueError("Incomplete batch manifest")
    if not all(isinstance(manifest[key], str) for key in ("start", "end", "release")):
        raise ValueError("Unexpected manifest field types")
    Window(parse_utc(manifest["start"]), parse_utc(manifest["end"]))
    expected = {name: checksum(directory / name) for name in filenames()}
    if manifest["files"] != expected:
        raise ValueError("Incomplete or corrupted batch")
    counts = manifest["counts"]
    if not isinstance(counts, dict) or set(counts) != {s.name for s in SOURCES}:
        raise ValueError("Invalid manifest counts")
    for source in sources_for(manifest.get("source_schema", "retail")):
        with pq.ParquetFile(directory / f"{source.name}.parquet") as file:
            if not file.schema_arrow.equals(arrow_schema(source)):
                raise ValueError(f"Schema drift in {source.name}")
            n = counts[source.name]
            if type(n) is not int or n != file.metadata.num_rows:
                raise ValueError(f"Invalid staged row count for {source.name}")
            for i in range(file.num_row_groups):
                group = file.metadata.row_group(i)
                for j in range(group.num_columns):
                    column = group.column(j)
                    stats = column.statistics
                    if stats and stats.null_count:
                        raise ValueError(f"Null values in {source.name}")
                    if (
                        column.path_in_schema == source.watermark
                        and stats
                        and stats.has_min_max
                        and (
                            stats.min < parse_utc(manifest["start"])
                            or stats.max >= parse_utc(manifest["end"])
                        )
                    ):
                        raise ValueError(f"Rows outside manifest bounds in {source.name}")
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
