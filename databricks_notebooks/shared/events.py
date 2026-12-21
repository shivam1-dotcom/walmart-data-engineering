"""Small structured events for CLI jobs and notebooks, with no payload or credential logging."""

import json
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

_FIELDS = frozenset(
    {
        "run_id",
        "table",
        "rows_read",
        "rows_written",
        "duration_ms",
        "mode",
        "step",
        "status",
        "error_type",
        "attempt",
        "count",
        "source_kind",
        "version",
    }
)


def event(name: str, **fields: str | int | None) -> None:
    """Emit one JSON object on stderr. Callers pass controlled metadata, never exceptions."""
    unknown = fields.keys() - _FIELDS
    if unknown:
        raise ValueError("Unsupported log field")
    payload = {"time": datetime.now(UTC).isoformat(), "event": name, **fields}
    print(json.dumps(payload, separators=(",", ":")), file=sys.stderr, flush=True)


@contextmanager
def operation(name: str, **metadata: str | int) -> Iterator[dict[str, Any]]:
    """Time a logical step and preserve its original exception for the caller."""
    started = perf_counter()
    event(name, status="started", **metadata)
    metrics: dict[str, Any] = {}
    try:
        yield metrics
    except Exception as exc:
        event(
            name,
            status="failed",
            error_type=type(exc).__name__,
            duration_ms=round((perf_counter() - started) * 1000),
            **metadata,
        )
        raise
    else:
        event(
            name,
            status="succeeded",
            duration_ms=round((perf_counter() - started) * 1000),
            **metadata,
            **metrics,
        )
