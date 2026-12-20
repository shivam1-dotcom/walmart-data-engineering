"""UTC extraction windows. All upper bounds are exclusive."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from databricks_notebooks.config.sources import Source, identifier

FLOOR = datetime(1970, 1, 1, tzinfo=UTC)


def parse_utc(text: str) -> datetime:
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("A UTC offset is required, for example 2025-01-01T00:00:00Z")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    mode: str = "incremental"

    def __post_init__(self):
        if self.mode not in ("incremental", "backfill"):
            raise ValueError("Use incremental or backfill")
        if self.start.tzinfo is None or self.end.tzinfo is None or self.start >= self.end:
            raise ValueError("Use offset-aware bounds with start earlier than end")

    def query(self, source: Source) -> str:
        columns = ", ".join(source.columns)
        mark = identifier(source.watermark)
        lower, upper = (t.astimezone(UTC).isoformat() for t in (self.start, self.end))
        return (
            f"SELECT {columns} FROM {source.relation} "  # noqa: S608 - identifiers validated above
            f"WHERE {mark} >= TIMESTAMPTZ '{lower}' AND {mark} < TIMESTAMPTZ '{upper}'"
        )


def plan_window(
    previous: datetime | None,
    until: datetime,
    backfill: Window | None = None,
    overlap_minutes: int = 5,
    available_from: datetime = FLOOR,
) -> Window | None:
    if overlap_minutes < 0:
        raise ValueError("Overlap must be nonnegative")
    if backfill:
        if backfill.mode != "backfill" or backfill.start < available_from or backfill.end > until:
            raise ValueError("Backfill must be fully covered by the input snapshot")
        return backfill
    if previous and until <= previous:
        return None
    lower = max(FLOOR, previous - timedelta(minutes=overlap_minutes)) if previous else FLOOR
    if available_from > lower:
        raise ValueError(
            "Staged extract leaves a gap. Supply earlier source data including overlap."
        )
    return Window(lower, until)
