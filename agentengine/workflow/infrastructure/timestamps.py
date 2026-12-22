"""UTC timestamps stored by the SQLite journal: millisecond ISO 8601 with a `Z` suffix."""
from __future__ import annotations

from datetime import datetime, timezone


def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
        if parsed.isoformat(timespec="milliseconds").replace("+00:00", "Z") != value:
            raise ValueError()
        return parsed
    except (ValueError, TypeError):
        raise ValueError("workflow_time_invalid") from None
