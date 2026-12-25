"""Payload retention over the `WorkflowStore` port: never delete submission identities or digests.

A terminal watermark is recorded only after all associated admissions/runs
are terminal AND no physical attempt remains running. This permits audit
metadata and deduplication after private payloads have expired.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone

from ..application.ports import WorkflowStore
from ..domain.records import PurgeCounts

DEFAULT_TTL_MS = 30 * 24 * 60 * 60 * 1000


def _iso(ms: int) -> str:
    try:
        return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")
    except (OverflowError, ValueError, OSError):
        raise ValueError("workflow_retention_clock_invalid") from None


class WorkflowRetentionStore:
    def __init__(self, ledger: WorkflowStore, retention_ms: int = DEFAULT_TTL_MS):
        if (not isinstance(retention_ms, int) or isinstance(retention_ms, bool)
                or retention_ms < 0):
            raise ValueError("workflow_retention_invalid")
        self.ledger = ledger
        self.retention_ms = retention_ms

    def sweep(self, now_ms: int | None = None) -> PurgeCounts:
        if now_ms is None:
            import time
            now_ms = int(time.time() * 1000)
        if not isinstance(now_ms, int) or isinstance(now_ms, bool):
            raise ValueError("workflow_retention_clock_invalid")
        now, cutoff = _iso(now_ms), _iso(now_ms - self.retention_ms)
        return self.ledger.purge_payloads(now, cutoff)
