"""Transactional payload retention: never delete submission identities or digests.

A terminal watermark is recorded only after all associated admissions/runs
are terminal AND no physical attempt remains running. This permits audit
metadata and deduplication after private payloads have expired.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import cast

from .persistence import WorkflowLedger

DEFAULT_TTL_MS = 30 * 24 * 60 * 60 * 1000


@dataclass(frozen=True, slots=True)
class PurgeCounts:
    submissions_purged: int
    outputs_purged: int


def _iso(ms: int) -> str:
    try:
        return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")
    except (OverflowError, ValueError, OSError):
        raise ValueError("workflow_retention_clock_invalid") from None


class WorkflowRetentionStore:
    def __init__(self, ledger: WorkflowLedger, retention_ms: int = DEFAULT_TTL_MS):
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
        db = self.ledger._db
        with self.ledger._transaction():
            rows = db.execute("""
                SELECT s.submission_scope,s.submission_key
                FROM wf_submissions s
                LEFT JOIN wf_payload_retention p
                   ON p.submission_scope=s.submission_scope
                  AND p.submission_key=s.submission_key
                WHERE p.submission_scope IS NULL
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_submission_admissions a
                    LEFT JOIN wf_admission_progress ap
                      ON ap.submission_scope=a.submission_scope
                     AND ap.submission_key=a.submission_key
                     AND ap.workflow_key=a.workflow_key
                    WHERE a.submission_scope=s.submission_scope
                      AND a.submission_key=s.submission_key
                      AND (ap.status IS NULL OR ap.status NOT IN (
                        'admitted','failed','skipped'
                      ))
                  )
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_runs r
                    WHERE r.submission_scope=s.submission_scope
                      AND r.submission_key=s.submission_key
                      AND r.status NOT IN (
                        'completed','failed','cancelled','timed_out','indeterminate'
                      )
                  )
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_imperative_attempts a ON a.run_id=r.id
                    WHERE r.submission_scope=s.submission_scope
                      AND r.submission_key=s.submission_key
                      AND a.status='running'
                  )
            """).fetchall()
            for row in rows:
                db.execute(
                    "INSERT OR IGNORE INTO wf_payload_retention VALUES(?,?,?)",
                    (row["submission_scope"], row["submission_key"], now),
                )
            submissions = db.execute("""
                UPDATE wf_submissions SET payload_json=NULL
                WHERE payload_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_payload_retention p
                    WHERE p.submission_scope=wf_submissions.submission_scope
                      AND p.submission_key=wf_submissions.submission_key
                      AND p.terminal_at<=?
                )
            """, (cutoff,)).rowcount
            steps = db.execute("""
                UPDATE wf_imperative_steps SET output_json=NULL
                WHERE status='completed' AND output_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_payload_retention p
                      ON p.submission_scope=r.submission_scope
                     AND p.submission_key=r.submission_key
                    WHERE r.id=wf_imperative_steps.run_id
                      AND p.terminal_at<=?
                )
            """, (cutoff,)).rowcount
            runs = db.execute("""
                UPDATE wf_imperative_runs SET result_json=NULL
                WHERE result_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_payload_retention p
                      ON p.submission_scope=r.submission_scope
                     AND p.submission_key=r.submission_key
                    WHERE r.id=wf_imperative_runs.run_id
                      AND p.terminal_at<=?
                )
            """, (cutoff,)).rowcount
            return PurgeCounts(submissions, steps + runs)
