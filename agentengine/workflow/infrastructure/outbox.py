"""Observation outbox of imperative workflows: delivery over the `WorkflowStore` port,
and its SQLite implementation (metadata-only triggers).

The store appends events in the same transaction as admission/run/step/attempt
updates. Callback failure never changes workflow status; delivery is at least
once, so consumers must deduplicate on seq.
"""
from __future__ import annotations

import sqlite3
from typing import Callable, cast

from ..application.ports import WorkflowStore
from ..domain.records import ObservationType, WorkflowObservation
from .persistence import parse_identity, submission_scope

WorkflowObserver = Callable[[WorkflowObservation], None]

# Static SQL identifiers and metadata-only projections: no input/output columns.
_SOURCES = (
    ("admission", "wf_admission_progress", "admission",
     "NEW.workflow_run_id,NEW.submission_scope,NEW.submission_key,NEW.workflow_key,NULL,NULL",
     "NEW.failure_reason", "OLD.status IS NOT NEW.status OR OLD.attempts IS NOT NEW.attempts"),
    ("run", "wf_runs", "run",
     "NEW.id,NEW.submission_scope,NEW.submission_key,NEW.workflow_key,NULL,NULL",
     "NULL", "OLD.status IS NOT NEW.status"),
    ("step", "wf_imperative_steps", "step",
     "NEW.run_id,NULL,NULL,NULL,NEW.step_key,NULL",
     "NEW.failure_reason", "OLD.status IS NOT NEW.status"),
    ("attempt", "wf_imperative_attempts", "attempt",
     "NEW.run_id,NULL,NULL,NULL,NEW.step_key,NEW.id",
     "NEW.failure_reason", "OLD.status IS NOT NEW.status"),
)
_NOW = "strftime('%Y-%m-%dT%H:%M:%fZ','now')"
_CREATE = """
CREATE TABLE IF NOT EXISTS wf_observations(
    seq INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, type TEXT NOT NULL,
    run_id TEXT, submission_scope TEXT, submission_key TEXT, workflow_key TEXT,
    item_key TEXT, attempt_id TEXT, status TEXT NOT NULL, failure_reason TEXT
)
"""


def configure_observation_outbox(ledger: WorkflowStore, *, enabled: bool) -> None:
    """Start or stop recording observations, with no unobserved backlog."""
    ledger.observe(enabled)


def install_observation_triggers(db: sqlite3.Connection, *, enabled: bool) -> None:
    """SQLite `WorkflowStore.observe`: call inside the ledger transaction."""
    for name, *_unused in _SOURCES:
        db.execute(f"DROP TRIGGER IF EXISTS wf_observe_{name}_insert")
        db.execute(f"DROP TRIGGER IF EXISTS wf_observe_{name}_update")
    if not enabled:
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='wf_observations' AND type='table'"
        ).fetchone() is not None:
            db.execute("DELETE FROM wf_observations")
        return
    db.execute(_CREATE)
    for name, source, kind, columns, reason, condition in _SOURCES:
        insertion = (
            "INSERT INTO wf_observations("
            "at,type,run_id,submission_scope,submission_key,workflow_key,item_key,"
            "attempt_id,status,failure_reason) "
            f"VALUES({_NOW},'{kind}',{columns},NEW.status,{reason});"
        )
        db.execute(
            f"CREATE TRIGGER wf_observe_{name}_insert AFTER INSERT ON {source} "
            f"BEGIN {insertion} END"
        )
        db.execute(
            f"CREATE TRIGGER wf_observe_{name}_update AFTER UPDATE ON {source} "
            f"WHEN {condition} BEGIN {insertion} END"
        )


def _decode_observation(row: sqlite3.Row) -> WorkflowObservation | None:
    scope = cast(str | None, row["submission_scope"] or row["run_scope"])
    workflow_key = cast(str | None, row["workflow_key"] or row["run_workflow_key"])
    submission_key = cast(str | None, row["submission_key"] or row["run_submission_key"])
    if scope is None or workflow_key is None or submission_key is None:
        return None
    try:
        workflow_id = parse_identity(workflow_key)
        submission_id = parse_identity(submission_key)
        if scope != submission_scope(workflow_id):
            return None
    except (ValueError, RuntimeError):
        return None
    category = cast(str, row["type"])
    if category not in ("admission", "run", "step", "attempt"):
        return None
    if category in ("step", "attempt") and row["step_kind"] is None:
        return None
    reason = row["failure_reason"] or (
        row["run_failure_reason"] if category == "run" else None
    )
    return WorkflowObservation(
        seq=cast(int, row["seq"]),
        at=cast(str, row["at"]),
        type=cast(ObservationType, category),
        workflow_id=workflow_id,
        submission_id=submission_id,
        workflow_run_id=cast(str | None, row["run_id"]),
        version=cast(str | None, row["version"]),
        step_key=cast(str | None, row["item_key"]),
        kind=cast(str | None, row["step_kind"]),
        agent_id=cast(str | None, row["step_agent"]),
        attempt_id=cast(str | None, row["attempt_id"]),
        status=cast(str, row["status"]),
        failure_reason=cast(str | None, reason),
    )


def read_observations(
    db: sqlite3.Connection, limit: int,
) -> tuple[tuple[int, WorkflowObservation | None], ...]:
    """SQLite `WorkflowStore.observations`."""
    if db.execute(
        "SELECT 1 FROM sqlite_master WHERE name='wf_observations' AND type='table'"
    ).fetchone() is None:
        return ()
    rows = db.execute(
        """SELECT o.*, r.submission_scope AS run_scope,
             r.submission_key AS run_submission_key,
             r.workflow_key AS run_workflow_key,
             NULLIF(i.version,'') AS version, i.failure_reason AS run_failure_reason,
             s.kind AS step_kind, s.agent_id AS step_agent
           FROM wf_observations o
           LEFT JOIN wf_runs r ON r.id=o.run_id
           LEFT JOIN wf_imperative_runs i ON i.run_id=o.run_id
           LEFT JOIN wf_imperative_steps s ON
             o.type IN ('step','attempt') AND s.run_id=o.run_id AND s.step_key=o.item_key
           ORDER BY o.seq LIMIT ?""", (limit,),
    ).fetchall()
    return tuple((cast(int, row["seq"]), _decode_observation(row)) for row in rows)


def deliver_observations(
    ledger: WorkflowStore, observer: WorkflowObserver, *, limit: int = 1000,
) -> int:
    """Deliver oldest events; ack only successes, retry failed callbacks next tick."""
    if type(limit) is not int or not 1 <= limit <= 10_000:
        raise ValueError("workflow_observation_limit_invalid")
    delivered = 0
    for seq, event in ledger.observations(limit):
        if event is not None:
            try:
                observer(event)
            except Exception:
                break  # Don't fail a workflow or acknowledge an undelivered event.
        ledger.acknowledge(seq)
        delivered += 1
    return delivered
