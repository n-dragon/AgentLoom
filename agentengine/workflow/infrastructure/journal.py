"""SQLite journal of one workflow run: the `RunJournal` port on the `WorkflowLedger` database.

Each method is one `BEGIN IMMEDIATE` transaction (or one read). The SQL is the
one the runtime ran inline before the layers; only its place changed.
"""
from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING, Literal, cast
from uuid import uuid4

from ...agent.domain.observations import AttemptUsage, stored_observations
from ..application.ports import (
    AttemptRecord, EventWait, JournalRefused, SteerRecord, SteerStatus, StepKind, StepRecord,
    ValidatedSignal, WaitResolution,
)
from .event_waits import SqliteEventWaits
from .timestamps import timestamp

if TYPE_CHECKING:
    from .persistence import WorkflowLedger


def _step(row: sqlite3.Row) -> StepRecord:
    return StepRecord(
        key=cast(str, row["step_key"]), seq=cast(int, row["seq"]), kind=cast(str, row["kind"]),
        status=cast(str, row["status"]), input_digest=cast(str, row["input_digest"]),
        idempotent=bool(row["idempotent"]), max_attempts=cast(int, row["max_attempts"]),
        agent_id=cast(str | None, row["agent_id"]), output_json=cast(str | None, row["output_json"]),
        failure_reason=cast(str | None, row["failure_reason"]),
        wake_at_ms=cast(int | None, row["wake_at_ms"]), model_plan=cast(str | None, row["model_plan"]),
    )


def attempt_record(row: sqlite3.Row) -> AttemptRecord:
    return AttemptRecord(
        id=cast(str, row["id"]), step_key=cast(str, row["step_key"]), status=cast(str, row["status"]),
        model_id=cast(str | None, row["model_id"]),
        model_fallback=bool(row["model_fallback"]) if row["model_fallback"] is not None else None,
        technical_exit_code=cast(int | None, row["technical_exit_code"]),
        failure_reason=cast(str | None, row["failure_reason"]),
        cleaned_at=cast(str | None, row["cleaned_at"]),
        observations_json=cast(str | None, row["observations_json"]),
        environment_json=cast(str | None, row["environment_json"]),
        ended_at=cast(str | None, row["ended_at"]),
    )


# A step is uncertain when an agent or non-idempotent effect may have run
# without a recorded outcome (Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée).
_UNCERTAIN = (
    "(kind='agent' OR idempotent=0) AND EXISTS(SELECT 1 FROM wf_imperative_attempts a "
    "WHERE a.run_id=wf_imperative_steps.run_id AND a.step_key=wf_imperative_steps.step_key "
    "AND a.status IN ('running','unknown'))"
)
# A sub-workflow step is uncertain when one of its descendants is (Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée).
_UNCERTAIN_CHILD = (
    "EXISTS(SELECT 1 FROM wf_imperative_steps c WHERE c.run_id=wf_imperative_steps.run_id "
    "AND substr(c.step_key, 1, length(wf_imperative_steps.step_key) + 1)"
    "=wf_imperative_steps.step_key || '/' AND c.status='indeterminate')"
)


def close_open_steps(db: sqlite3.Connection, run_id: str, reason: str) -> None:
    """A terminal run leaves no step `running` or `waiting` (Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée).

    Call inside the transaction that ends the run. An uncertain step becomes
    `indeterminate` (`step_outcome_unknown`), any other open step `failed`
    with `reason`. Sub-workflow steps are closed after the steps they contain.
    """
    db.execute(
        f"UPDATE wf_imperative_steps SET "
        f"status=CASE WHEN {_UNCERTAIN} THEN 'indeterminate' ELSE 'failed' END, "
        f"failure_reason=CASE WHEN {_UNCERTAIN} THEN 'step_outcome_unknown' ELSE ? END "
        "WHERE run_id=? AND kind<>'workflow' AND status IN ('running','waiting')",
        (reason, run_id),
    )
    db.execute(
        f"UPDATE wf_imperative_steps SET "
        f"status=CASE WHEN {_UNCERTAIN_CHILD} THEN 'indeterminate' ELSE 'failed' END, "
        f"failure_reason=CASE WHEN {_UNCERTAIN_CHILD} THEN 'step_outcome_unknown' ELSE ? END "
        "WHERE run_id=? AND kind='workflow' AND status IN ('running','waiting')",
        (reason, run_id),
    )


def abandon_local_code_attempts(db: sqlite3.Connection, run_id: str) -> None:
    """Local Python code has no remote stop to confirm: on cancellation or
    deadline its uncommitted outcome is unknown. Remote attempts stay running
    until the backend confirms stop and cleanup."""
    db.execute(
        "UPDATE wf_imperative_attempts "
        "SET status='unknown',ended_at=?,failure_reason='step_outcome_unknown' "
        "WHERE run_id=? AND status='running' AND EXISTS("
        "SELECT 1 FROM wf_imperative_steps s WHERE s.run_id=wf_imperative_attempts.run_id "
        "AND s.step_key=wf_imperative_attempts.step_key AND s.kind='code')",
        (timestamp(), run_id),
    )


class SqliteRunJournal:
    """Journal of `run_id` in the ledger database; created by `WorkflowLedger.journal`."""

    def __init__(self, ledger: WorkflowLedger, run_id: str):
        self._ledger = ledger
        self._db = ledger._db
        self._run_id = run_id

    def _require_active(self) -> None:
        # Re-checked *inside* the write transaction: a cancellation or deadline
        # can race an awaited frontier, semaphore or worker call.
        row = self._db.execute(
            "SELECT status,deadline_at FROM wf_runs WHERE id=?", (self._run_id,),
        ).fetchone()
        if row is None or row["status"] != "running":
            raise JournalRefused("workflow_run_interrupted")
        if row["deadline_at"] <= timestamp():
            raise JournalRefused("workflow_deadline_exceeded")

    # Run -------------------------------------------------------------------

    def pinned_version(self) -> tuple[str, str | None] | None:
        row = self._db.execute(
            "SELECT version,result_json FROM wf_imperative_runs WHERE run_id=?", (self._run_id,),
        ).fetchone()
        return None if row is None else (cast(str, row["version"]), cast(str | None, row["result_json"]))

    def start(self, version: str) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,?)", (self._run_id, version),
            )
            self._db.execute(
                "UPDATE wf_runs SET status='running' WHERE id=? AND status='queued'", (self._run_id,),
            )

    def finish(self, status: str, result_json: str | None, reason: str | None) -> None:
        with self._ledger._transaction():
            row = self._db.execute(
                "SELECT status,deadline_at FROM wf_runs WHERE id=?", (self._run_id,),
            ).fetchone()
            if row is None or row["status"] != "running":
                raise JournalRefused("step_outcome_unknown")
            if row["deadline_at"] <= timestamp():
                raise JournalRefused("workflow_deadline_exceeded")
            self._db.execute(
                "UPDATE wf_runs SET status=? WHERE id=? AND status='running'", (status, self._run_id),
            )
            self._db.execute(
                "UPDATE wf_imperative_runs SET result_json=?,failure_reason=? WHERE run_id=?",
                (result_json, reason, self._run_id),
            )
            close_open_steps(self._db, self._run_id, "workflow_run_interrupted")

    def suspend(self) -> None:
        with self._ledger._transaction():
            self._require_active()
            self._db.execute("UPDATE wf_runs SET status='waiting' WHERE id=?", (self._run_id,))

    def cancel(self) -> Literal["cancelled", "already_terminal", "not_found"]:
        with self._ledger._transaction():
            row = self._db.execute("SELECT status FROM wf_runs WHERE id=?", (self._run_id,)).fetchone()
            if row is None:
                return "not_found"
            if row["status"] not in ("queued", "running", "waiting"):
                return "already_terminal"
            self._db.execute("UPDATE wf_runs SET status='cancelled' WHERE id=?", (self._run_id,))
            abandon_local_code_attempts(self._db, self._run_id)
            close_open_steps(self._db, self._run_id, "workflow_run_interrupted")
        return "cancelled"

    def expire(self) -> None:
        # Run and local code-attempt transitions share one transaction. Remote
        # attempts stay running until stop/cleanup is confirmed by the backend.
        with self._ledger._transaction():
            uncertain = self._db.execute(
                "SELECT 1 FROM wf_imperative_attempts a "
                "JOIN wf_imperative_steps s ON s.run_id=a.run_id AND s.step_key=a.step_key "
                "WHERE a.run_id=? AND a.status IN ('running','unknown') "
                "AND (s.kind='agent' OR s.idempotent=0) LIMIT 1",
                (self._run_id,),
            ).fetchone() is not None
            changed = self._db.execute(
                "UPDATE wf_runs SET status=? WHERE id=? AND status IN ('queued','running','waiting')",
                ("indeterminate" if uncertain else "timed_out", self._run_id),
            )
            if changed.rowcount != 1:
                return
            abandon_local_code_attempts(self._db, self._run_id)
            close_open_steps(self._db, self._run_id, "workflow_deadline_exceeded")
            if uncertain:
                self._db.execute(
                    "UPDATE wf_imperative_runs SET failure_reason='step_outcome_unknown' WHERE run_id=?",
                    (self._run_id,),
                )

    def fail(self, reason: str) -> None:
        with self._ledger._transaction():
            changed = self._db.execute(
                "UPDATE wf_runs SET status='failed' WHERE id=? AND status IN ('queued','running','waiting')",
                (self._run_id,),
            )
            if changed.rowcount == 1:
                close_open_steps(self._db, self._run_id, reason)

    def has_model_plan(self) -> bool:
        return self._db.execute(
            "SELECT 1 FROM wf_imperative_steps WHERE run_id=? AND model_plan IS NOT NULL LIMIT 1",
            (self._run_id,),
        ).fetchone() is not None

    # Steps -----------------------------------------------------------------

    def step_keys(self) -> tuple[str, ...]:
        rows = self._db.execute(
            "SELECT step_key FROM wf_imperative_steps WHERE run_id=? ORDER BY seq", (self._run_id,),
        ).fetchall()
        return tuple(cast(str, row["step_key"]) for row in rows)

    def step(self, key: str) -> StepRecord | None:
        row = self._db.execute(
            "SELECT * FROM wf_imperative_steps WHERE run_id=? AND step_key=?", (self._run_id, key),
        ).fetchone()
        return None if row is None else _step(row)

    def steps(self) -> tuple[StepRecord, ...]:
        rows = self._db.execute(
            "SELECT * FROM wf_imperative_steps WHERE run_id=? ORDER BY seq", (self._run_id,),
        ).fetchall()
        return tuple(_step(row) for row in rows)

    def insert_step(
        self, key: str, seq: int, kind: StepKind, digest: str, *, status: str,
        idempotent: bool, max_attempts: int, output_json: str | None = None,
        wake_at_ms: int | None = None, agent_id: str | None = None,
    ) -> None:
        with self._ledger._transaction():
            self._require_active()
            self._db.execute(
                "INSERT INTO wf_imperative_steps "
                "(run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,"
                "status,output_json,failure_reason,wake_at_ms,model_plan) "
                "VALUES(?,?,?,?,?,?,?,?, ?,?,NULL,?,NULL)",
                (self._run_id, key, seq, kind, agent_id, digest, int(idempotent), max_attempts,
                 status, output_json, wake_at_ms),
            )

    def begin_event_wait(self, key: str, *, seq: int, digest: str, timeout_ms: int) -> EventWait:
        return SqliteEventWaits(self._ledger).begin(
            self._run_id, key, seq=seq, digest=digest, timeout_ms=timeout_ms,
        )

    def event_wait(self, key: str) -> EventWait | None:
        return SqliteEventWaits(self._ledger).get(self._run_id, key)

    def settle_event_wait(
        self, key: str, wait_id: str, signal: ValidatedSignal | None = None,
    ) -> WaitResolution:
        return SqliteEventWaits(self._ledger).settle(self._run_id, key, wait_id, signal)

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        with self._ledger._transaction():
            active = self._db.execute(
                "SELECT status,deadline_at FROM wf_runs WHERE id=?", (self._run_id,),
            ).fetchone()
            if active is None or active["status"] != "running":
                raise JournalRefused("step_outcome_unknown")
            if active["deadline_at"] <= timestamp():
                raise JournalRefused("workflow_deadline_exceeded")
            # The physical attempt must still be live. A stale/unknown attempt
            # cannot silently publish an accepted logical step outcome.
            if attempt_id is not None:
                changed = self._db.execute(
                    "UPDATE wf_imperative_attempts SET status='committed',ended_at=? "
                    "WHERE id=? AND run_id=? AND step_key=? AND status='running'",
                    (timestamp(), attempt_id, self._run_id, key),
                )
                if changed.rowcount != 1:
                    raise JournalRefused("step_outcome_unknown")
            updated = self._db.execute(
                "UPDATE wf_imperative_steps SET status='completed',output_json=? "
                "WHERE run_id=? AND step_key=? AND status IN ('running','waiting')",
                (encoded, self._run_id, key),
            )
            if updated.rowcount != 1:
                raise JournalRefused("step_outcome_unknown")

    def fail_step(self, key: str, reason: str, attempt_id: str | None) -> None:
        with self._ledger._transaction():
            if attempt_id is not None:
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET status='failed',ended_at=?,failure_reason=? "
                    "WHERE id=? AND status='running'",
                    (timestamp(), reason, attempt_id),
                )
            self._db.execute(
                "UPDATE wf_imperative_steps SET status='failed',failure_reason=? "
                "WHERE run_id=? AND step_key=? AND status='running'",
                (reason, self._run_id, key),
            )

    def mark_indeterminate(self, key: str, attempt_id: str) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_imperative_attempts SET status='unknown',"
                "ended_at=?,failure_reason='step_outcome_unknown' WHERE id=? "
                "AND status='running'",
                (timestamp(), attempt_id),
            )
            self._db.execute(
                "UPDATE wf_imperative_steps SET status='indeterminate',"
                "failure_reason='step_outcome_unknown' "
                "WHERE run_id=? AND step_key=?",
                (self._run_id, key),
            )

    # Attempts --------------------------------------------------------------

    def usage(self) -> tuple[AttemptUsage, ...]:
        rows = self._db.execute(
            "SELECT observations_json FROM wf_imperative_attempts "
            "WHERE run_id=? AND observations_json IS NOT NULL ORDER BY started_at, n",
            (self._run_id,),
        ).fetchall()
        usages = (stored_observations(cast(str, row["observations_json"])).usage for row in rows)
        return tuple(usage for usage in usages if usage is not None)

    def attempts(self, key: str) -> tuple[AttemptRecord, ...]:
        rows = self._db.execute(
            "SELECT * FROM wf_imperative_attempts WHERE run_id=? AND step_key=? ORDER BY n",
            (self._run_id, key),
        ).fetchall()
        return tuple(attempt_record(row) for row in rows)

    def attempt(self, attempt_id: str) -> AttemptRecord | None:
        row = self._db.execute(
            "SELECT * FROM wf_imperative_attempts WHERE run_id=? AND id=?", (self._run_id, attempt_id),
        ).fetchone()
        return None if row is None else attempt_record(row)

    def _count(self, key: str) -> int:
        return cast(int, self._db.execute(
            "SELECT COUNT(*) AS n FROM wf_imperative_attempts WHERE run_id=? AND step_key=?",
            (self._run_id, key),
        ).fetchone()["n"])

    def attempt_count(self, key: str) -> int:
        return self._count(key)

    def start_attempt(self, key: str, *, model_id: str | None = None, model_fallback: bool = False) -> str:
        with self._ledger._transaction():
            self._require_active()
            n = self._count(key) + 1
            attempt_id = str(uuid4())
            self._db.execute(
                "INSERT INTO wf_imperative_attempts "
                "(id,run_id,step_key,n,status,started_at,ended_at,failure_reason,model_id,model_fallback) "
                "VALUES(?,?,?,?, 'running',?,NULL,NULL,?,?)",
                (attempt_id, self._run_id, key, n, timestamp(), model_id,
                 int(model_fallback) if model_id is not None else None),
            )
        return attempt_id

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        with self._ledger._transaction():
            running = self._db.execute(
                "SELECT id FROM wf_imperative_attempts "
                "WHERE run_id=? AND step_key=? AND status='running'",
                (self._run_id, key),
            ).fetchall()
            for attempt in running:
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET status='unknown',ended_at=?,"
                    "failure_reason='step_outcome_unknown' WHERE id=?",
                    (timestamp(), attempt["id"]),
                )
            used = self._count(key)
            if running and (not idempotent or used >= budget):
                self._db.execute(
                    "UPDATE wf_imperative_steps SET status='indeterminate',"
                    "failure_reason='step_outcome_unknown' WHERE run_id=? AND step_key=?",
                    (self._run_id, key),
                )

    def fail_code_attempt(self, key: str, attempt_id: str, *, max_attempts: int) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_imperative_attempts SET status='failed',"
                "ended_at=?,failure_reason='step_failed' WHERE id=? AND status='running'",
                (timestamp(), attempt_id),
            )
            if self._count(key) >= max_attempts:
                self._db.execute(
                    "UPDATE wf_imperative_steps SET status='failed',"
                    "failure_reason='step_failed' WHERE run_id=? AND step_key=?",
                    (self._run_id, key),
                )

    def fail_agent_attempt(
        self, key: str, attempt_id: str, *, attempt_reason: str,
        technical_exit_code: int | None, step_reason: str | None,
    ) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_imperative_attempts SET status='failed',ended_at=?,"
                "failure_reason=?,technical_exit_code=? WHERE id=? AND status='running'",
                (timestamp(), attempt_reason, technical_exit_code, attempt_id),
            )
            if step_reason is not None:
                self._db.execute(
                    "UPDATE wf_imperative_steps SET status='failed',"
                    "failure_reason=? WHERE run_id=? AND step_key=?",
                    (step_reason, self._run_id, key),
                )

    def record_environment(self, attempt_id: str, encoded: str) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_imperative_attempts SET environment_json=? WHERE id=? AND status='running'",
                (encoded, attempt_id),
            )

    def record_observations(
        self, attempt_id: str, encoded: str, *, outcome: Literal["committed", "failed"],
    ) -> None:
        with self._ledger._transaction():
            if outcome == "committed":
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET observations_json=? "
                    "WHERE id=? AND status='committed'",
                    (encoded, attempt_id),
                )
            else:
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET observations_json=? "
                    "WHERE id=? AND status='failed' AND observations_json IS NULL",
                    (encoded, attempt_id),
                )

    def mark_cleaned(self, attempt_id: str, *, outcome: Literal["committed", "failed"]) -> None:
        with self._ledger._transaction():
            if outcome == "committed":
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET cleaned_at=? WHERE id=?", (timestamp(), attempt_id),
                )
            else:
                self._db.execute(
                    "UPDATE wf_imperative_attempts SET cleaned_at=? WHERE id=? AND status='failed'",
                    (timestamp(), attempt_id),
                )

    def discard_attempt(self, attempt_id: str) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_imperative_attempts SET status='discarded',ended_at=?,cleaned_at=? "
                "WHERE run_id=? AND id=? AND status='running'",
                (timestamp(), timestamp(), self._run_id, attempt_id),
            )

    # Steering (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)) -------------------------------------------------------

    def request_steer(self, step_key: str, attempt_id: str, message: str) -> int | None:
        with self._ledger._transaction():
            cursor = self._db.execute(
                "INSERT INTO wf_attempt_steers(run_id,step_key,attempt_id,status,message_text,requested_at) "
                "SELECT ?,?,?,'requested',?,? WHERE EXISTS("
                "SELECT 1 FROM wf_imperative_attempts a JOIN wf_runs r ON r.id=a.run_id "
                "JOIN wf_imperative_steps s ON s.run_id=a.run_id AND s.step_key=a.step_key "
                "WHERE a.run_id=? AND a.step_key=? AND a.id=? AND a.status='running' "
                "AND s.kind='agent' AND r.status='running')",
                (self._run_id, step_key, attempt_id, message, timestamp(), self._run_id, step_key, attempt_id),
            )
            return cursor.lastrowid if cursor.rowcount == 1 else None

    def settle_steer(
        self, seq: int, status: Literal["delivered", "refused", "unknown"], reason: str | None = None,
    ) -> None:
        with self._ledger._transaction():
            self._db.execute(
                "UPDATE wf_attempt_steers SET status=?,settled_at=?,reason=? "
                "WHERE seq=? AND run_id=? AND status='requested'",
                (status, timestamp(), reason, seq, self._run_id),
            )

    def confirm_steers(self, attempt_id: str, applied: int) -> None:
        with self._ledger._transaction():
            rows = self._db.execute(
                "SELECT seq,status FROM wf_attempt_steers WHERE run_id=? AND attempt_id=? "
                "AND status<>'refused' ORDER BY seq", (self._run_id, attempt_id),
            ).fetchall()
            confirmed: list[int] = []
            for row in rows[:max(0, applied)]:
                if row["status"] not in ("delivered", "confirmed"):
                    break
                if row["status"] == "delivered":
                    confirmed.append(cast(int, row["seq"]))
            now = timestamp()
            for seq in confirmed:
                self._db.execute(
                    "UPDATE wf_attempt_steers SET status='confirmed',settled_at=? "
                    "WHERE seq=? AND status='delivered'", (now, seq),
                )

    def steers(self, attempt_id: str) -> tuple[SteerRecord, ...]:
        rows = self._db.execute(
            "SELECT * FROM wf_attempt_steers WHERE run_id=? AND attempt_id=? ORDER BY seq",
            (self._run_id, attempt_id),
        ).fetchall()
        return tuple(SteerRecord(
            seq=cast(int, row["seq"]), step_key=cast(str, row["step_key"]),
            attempt_id=cast(str, row["attempt_id"]), status=cast(SteerStatus, row["status"]),
            requested_at=cast(str, row["requested_at"]), message=cast(str | None, row["message_text"]),
            settled_at=cast(str | None, row["settled_at"]), reason=cast(str | None, row["reason"]),
        ) for row in rows)
