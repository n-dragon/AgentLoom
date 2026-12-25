"""SQLite transactions of the event waits (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable), used by `SqliteRunJournal`."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from time import time_ns
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from ..application.ports import EventWait, JournalRefused, ValidatedSignal, WaitResolution
from ..domain.canonical import canonical_json
from .timestamps import parse_timestamp

if TYPE_CHECKING:
    from .persistence import WorkflowLedger

_MAX_RESPONSE_BYTES = 64 * 1024
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MILLISECOND = timedelta(milliseconds=1)
_NS_PER_MS = 1_000_000


def _clock_ns() -> int:
    return time_ns()


class SqliteEventWaits:
    def __init__(
        self, ledger: WorkflowLedger, *, clock_ns: Callable[[], int] = _clock_ns,
    ) -> None:
        self._ledger = ledger
        self._db = ledger._db
        self._clock_ns = clock_ns

    def begin(self, run_id: str, key: str, *, seq: int, digest: str, timeout_ms: int) -> EventWait:
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= 2_147_483_647:
            raise ValueError("workflow_wait_timeout_invalid")
        with self._ledger._transaction():
            row = self._db.execute(
                "SELECT status,deadline_at FROM wf_runs WHERE id=?", (run_id,),
            ).fetchone()
            now_ms, fractional_ns = divmod(self._clock_ns(), _NS_PER_MS)
            if row is None or row["status"] != "running":
                raise JournalRefused("workflow_run_interrupted")
            if now_ms >= _deadline_ms(row):
                raise JournalRefused("workflow_deadline_exceeded")
            # A millisecond timestamp is rounded up, so precision cannot shorten the wait.
            wait = EventWait(str(uuid4()), now_ms + timeout_ms + int(fractional_ns != 0))
            self._db.execute(
                "INSERT INTO wf_imperative_steps "
                "(run_id,step_key,seq,kind,input_digest,idempotent,max_attempts,status,wake_at_ms) "
                "VALUES(?,?,?,'wait_for_event',?,1,1,'waiting',?)",
                (run_id, key, seq, digest, wait.deadline_ms),
            )
            self._db.execute(
                "INSERT INTO wf_event_waits(run_id,step_key,wait_id) VALUES(?,?,?)",
                (run_id, key, wait.wait_id),
            )
        return wait

    def get(self, run_id: str, key: str) -> EventWait | None:
        row = self._db.execute(
            "SELECT w.wait_id,s.wake_at_ms,w.resolution FROM wf_event_waits w "
            "JOIN wf_imperative_steps s USING(run_id,step_key) "
            "WHERE w.run_id=? AND w.step_key=?", (run_id, key),
        ).fetchone()
        return None if row is None else EventWait(
            cast(str, row[0]), cast(int, row[1]), row[2] is not None,
        )

    def settle(
        self, run_id: str, key: str, wait_id: str, signal: ValidatedSignal | None = None,
    ) -> WaitResolution:
        """Serialize a validated signal or a timer tick with run state and step deadline."""
        output: str | None = None
        if signal is not None:
            if not signal.actor.strip() or len(signal.actor) > 256:
                raise ValueError("workflow_wait_actor_invalid")
            output, _ = canonical_json(signal.payload)
            if len(output.encode("utf-8")) > _MAX_RESPONSE_BYTES:
                raise ValueError("workflow_wait_payload_oversized")
        with self._ledger._transaction():
            row = self._db.execute(
                "SELECT w.wait_id,w.resolution,w.actor,s.status,s.output_json,s.wake_at_ms,"
                "r.status AS run_status,r.deadline_at FROM wf_event_waits w "
                "JOIN wf_imperative_steps s USING(run_id,step_key) JOIN wf_runs r ON r.id=w.run_id "
                "WHERE w.run_id=? AND w.step_key=?",
                (run_id, key),
            ).fetchone()
            if row is None:
                return "not_waiting"
            if row["wait_id"] != wait_id:
                return "stale"
            if row["resolution"] == "received":
                if row["output_json"] is None:
                    return "unavailable"
                if signal is None:
                    return "received"
                if output == row["output_json"] and signal.actor == row["actor"]:
                    return "duplicate"
                return "conflict"
            if row["resolution"] == "timed_out":
                return "expired" if signal is not None else "timed_out"
            now_ms = self._clock_ns() // _NS_PER_MS
            if row["run_status"] not in ("running", "waiting") or row["status"] != "waiting":
                return "terminal"
            if now_ms >= _deadline_ms(row):
                return "terminal"
            expired = now_ms >= cast(int, row["wake_at_ms"])
            if not expired and signal is None:
                return "pending"

            actor = signal.actor if signal is not None and not expired else None
            self._db.execute(
                "UPDATE wf_event_waits SET resolution=?,resolved_at_ms=?,actor=? "
                "WHERE run_id=? AND step_key=?",
                ("timed_out" if expired else "received", now_ms, actor, run_id, key),
            )
            self._db.execute(
                "UPDATE wf_imperative_steps SET status='completed',output_json=? "
                "WHERE run_id=? AND step_key=?",
                ("null" if expired else output, run_id, key),
            )
            # Same transaction: a suspended run is a candidate again as soon as it can progress.
            self._db.execute(
                "UPDATE wf_runs SET status='running' WHERE id=? AND status='waiting'", (run_id,),
            )
            if expired:
                return "expired" if signal is not None else "timed_out"
            return "accepted"


def _deadline_ms(row: sqlite3.Row) -> int:
    # The ledger parser only accepts canonical millisecond timestamps.
    return (parse_timestamp(cast(str, row["deadline_at"])) - _EPOCH) // _MILLISECOND
