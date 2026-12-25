"""SQLite wait boundary for Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable; public workflow/host integration is separate."""

from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from agentengine.workflow.infrastructure.event_waits import (
    _EPOCH,
    _MILLISECOND,
    SqliteEventWaits,
)
from agentengine.workflow.application.ports import JournalRefused, ValidatedSignal, WaitResolution
from agentengine.workflow.infrastructure.persistence import (
    SCHEMA_VERSION,
    AdmittableWorkflow,
    WorkflowLedger,
)
from agentengine.workflow.infrastructure.timestamps import parse_timestamp


def _running(ledger: WorkflowLedger) -> tuple[str, int]:
    ledger.record_submission("W", {})
    run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 30_000)).workflow_run_id
    assert run_id is not None
    ledger._db.execute("UPDATE wf_runs SET status='running' WHERE id=?", (run_id,))
    run = ledger.get_run(run_id)
    assert run is not None
    return run_id, (parse_timestamp(run.created_at) - _EPOCH) // _MILLISECOND


def test_reopen_preserves_id_deadline_and_committed_outcome(tmp_path: Path) -> None:
    db = tmp_path / "engine.sqlite"
    key = "child/approval"
    with WorkflowLedger(db) as ledger:
        run_id, now = _running(ledger)
        store = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000)
        assert store.settle(run_id, key, "early", ValidatedSignal("a", {})) == "not_waiting"
        wait = store.begin(run_id, key, seq=0, digest="response-contract", timeout_ms=1000)
        other_run, _ = _running(ledger)
        assert store.settle(other_run, key, wait.wait_id) == "not_waiting"
    with WorkflowLedger(db) as ledger:
        store = SqliteEventWaits(ledger, clock_ns=lambda: (now + 999) * 1_000_000)
        row = ledger._db.execute(
            "SELECT wait_id,wake_at_ms FROM wf_event_waits JOIN "
            "wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()
        assert tuple(row) == (wait.wait_id, now + 1000)
        assert store.settle(run_id, key, "stale", ValidatedSignal("a", {})) == "stale"
        assert store.settle(run_id, key, wait.wait_id) == "pending"
        assert store.settle(run_id, key, wait.wait_id, ValidatedSignal("a", {"z": 2, "a": 1})) == "accepted"
    with WorkflowLedger(db) as ledger:
        store = SqliteEventWaits(ledger, clock_ns=lambda: (now + 1500) * 1_000_000)
        assert store.settle(run_id, key, wait.wait_id) == "received"
        assert store.settle(run_id, key, wait.wait_id, ValidatedSignal("a", {"a": 1, "z": 2})) == "duplicate"
        assert store.settle(run_id, key, wait.wait_id, ValidatedSignal("b", {"a": 1, "z": 2})) == "conflict"
        assert store.settle(run_id, key, wait.wait_id, ValidatedSignal("a", {"a": 9})) == "conflict"
        row = ledger._db.execute(
            "SELECT resolution,actor,resolved_at_ms,status,output_json FROM wf_event_waits "
            "JOIN wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()
        assert tuple(row) == ("received", "a", now + 999, "completed", '{"a":1,"z":2}')
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_imperative_attempts").fetchone()[0] == 0


@pytest.mark.parametrize(
    ("run_status", "elapsed", "expected", "persisted"),
    [
        ("running", 1000, "expired", "timed_out"),
        ("running", 30000, "terminal", None),
        ("cancelled", 999, "terminal", None),
    ],
)
def test_deadlines_and_committed_cancellation_win(
    tmp_path: Path, run_status: str, elapsed: int, expected: str, persisted: str | None,
) -> None:
    db = tmp_path / "engine.sqlite"
    with WorkflowLedger(db) as ledger:
        run_id, now = _running(ledger)
        store = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000)
        wait = store.begin(run_id, "a", seq=0, digest="d", timeout_ms=1000)
        ledger._db.execute("UPDATE wf_runs SET status=? WHERE id=?", (run_status, run_id))
    with WorkflowLedger(db) as ledger:
        store = SqliteEventWaits(ledger, clock_ns=lambda: (now + elapsed) * 1_000_000)
        assert store.settle(run_id, "a", wait.wait_id, ValidatedSignal("a", True)) == expected
        if persisted == "timed_out":
            assert store.settle(run_id, "a", wait.wait_id) == "timed_out"
        assert tuple(ledger._db.execute(
            "SELECT resolution,actor FROM wf_event_waits",
        ).fetchone()) == (persisted, None)


@pytest.mark.parametrize(
    ("delta_ns", "expected", "persisted"),
    [(-1, "accepted", "received"), (0, "expired", "timed_out")],
)
def test_fractional_clock_does_not_shorten_step_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    delta_ns: int, expected: str, persisted: str,
) -> None:
    db = tmp_path / "engine.sqlite"
    now_ns = 0
    monkeypatch.setattr("agentengine.workflow.infrastructure.event_waits.time_ns", lambda: now_ns)
    with WorkflowLedger(db) as ledger:
        run_id, now_ms = _running(ledger)
        now_ns = now_ms * 1_000_000 + 900_000
        wait = SqliteEventWaits(ledger).begin(run_id, "a", seq=0, digest="d", timeout_ms=1000)
    # The first persisted millisecond not earlier than start + timeout.
    now_ns = (now_ms + 1001) * 1_000_000 + delta_ns
    with WorkflowLedger(db) as ledger:
        assert SqliteEventWaits(ledger).settle(
            run_id, "a", wait.wait_id, ValidatedSignal("a", True),
        ) == expected
        assert wait.deadline_ms == now_ms + 1001
        assert ledger._db.execute("SELECT resolution FROM wf_event_waits").fetchone()[0] == persisted


@pytest.mark.parametrize(("delta_ns", "expected"), [(-1, "accepted"), (0, "terminal")])
def test_recorded_run_deadline_at_exact_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, delta_ns: int, expected: str,
) -> None:
    now_ns = 0
    monkeypatch.setattr("agentengine.workflow.infrastructure.event_waits.time_ns", lambda: now_ns)
    with WorkflowLedger(tmp_path / "engine.sqlite") as ledger:
        run_id, now_ms = _running(ledger)
        now_ns = now_ms * 1_000_000
        store = SqliteEventWaits(ledger)
        wait = store.begin(run_id, "a", seq=0, digest="d", timeout_ms=60_000)
        now_ns = (now_ms + 30_000) * 1_000_000 + delta_ns
        if delta_ns < 0:
            store.begin(run_id, "b", seq=1, digest="d", timeout_ms=1000)
        else:
            with pytest.raises(JournalRefused, match="workflow_deadline_exceeded"):
                store.begin(run_id, "b", seq=1, digest="d", timeout_ms=1000)
        assert store.settle(run_id, "a", wait.wait_id, ValidatedSignal("a", True)) == expected


def test_two_writers_commit_only_one_response(tmp_path: Path) -> None:
    db = tmp_path / "engine.sqlite"
    with WorkflowLedger(db) as ledger:
        run_id, now = _running(ledger)
        wait = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000).begin(
            run_id, "a", seq=0, digest="d", timeout_ms=1000,
        )
    barrier = Barrier(2, timeout=5)

    def send(actor: str) -> WaitResolution:
        with WorkflowLedger(db) as ledger:
            store = SqliteEventWaits(ledger, clock_ns=lambda: (now + 1) * 1_000_000)
            barrier.wait()
            return store.settle(run_id, "a", wait.wait_id, ValidatedSignal(actor, actor))

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = dict(zip(("a", "b"), pool.map(send, ("a", "b")), strict=True))
    assert sorted(results.values()) == ["accepted", "conflict"]
    winner = next(actor for actor, result in results.items() if result == "accepted")
    with WorkflowLedger(db) as ledger:
        assert tuple(ledger._db.execute(
            "SELECT actor,output_json FROM wf_event_waits JOIN wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()) == (winner, f'"{winner}"')


def test_failed_second_write_rolls_back_both_rows(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "engine.sqlite") as ledger:
        run_id, now = _running(ledger)
        store = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000)
        wait = store.begin(run_id, "a", seq=0, digest="d", timeout_ms=1000)
        ledger._db.execute(
            "CREATE TEMP TRIGGER fail_write BEFORE UPDATE ON wf_imperative_steps "
            "BEGIN SELECT RAISE(ABORT, 'fixture_abort'); END",
        )
        with pytest.raises(sqlite3.IntegrityError, match="fixture_abort"):
            store.settle(run_id, "a", wait.wait_id, ValidatedSignal("a", {}))
        assert tuple(ledger._db.execute(
            "SELECT resolution,status,output_json FROM wf_event_waits "
            "JOIN wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()) == (None, "waiting", None)
        ledger._db.execute("DROP TRIGGER fail_write")
        assert store.settle(run_id, "a", wait.wait_id, ValidatedSignal("a", {})) == "accepted"


def test_v9_upgrade_preserves_committed_steps_attempts_and_foreign_keys(tmp_path: Path) -> None:
    db = tmp_path / "engine.sqlite"
    with WorkflowLedger(db) as ledger:
        run_id, _ = _running(ledger)
        ledger._db.execute(
            "INSERT INTO wf_imperative_steps"
            "(run_id,step_key,seq,kind,input_digest,idempotent,max_attempts,status,output_json) "
            "VALUES(?, 'old', 0, 'workflow', 'd', 1, 1, 'completed', 'null')", (run_id,),
        )
        ledger._db.execute(
            "INSERT INTO wf_imperative_attempts(id,run_id,step_key,n,status,started_at,environment_json) "
            "VALUES('existing',?,'old',1,'committed','2026-11-21T00:00:00.000Z','{}')", (run_id,),
        )
    with sqlite3.connect(db) as old:
        old.execute("PRAGMA foreign_keys=OFF")
        old.execute("PRAGMA legacy_alter_table=ON")
        old.execute("DROP TABLE wf_event_waits")
        ddl = old.execute(
            "SELECT sql FROM sqlite_master WHERE name='wf_imperative_steps'",
        ).fetchone()[0]
        old.execute("ALTER TABLE wf_imperative_steps RENAME TO previous_steps")
        old.execute(ddl.replace(",'wait_for_event'", ""))
        old.execute("INSERT INTO wf_imperative_steps SELECT * FROM previous_steps")
        old.execute("DROP TABLE previous_steps")
        runs = old.execute("SELECT sql FROM sqlite_master WHERE name='wf_runs'").fetchone()[0]
        assert "'waiting'," in runs
        old.execute("ALTER TABLE wf_runs RENAME TO previous_runs")
        old.execute(runs.replace("'waiting',", ""))
        old.execute("INSERT INTO wf_runs SELECT * FROM previous_runs")
        old.execute("DROP TABLE previous_runs")
        old.execute("PRAGMA user_version=10")
    with WorkflowLedger(db) as upgraded:
        assert upgraded._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert upgraded._db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert tuple(upgraded._db.execute(
            "SELECT kind,status,output_json FROM wf_imperative_steps",
        ).fetchone()) == ("workflow", "completed", "null")
        assert tuple(upgraded._db.execute(
            "SELECT id,status,environment_json FROM wf_imperative_attempts",
        ).fetchone()) == ("existing", "committed", "{}")
        assert upgraded._db.execute("SELECT count(*) FROM wf_event_waits").fetchone()[0] == 0
        run = upgraded.get_run(run_id)
        assert run is not None and run.status == "running"
        upgraded.journal(run_id).suspend()
        upgraded.wake_waiting(every=True)
        assert upgraded.active_runs(1) == (run,)
        upgraded.observe(True)  # The triggers of the rebuilt tables can be installed again.


def test_purged_signal_cannot_be_replaced_or_reported_as_duplicate(tmp_path: Path) -> None:
    from agentengine.workflow.infrastructure.retention import WorkflowRetentionStore

    with WorkflowLedger(tmp_path / "engine.sqlite") as ledger:
        run_id, now = _running(ledger)
        store = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000)
        wait = store.begin(run_id, "a", seq=0, digest="d", timeout_ms=1000)
        signal = ValidatedSignal("a", {"private": "fixture"})
        assert store.settle(run_id, "a", wait.wait_id, signal) == "accepted"
        ledger._db.execute("UPDATE wf_runs SET status='completed' WHERE id=?", (run_id,))
        assert store.settle(run_id, "a", wait.wait_id, signal) == "duplicate"
        assert WorkflowRetentionStore(ledger, retention_ms=0).sweep(now).outputs_purged == 1
        assert store.settle(run_id, "a", wait.wait_id, signal) == "unavailable"
        assert tuple(ledger._db.execute(
            "SELECT resolution,output_json FROM wf_event_waits "
            "JOIN wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()) == ("received", None)


def test_timer_and_signal_at_deadline_commit_one_timeout(tmp_path: Path) -> None:
    db = tmp_path / "engine.sqlite"
    with WorkflowLedger(db) as ledger:
        run_id, now = _running(ledger)
        wait = SqliteEventWaits(ledger, clock_ns=lambda: now * 1_000_000).begin(
            run_id, "a", seq=0, digest="d", timeout_ms=1000,
        )
    barrier = Barrier(2, timeout=5)

    def settle(signal: ValidatedSignal | None) -> WaitResolution:
        with WorkflowLedger(db) as ledger:
            store = SqliteEventWaits(ledger, clock_ns=lambda: wait.deadline_ms * 1_000_000)
            barrier.wait()
            return store.settle(run_id, "a", wait.wait_id, signal)

    with ThreadPoolExecutor(max_workers=2) as pool:
        timer = pool.submit(settle, None)
        sender = pool.submit(settle, ValidatedSignal("a", True))
        assert (timer.result(), sender.result()) == ("timed_out", "expired")
    with WorkflowLedger(db) as ledger:
        assert tuple(ledger._db.execute(
            "SELECT resolution,actor,output_json FROM wf_event_waits "
            "JOIN wf_imperative_steps USING(run_id,step_key)",
        ).fetchone()) == ("timed_out", None, "null")
