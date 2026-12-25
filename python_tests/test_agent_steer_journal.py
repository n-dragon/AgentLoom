"""Journal of steering messages (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)): states, uncertain delivery, migration and retention.

Complements the acceptance tests of `test_agent_steer.py`, whose doubles are reused.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from agentengine import SteeringJournal, SteerRecord, SteerRefused, WorkflowAgentEngine, WorkflowLedger
from agentengine.agent.application.ports import BackendError
from agentengine.workflow.infrastructure.persistence import SCHEMA_VERSION

from test_agent_steer import STEP, SessionBackend, _engine, _start_run, _terminal


def _steers(host: WorkflowAgentEngine, run_id: str, attempt: str) -> tuple[SteerRecord, ...]:
    journal = host.ledger.journal(run_id)
    assert isinstance(journal, SteeringJournal)
    return journal.steers(attempt)


class RefusingBackend(SessionBackend):
    async def steer(self, attempt_id: str, message: str) -> None:
        raise SteerRefused("not_active")


class BrokenBackend(SessionBackend):
    async def steer(self, attempt_id: str, message: str) -> None:
        raise ConnectionError("lost")


@pytest.mark.asyncio
async def test_delivered_message_is_journaled_requested_then_delivered(tmp_path: Path) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        record = await host.steer_agent_attempt(run_id, STEP, attempt, "look at the tests")
        assert (record.status, record.step_key, record.attempt_id) == ("delivered", STEP, attempt)
        assert record.message == "look at the tests" and record.settled_at is not None
        assert _steers(host, run_id, attempt) == (record,)
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_backend_refusal_is_journaled_refused(tmp_path: Path) -> None:
    backend = RefusingBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(SteerRefused) as caught:
            await host.steer_agent_attempt(run_id, STEP, attempt, "hint")
        assert caught.value.reason == "not_active"
        [record] = _steers(host, run_id, attempt)
        assert (record.status, record.reason) == ("refused", "not_active")
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_uncertain_delivery_is_journaled_unknown_and_never_retried(tmp_path: Path) -> None:
    backend = BrokenBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(BackendError, match="steer_delivery_unknown"):
            await host.steer_agent_attempt(run_id, STEP, attempt, "hint")
        [record] = _steers(host, run_id, attempt)
        assert (record.status, record.reason) == ("unknown", "steer_delivery_unknown")
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_unknown_step_is_not_active(tmp_path: Path) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(SteerRefused) as caught:
            await host.steer_agent_attempt(run_id, "missing", attempt, "hint")
        assert caught.value.reason == "not_active"
        assert _steers(host, run_id, attempt) == ()
    finally:
        backend.finish.set()
        await host.stop()


def test_ledger_v9_gains_the_steering_table(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    WorkflowLedger(path).close()
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE wf_attempt_steers")
        db.execute("DROP TABLE wf_event_waits")
        db.execute("PRAGMA user_version=9")
    with WorkflowLedger(path) as upgraded:
        assert upgraded._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert upgraded._db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wf_attempt_steers'"
        ).fetchone() is not None


@pytest.mark.asyncio
async def test_retention_purges_steering_messages(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    backend = SessionBackend()
    host = _engine(path, backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "private hint")
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
    finally:
        backend.finish.set()
        await host.stop()
    with WorkflowLedger(path) as ledger:
        ledger.purge_payloads("9999-01-01T00:00:00.000Z", "9999-01-01T00:00:00.000Z")
        journal = ledger.journal(run_id)
        assert isinstance(journal, SteeringJournal)
        [record] = journal.steers(attempt)
        assert record.status == "delivered" and record.message is None
