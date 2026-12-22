"""Outbox stays atomic with state transitions, private, and at-least-once."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from agentengine.workflow.infrastructure.outbox import (
    WorkflowObservation, configure_observation_outbox, deliver_observations,
)
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger


def test_outbox_events_are_ordered_redacted_and_resumable(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as ledger:
        configure_observation_outbox(ledger, enabled=True)
        ledger.record_submission("wf", {"secret": "SUPER_PRIVATE_TOKEN"}, submission_id="one")
        candidate = ledger.due()[0]
        first = ledger.retry(candidate, "backend_busy", "2026-11-07T10:00:00.000Z")
        assert first.status == "retrying"
        second = ledger.retry(candidate, "backend_busy", "2026-11-07T10:00:01.000Z")
        assert second.attempts == 2
        admitted = ledger.resolve(candidate, AdmittableWorkflow("wf", 30_000))
        run_id = admitted.workflow_run_id
        assert run_id is not None
        with ledger._transaction():
            ledger._db.execute(
                "INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,'1')", (run_id,),
            )
            ledger._db.execute(
                "INSERT INTO wf_imperative_steps "
                "(run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,status) "
                "VALUES(?,'review',0,'agent','reviewer','digest',0,1,'running')",
                (run_id,),
            )
            ledger._db.execute(
                "INSERT INTO wf_imperative_attempts "
                "(id,run_id,step_key,n,status,started_at) "
                "VALUES('attempt-1',?,'review',1,'running','2026-11-07T10:00:00.000Z')",
                (run_id,),
            )
            ledger._db.execute(
                "UPDATE wf_imperative_attempts SET status='committed' WHERE id='attempt-1'"
            )
            ledger._db.execute(
                "UPDATE wf_imperative_steps SET status='completed',output_json=? "
                "WHERE run_id=? AND step_key='review'",
                ('{"credential":"SUPER_PRIVATE_TOKEN"}', run_id),
            )
            ledger._db.execute(
                "UPDATE wf_runs SET status='completed' WHERE id=?", (run_id,),
            )
        cols = {
            row["name"] for row in ledger._db.execute("PRAGMA table_info(wf_observations)")
        }
        assert not cols.intersection({"input", "payload_json", "output_json", "result_json", "observations_json"})
    # Consumer can restart and continue from committed observations.
    with WorkflowLedger(path) as reopened:
        configure_observation_outbox(reopened, enabled=True)
        events: list[WorkflowObservation] = []
        assert deliver_observations(reopened, events.append) >= 7
        assert [event.seq for event in events] == sorted(event.seq for event in events)
        assert len(set(event.seq for event in events)) == len(events)
        assert [event.status for event in events if event.type == "admission"] == [
            "retrying", "retrying", "admitted",
        ]
        assert {"run", "step", "attempt", "admission"} <= set(e.type for e in events)
        step = [e for e in events if e.type == "step" and e.status == "completed"][0]
        assert step.kind == "agent" and step.agent_id == "reviewer" and step.step_key == "review"
        assert "SUPER_PRIVATE_TOKEN" not in repr(events)
        assert deliver_observations(reopened, events.append) == 0


def test_outbox_rollback_follows_submission_transaction(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "ledger.sqlite") as ledger:
        configure_observation_outbox(ledger, enabled=True)
        ledger._db.executescript(
            "CREATE TRIGGER abort_admission BEFORE INSERT ON wf_submission_admissions "
            "BEGIN SELECT RAISE(ABORT,'deny'); END;"
        )
        with pytest.raises(sqlite3.IntegrityError):
            ledger.record_submission("wf", {"secret": "PRIVATE"}, submission_id="fail")
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_observations").fetchone()[0] == 0
        ledger._db.execute("DROP TRIGGER abort_admission")


def test_failed_callback_is_retried_not_acknowledged(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "ledger.sqlite") as ledger:
        configure_observation_outbox(ledger, enabled=True)
        ledger.record_submission("wf", 1, submission_id="id")
        candidate = ledger.due()[0]
        ledger.resolve(candidate, AdmittableWorkflow("wf", 1_000))
        delivered: list[WorkflowObservation] = []

        def failing(event: WorkflowObservation) -> None:
            delivered.append(event)
            raise RuntimeError("down")

        assert deliver_observations(ledger, failing) == 0
        assert delivered
        succeeded: list[WorkflowObservation] = []
        assert deliver_observations(ledger, succeeded.append) > 0
        assert succeeded[0].seq == delivered[0].seq
        assert deliver_observations(ledger, succeeded.append) == 0


def test_disable_observer_clears_queue_and_triggers(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "ledger.sqlite") as ledger:
        configure_observation_outbox(ledger, enabled=True)
        ledger.record_submission("wf", None)
        ledger.resolve(ledger.due()[0], AdmittableWorkflow("wf", 1_000))
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_observations").fetchone()[0] > 0
        configure_observation_outbox(ledger, enabled=False)
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_observations").fetchone()[0] == 0
        ledger.record_submission("wf", None)
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_observations").fetchone()[0] == 0


def test_observer_limit_rejected(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "ledger.sqlite") as ledger:
        configure_observation_outbox(ledger, enabled=True)
        with pytest.raises(ValueError, match="workflow_observation_limit_invalid"):
            deliver_observations(ledger, lambda _e: None, limit=0)
