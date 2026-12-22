"""Do not accept completed steps after physical ownership is lost or deadline passes."""
from __future__ import annotations

from pathlib import Path

import pytest

from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.application.ports import JournalRefused
from agentengine.workflow.application.runtime import DurableSteps, StepError


def _running_run(ledger: WorkflowLedger) -> str:
    ledger.record_submission("wf", {}, submission_id="test")
    rid = ledger.resolve(ledger.due()[0], AdmittableWorkflow("wf", 60_000)).workflow_run_id
    assert rid is not None
    with ledger._transaction():
        ledger._db.execute("INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,'1')", (rid,))
        ledger._db.execute("UPDATE wf_runs SET status='running' WHERE id=?", (rid,))
        ledger._db.execute(
            "INSERT INTO wf_imperative_steps "
            "(run_id,step_key,seq,kind,input_digest,idempotent,max_attempts,status) "
            "VALUES(?,'step',0,'code','digest',0,1,'running')", (rid,),
        )
        ledger._db.execute(
            "INSERT INTO wf_imperative_attempts "
            "(id,run_id,step_key,n,status,started_at) "
            "VALUES('stale-attempt',?,'step',1,'running','2026-11-17T10:00:00.000Z')",
            (rid,),
        )
    return rid


def test_stale_physical_attempt_can_never_commit_step_output(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "state.sqlite") as ledger:
        rid = _running_run(ledger)
        ledger._db.execute(
            "UPDATE wf_imperative_attempts SET status='unknown' WHERE id='stale-attempt'"
        )
        step = DurableSteps(ledger, rid)
        with pytest.raises(StepError, match="step_outcome_unknown"):
            step._commit("step", '{"result":42}', attempt_id="stale-attempt")
        row = ledger._db.execute(
            "SELECT status,output_json FROM wf_imperative_steps WHERE run_id=?", (rid,),
        ).fetchone()
        assert row["status"] == "running"
        assert row["output_json"] is None
        assert ledger._db.execute(
            "SELECT status FROM wf_imperative_attempts WHERE id='stale-attempt'"
        ).fetchone()[0] == "unknown"


def test_deadline_blocks_both_step_and_final_success(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "state.sqlite") as ledger:
        rid = _running_run(ledger)
        ledger._db.execute(
            "UPDATE wf_runs SET deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?", (rid,),
        )
        step = DurableSteps(ledger, rid)
        with pytest.raises(StepError, match="workflow_deadline_exceeded"):
            step._commit("step", '{"result":42}', attempt_id="stale-attempt")
        with pytest.raises(JournalRefused, match="workflow_deadline_exceeded"):
            ledger.journal(rid).finish("completed", '{"result":42}', None)
        assert ledger.get_run(rid).status == "running"  # type: ignore[union-attr]
        assert ledger._db.execute(
            "SELECT output_json FROM wf_imperative_steps WHERE run_id=?", (rid,),
        ).fetchone()[0] is None
