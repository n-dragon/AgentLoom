"""Crash and cancellation safety: no post-cancel writes, no orphan committed agents."""
from __future__ import annotations

from pathlib import Path
from typing import cast

import pytest

from agentengine import AgentQuota, WorkflowQuota
from agentengine import AgentDefinition, StrictModel, WorkflowContext, WorkflowDefinition
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.agent.application.execution import IsolatedAgentRunner
from agentengine.agent.domain.observations import AttemptObservations
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.application.runtime import DurableSteps, StepError, execute_workflow_run


class Input(StrictModel):
    n: int


class Output(StrictModel):
    n: int


class AgentStub:
    """Agent execution succeeds. Optional auxiliary operations fail afterward."""

    def __init__(self) -> None:
        self.attempt_ids: list[str] = []
        self.cleaned: list[str] = []
        self.observation_failure = False
        self.cleanup_failure = False

    async def invoke(
        self, definition: AgentDefinition[Input, Output], payload: Input,
        *, run_id: str, attempt_id: str, recover: bool = False, environment: object = None,
    ) -> Output:
        self.attempt_ids.append(attempt_id)
        return Output(n=payload.n + 1)

    async def observations(self, attempt_id: str) -> AttemptObservations:
        if self.observation_failure:
            raise RuntimeError("telemetry collector unavailable")
        return AttemptObservations(status="unavailable")

    async def cleanup(self, attempt_id: str) -> None:
        self.cleaned.append(attempt_id)
        if self.cleanup_failure:
            raise RuntimeError("backend cleanup unavailable")


class CleanupBackend:
    def __init__(self) -> None:
        self.cleaned: list[str] = []
        self.fail = False

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("reconciliation must not restart any agent")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("reconciliation must not poll any completed agent")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("reconciliation must not read results again")

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        raise AssertionError("reconciliation must not stop a committed agent")

    async def cleanup(self, attempt_id: str) -> None:
        self.cleaned.append(attempt_id)
        if self.fail:
            raise RuntimeError("temporarily unavailable")


def _admit(ledger: WorkflowLedger) -> str:
    ledger.record_submission("w", {"n": 3})
    receipt = ledger.resolve(ledger.due()[0], AdmittableWorkflow("w", 60_000))
    assert receipt.workflow_run_id is not None
    return receipt.workflow_run_id


def _pinned(ledger: WorkflowLedger) -> str:
    rid = _admit(ledger)
    with ledger._transaction():
        ledger._db.execute("INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,'1')", (rid,))
        ledger._db.execute("UPDATE wf_runs SET status='running' WHERE id=?", (rid,))
    return rid


@pytest.mark.asyncio
async def test_now_cannot_be_recorded_after_cancel_or_deadline(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "state.sqlite") as ledger:
        rid = _pinned(ledger)
        with ledger._transaction():
            ledger._db.execute("UPDATE wf_runs SET status='cancelled' WHERE id=?", (rid,))
        with pytest.raises(StepError, match="workflow_run_interrupted"):
            await DurableSteps(ledger, rid).now("clock")
        assert ledger._db.execute(
            "SELECT COUNT(*) FROM wf_imperative_steps WHERE run_id=?", (rid,),
        ).fetchone()[0] == 0
    with WorkflowLedger(tmp_path / "late.sqlite") as ledger:
        rid = _pinned(ledger)
        with ledger._transaction():
            ledger._db.execute(
                "UPDATE wf_runs SET deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?", (rid,),
            )
        with pytest.raises(StepError, match="workflow_deadline_exceeded"):
            await DurableSteps(ledger, rid).now("clock")
        assert ledger._db.execute(
            "SELECT COUNT(*) FROM wf_imperative_steps WHERE run_id=?", (rid,),
        ).fetchone()[0] == 0


def test_attempt_allocation_must_not_bypass_cancellation(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "state.sqlite") as ledger:
        rid = _pinned(ledger)
        steps = DurableSteps(ledger, rid)
        steps._insert("effect", "code", "digest", idempotent=True, max_attempts=3)
        with ledger._transaction():
            ledger._db.execute("UPDATE wf_runs SET status='cancelled' WHERE id=?", (rid,))
        with pytest.raises(StepError, match="workflow_run_interrupted"):
            steps._attempt("effect")
        with pytest.raises(StepError, match="workflow_run_interrupted"):
            steps._insert("new", "sleep", "digest", idempotent=True, max_attempts=1)
        assert ledger._db.execute(
            "SELECT COUNT(*) FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()[0] == 0


@pytest.mark.asyncio
async def test_telemetry_failure_cannot_reverse_committed_business_step(tmp_path: Path) -> None:
    stub = AgentStub()
    stub.observation_failure = True
    definition = AgentDefinition[Input, Output](
        id="agent", engine="fake", quota=AgentQuota(timeout_ms=30_000),
        input_model=Input, output_model=Output,
    )

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.agent("remote", definition, ctx.input)

    workflow = WorkflowDefinition[Input, Output](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Input, output_model=Output, handler=handler,
    )
    with WorkflowLedger(tmp_path / "state.sqlite") as ledger:
        rid = _admit(ledger)
        result = await execute_workflow_run(
            ledger, rid, workflow, cast(IsolatedAgentRunner, stub),
        )
        assert result == Output(n=4)
        assert ledger.get_run(rid).status == "completed"  # type: ignore[union-attr]
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("committed",)
        assert stub.cleaned == stub.attempt_ids


@pytest.mark.asyncio
async def test_crash_window_after_commit_is_reconciled_without_duplicate_launch(
    tmp_path: Path,
) -> None:
    path = tmp_path / "state.sqlite"
    stub = AgentStub()
    stub.cleanup_failure = True
    definition = AgentDefinition[Input, Output](
        id="agent", engine="fake", quota=AgentQuota(timeout_ms=30_000),
        input_model=Input, output_model=Output,
    )

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.agent("remote", definition, ctx.input)

    workflow = WorkflowDefinition[Input, Output](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Input, output_model=Output, handler=handler,
    )
    with WorkflowLedger(path) as ledger:
        rid = _admit(ledger)
        result = await execute_workflow_run(
            ledger, rid, workflow, cast(IsolatedAgentRunner, stub),
        )
        assert result == Output(n=4)
        assert len(stub.attempt_ids) == 1
        row = ledger._db.execute(
            "SELECT status,cleaned_at FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()
        assert row["status"] == "committed" and row["cleaned_at"] is None

    backend = CleanupBackend()
    backend.fail = True
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01),
        backend,
    )
    await engine.start()
    try:
        assert backend.cleaned == stub.attempt_ids
        row = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT cleaned_at FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()
        assert row["cleaned_at"] is None
        backend.fail = False
        await engine.tick()
        assert backend.cleaned == stub.attempt_ids * 2
        row = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT status,cleaned_at FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()
        assert row["status"] == "committed" and row["cleaned_at"] is not None
        assert engine.ledger.get_run(rid).status == "completed"  # type: ignore[union-attr]
        await engine.tick()
        assert backend.cleaned == stub.attempt_ids * 2
    finally:
        await engine.stop()
