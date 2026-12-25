"""Queue deadlines are enforced independently of physical worker capacity."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot


class Input(StrictModel):
    n: int


class Output(StrictModel):
    n: int


class NoBackend:
    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("agent should never start")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("agent should never run")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("agent should never run")

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        pass


@pytest.mark.asyncio
async def test_queued_workflow_expires_while_other_workflow_holds_capacity(tmp_path: Path) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    queued_calls: list[int] = []

    async def holding_handler(ctx: WorkflowContext[Input]) -> Output:
        entered.set()
        await release.wait()
        return Output(n=ctx.input.n)

    async def short_handler(ctx: WorkflowContext[Input]) -> Output:
        queued_calls.append(ctx.input.n)
        return Output(n=ctx.input.n)

    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "db.sqlite", max_active_attempts=1,
                            poll_interval_s=0.01, stop_grace_s=1),
        NoBackend(),
    )
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="hold", version="1", quota=WorkflowQuota(timeout_ms=10_000),
        input_model=Input, output_model=Output, handler=holding_handler,
    ))
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="short", version="1", quota=WorkflowQuota(timeout_ms=120),
        input_model=Input, output_model=Output, handler=short_handler,
    ))
    await engine.start()
    try:
        await engine.submit_workflow("hold", {"n": 1})
        await asyncio.wait_for(entered.wait(), 2)
        submission = await engine.submit_workflow("short", {"n": 2})
        await engine.tick()  # Admit, but capacity is exhausted.
        snapshot = engine.ledger.get_submission("short", submission)
        assert isinstance(snapshot, SubmissionSnapshot)
        rid = snapshot.admission.workflow_run_id
        assert rid is not None
        assert engine.ledger.get_run(rid).status == "queued"  # type: ignore[union-attr]
        await asyncio.sleep(0.25)
        await engine.tick()
        assert engine.ledger.get_run(rid).status == "timed_out"  # type: ignore[union-attr]
        assert queued_calls == []  # No workflow/agent/code side effects.
        release.set()
    finally:
        release.set()
        await engine.stop()


@pytest.mark.asyncio
async def test_previously_queued_expired_run_never_executes_after_restart(tmp_path: Path) -> None:
    from agentengine.workflow.infrastructure.persistence import WorkflowLedger, AdmittableWorkflow
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        receipt = ledger.record_submission("short", {"n": 3})
        admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("short", 120))
        assert admitted.workflow_run_id
        ledger._db.execute(
            "UPDATE wf_runs SET deadline_at='2020-01-01T00:00:00.000Z' "
            "WHERE id=?", (admitted.workflow_run_id,),
        )
    calls: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        calls.append(ctx.input.n)
        return Output(n=ctx.input.n)

    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, max_active_attempts=1, poll_interval_s=0.01),
        NoBackend(),
    )
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="short", version="1", quota=WorkflowQuota(timeout_ms=120),
        input_model=Input, output_model=Output, handler=handler,
    ))
    await engine.start()
    try:
        assert engine.ledger.get_run(admitted.workflow_run_id).status == "timed_out"  # type: ignore[union-attr]
        assert calls == []
        snapshot = engine.ledger.get_submission("short", receipt.submission_id)
        assert isinstance(snapshot, SubmissionSnapshot)
        assert snapshot.admission.status == "admitted"
    finally:
        await engine.stop()
