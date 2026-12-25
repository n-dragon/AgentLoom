"""A deadline with an uncertain external effect is indeterminate, not merely late."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentengine import DurableSteps, StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, SubmissionSnapshot, WorkflowLedger


class Input(StrictModel):
    n: int


class Output(StrictModel):
    n: int


class Backend:
    def __init__(self) -> None:
        self.stopped: list[str] = []
        self.cleaned: list[str] = []

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("unknown attempt must not restart")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("expired attempt must not be polled")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("expired attempt must not be read")

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        self.stopped.append(attempt_id)

    async def cleanup(self, attempt_id: str) -> None:
        self.cleaned.append(attempt_id)


def _engine(path: Path, handler: object, backend: Backend) -> WorkflowAgentEngine:
    from typing import Awaitable, Callable, cast
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01,
                            stop_grace_s=0.1), backend,
    )
    engine.register_workflow(WorkflowDefinition[Input, Output](
        # The deadline runs from submission: too short, a slow machine expires the run before it starts.
        id="w", version="1", quota=WorkflowQuota(timeout_ms=1000),
        input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], handler),
    ))
    return engine


@pytest.mark.asyncio
async def test_nonidempotent_code_running_at_deadline_is_indeterminate(tmp_path: Path) -> None:
    started = asyncio.Event()
    invoked = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def effect(payload: Input) -> Output:
            nonlocal invoked
            invoked += 1
            started.set()
            await asyncio.Event().wait()
            return Output(n=payload.n)
        return await ctx.step.code(
            "side-effect", ctx.input, effect, output_model=Output,
            idempotent=False,
        )

    path = tmp_path / "db.sqlite"
    engine = _engine(path, handler, Backend())
    await engine.start()
    try:
        sub = await engine.submit_workflow("w", {"n": 3})
        await asyncio.wait_for(started.wait(), timeout=2)
        async with asyncio.timeout(5):
            while True:
                snap = engine.ledger.get_submission("w", sub)
                assert isinstance(snap, SubmissionSnapshot)
                rid = snap.admission.workflow_run_id
                if rid:
                    run = engine.ledger.get_run(rid)
                    if run is not None and run.status in ("timed_out", "indeterminate"):
                        break
                await asyncio.sleep(0.01)
        assert run.status == "indeterminate"
        assert invoked == 1
        steps = DurableSteps(engine.ledger, rid).snapshots()
        assert steps[0].status == "indeterminate"
        assert steps[0].attempts == ("unknown",)
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_expired_orphan_remote_agent_is_indeterminate_no_second_launch(
    tmp_path: Path,
) -> None:
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("w", {"n": 4}, submission_id="e")
        rid = ledger.resolve(ledger.due()[0], AdmittableWorkflow("w", 100)).workflow_run_id
        assert rid
        with ledger._transaction():
            ledger._db.execute(
                "INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,'1')", (rid,),
            )
            ledger._db.execute("UPDATE wf_runs SET status='running' WHERE id=?", (rid,))
            ledger._db.execute(
                "INSERT INTO wf_imperative_steps "
                "(run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,status) "
                "VALUES(?,'remote',0,'agent','agent','hash',0,1,'running')", (rid,),
            )
            ledger._db.execute(
                "INSERT INTO wf_imperative_attempts "
                "(id,run_id,step_key,n,status,started_at) "
                "VALUES('attempt-a',?,'remote',1,'running','2026-11-17T10:00:00.000Z')",
                (rid,),
            )
            ledger._db.execute(
                "UPDATE wf_runs SET deadline_at='2020-01-01T00:00:00.000Z' WHERE id=?",
                (rid,),
            )

    async def unreachable_handler(ctx: WorkflowContext[Input]) -> Output:
        raise AssertionError("expired run must never invoke workflow handler")

    backend = Backend()
    engine = _engine(path, unreachable_handler, backend)
    await engine.start()
    try:
        async with asyncio.timeout(2):
            while True:
                run = engine.ledger.get_run(rid)
                if run is not None and run.status == "indeterminate":
                    break
                await asyncio.sleep(0.01)
        assert backend.stopped == ["attempt-a"]
        assert backend.cleaned == ["attempt-a"]
        assert DurableSteps(engine.ledger, rid).snapshots()[0].status == "indeterminate"
        assert DurableSteps(engine.ledger, rid).snapshots()[0].attempts == ("discarded",)
    finally:
        await engine.stop()
