"""End-to-end Python orchestrator tests, without external services."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.cli import _report
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine


class Input(StrictModel):
    number: int


class Output(StrictModel):
    result: int


class FakeBackend:
    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("code-only workflow must not start a container")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("no remote attempt")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("no remote result")

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        pass


def _engine(path: Path, handler: object, *, timeout_ms: int = 60_000) -> WorkflowAgentEngine:
    from typing import Awaitable, Callable, cast
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, max_active_attempts=2, poll_interval_s=0.01),
        FakeBackend(),
    )
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=timeout_ms),
        input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], handler),
    ))
    return engine


async def _finished(engine: WorkflowAgentEngine, submission_id: str) -> str:
    async with asyncio.timeout(2):
        while True:
            from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot
            snap = engine.ledger.get_submission("w", submission_id)
            assert isinstance(snap, SubmissionSnapshot)
            rid = snap.admission.workflow_run_id
            if rid is not None:
                run = engine.ledger.get_run(rid)
                if run is not None and run.status in (
                    "completed", "failed", "cancelled", "timed_out", "indeterminate",
                ):
                    return rid
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_full_code_workflow_admission_run_recovery_and_read_only_report(tmp_path: Path) -> None:
    path = tmp_path / "workflow.sqlite"
    calls: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def twice(payload: Input) -> Output:
            calls.append(payload.number)
            return Output(result=payload.number * 2)
        return await ctx.step.code("double", ctx.input, twice, output_model=Output)

    engine = _engine(path, handler)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"number": 5})
        run_id = await _finished(engine, submission)
        assert engine.ledger.get_run(run_id).status == "completed"  # type: ignore[union-attr]
        assert calls == [5]
        assert _report(path, limit=10)[0]["status"] == "completed"
    finally:
        await engine.stop()
    reopened = _engine(path, handler)
    await reopened.start()
    try:
        assert reopened.ledger.get_run(run_id).status == "completed"  # type: ignore[union-attr]
        assert calls == [5]
    finally:
        await reopened.stop()


@pytest.mark.asyncio
async def test_cancel_running_code_step_refuses_late_commit(tmp_path: Path) -> None:
    entered = asyncio.Event()

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def blocked(payload: Input) -> Output:
            entered.set()
            await asyncio.Event().wait()
            return Output(result=9)
        return await ctx.step.code("blocked", ctx.input, blocked, output_model=Output)

    engine = _engine(tmp_path / "workflow.sqlite", handler)
    await engine.start()
    try:
        sub = await engine.submit_workflow("w", {"number": 1})
        await asyncio.wait_for(entered.wait(), 2)
        from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot
        snap = engine.ledger.get_submission("w", sub)
        assert isinstance(snap, SubmissionSnapshot)
        rid = snap.admission.workflow_run_id
        assert rid is not None
        assert await engine.cancel_run(rid) == "cancelled"
        assert engine.ledger.get_run(rid).status == "cancelled"  # type: ignore[union-attr]
        assert await engine.cancel_run(rid) == "already_terminal"
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_deadline_is_enforced_and_transitions_to_timed_out(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def slow(payload: Input) -> Output:
            await asyncio.sleep(5)
            return Output(result=1)
        return await ctx.step.code("slow", ctx.input, slow, output_model=Output)

    engine = _engine(tmp_path / "workflow.sqlite", handler, timeout_ms=70)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"number": 1})
        rid = await _finished(engine, submission)
        assert engine.ledger.get_run(rid).status == "timed_out"  # type: ignore[union-attr]
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_second_orchestrator_cannot_own_same_database(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return Output(result=ctx.input.number)

    path = tmp_path / "workflow.sqlite"
    first, second = _engine(path, handler), _engine(path, handler)
    await first.start()
    try:
        with pytest.raises(RuntimeError, match="workflow_database_already_owned"):
            await second.start()
    finally:
        await first.stop()


def test_report_does_not_create_new_database(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="workflow_database_missing"):
        _report(tmp_path / "missing.sqlite", limit=10)
    assert not (tmp_path / "missing.sqlite").exists()


@pytest.mark.asyncio
async def test_cancel_closes_running_sub_workflow_steps(tmp_path: Path) -> None:
    # Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée: after cancellation no step (parent `workflow` or child) stays open.
    from typing import Awaitable, Callable, cast
    entered = asyncio.Event()

    async def child(ctx: WorkflowContext[Input]) -> Output:
        async def blocked(payload: Input) -> Output:
            entered.set()
            await asyncio.Event().wait()
            return Output(result=0)
        return await ctx.step.code("blocked", ctx.input, blocked, output_model=Output)

    child_definition = WorkflowDefinition[Input, Output](
        id="c", version="1", quota=WorkflowQuota(timeout_ms=60_000), input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], child),
    )

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("child", child_definition, ctx.input)

    engine = _engine(tmp_path / "workflow.sqlite", handler)
    await engine.start()
    try:
        sub = await engine.submit_workflow("w", {"number": 1})
        await asyncio.wait_for(entered.wait(), 2)
        rid = engine.ledger.get_submission("w", sub).admission.workflow_run_id  # type: ignore[union-attr]
        assert rid is not None
        assert await engine.cancel_run(rid) == "cancelled"
        steps = {s.key: (s.status, s.failure_reason) for s in engine.ledger.journal(rid).steps()}
        assert steps == {
            "child": ("failed", "workflow_run_interrupted"),
            "child/blocked": ("failed", "workflow_run_interrupted"),
        }
    finally:
        await engine.stop()
