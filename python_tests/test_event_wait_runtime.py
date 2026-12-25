"""Public wait/signal/replay with a real SQLite file and no external workers."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from pydantic import field_validator

from agentengine import (
    AdmittableWorkflow, EventWaits, PendingEventWait, Received, StrictModel, TimedOut,
    WorkflowContext, WorkflowDefinition, WorkflowLedger, WorkflowQuota, execute_workflow_run,
)


class Input(StrictModel):
    value: int


class Answer(StrictModel):
    approved: bool
    code: int

    @field_validator("code")
    @classmethod
    def positive(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("positive code required")
        return value


async def pending(waits: EventWaits) -> PendingEventWait:
    async with asyncio.timeout(2):
        while not (items := waits.pending()):
            await asyncio.sleep(0)
    assert len(items) == 1
    return items[0]


@pytest.mark.asyncio
async def test_commit_before_wake_survives_two_restarts(tmp_path: Path) -> None:
    db = tmp_path / "engine.sqlite"
    effects: list[str] = []

    async def handler(ctx: WorkflowContext[Input]) -> Input:
        async def before(value: Input) -> Input:
            effects.append("before")
            return value

        async def after(value: Input) -> Input:
            effects.append("after")
            return value

        start = await ctx.step.code("before", ctx.input, before, output_model=Input)
        result = await ctx.step.wait_for_event("decision", event_model=Answer, timeout_ms=10_000)
        assert isinstance(result, Received) and result.value.approved
        return await ctx.step.code(
            "after", Input(value=start.value + result.value.code), after, output_model=Input,
        )

    definition = WorkflowDefinition("W", "1", WorkflowQuota(timeout_ms=30_000), Input, Input, handler)
    with WorkflowLedger(db) as ledger:
        ledger.record_submission("W", {"value": 7})
        run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 30_000)).workflow_run_id
        assert run_id is not None
        waits = EventWaits(ledger)
        task = asyncio.create_task(execute_workflow_run(ledger, run_id, definition, event_waits=waits))
        first = await pending(waits)
        assert ledger.journal(run_id).attempts("decision") == ()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    payload = {"approved": True, "code": 2}
    with WorkflowLedger(db) as ledger:
        waits = EventWaits(ledger)
        assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload=payload) == "unavailable"
        task = asyncio.create_task(execute_workflow_run(ledger, run_id, definition, event_waits=waits))
        assert await pending(waits) == first
        for wrong in (
            {"approved": "true", "code": 2}, {"approved": True, "code": 0},
            {**payload, "unknown": 1}, {"approved": True, "code": float("inf")},
        ):
            assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload=wrong) == "invalid_payload"
        assert waits.signal(run_id, "decision", wait_id="old", actor="fixture", payload=payload) == "stale"
        assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload=payload) == "accepted"
        assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload=payload) == "duplicate"
        assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="other", payload=payload) == "conflict"
        # A resolved wait is only compared with the journal, whether or not the model is still registered.
        for _ in range(2):
            assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload={"value": "off-model"}) == "conflict"
            assert waits.signal(run_id, "decision", wait_id=first.wait_id, actor="fixture", payload=payload) == "duplicate"
            waits.prune()
        # No await since commit: the waiting task has not observed its wakeup.
        assert effects == ["before"]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    with WorkflowLedger(db) as ledger:
        result = await execute_workflow_run(ledger, run_id, definition)
        assert result == Input(value=9)
        assert EventWaits(ledger).pending() == ()
        assert effects == ["before", "after"]


@pytest.mark.asyncio
async def test_scoped_wait_auto_expires_and_returns_typed_timeout(tmp_path: Path) -> None:
    async def child(ctx: WorkflowContext[Input]) -> Input:
        result = await ctx.step.wait_for_event("decision", event_model=Answer, timeout_ms=1)
        assert isinstance(result, TimedOut)
        return ctx.input

    async def workflow(ctx: WorkflowContext[Input]) -> Input:
        sub = WorkflowDefinition("child", "1", WorkflowQuota(timeout_ms=30_000), Input, Input, child)
        return await ctx.step.workflow("sub", sub, ctx.input)

    with WorkflowLedger(tmp_path / "engine.sqlite") as ledger:
        ledger.record_submission("W", {"value": 7})
        run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 30_000)).workflow_run_id
        assert run_id is not None
        definition = WorkflowDefinition("W", "1", WorkflowQuota(timeout_ms=30_000), Input, Input, workflow)
        async with asyncio.timeout(2):
            assert await execute_workflow_run(ledger, run_id, definition) == Input(value=7)
        journal = ledger.journal(run_id)
        step = journal.step("sub/decision")
        assert step is not None and step.status == "completed"
        assert journal.attempts("sub/decision") == ()


async def _process_workflow(ctx: WorkflowContext[Input]) -> Input:
    result = await ctx.step.wait_for_event("decision", event_model=Answer, timeout_ms=10_000)
    assert isinstance(result, Received)
    return Input(value=result.value.code)


def _crash_worker(db: Path) -> None:
    import os

    async def once() -> None:
        with WorkflowLedger(db) as ledger:
            ledger.record_submission("W", {"value": 0}, submission_id="request")
            run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 30_000)).workflow_run_id
            assert run_id is not None
            waits = EventWaits(ledger)
            definition = WorkflowDefinition("W", "1", WorkflowQuota(timeout_ms=30_000), Input, Input, _process_workflow)
            task = asyncio.create_task(execute_workflow_run(ledger, run_id, definition, event_waits=waits))
            wait = await pending(waits)
            assert waits.signal(
                run_id, "decision", wait_id=wait.wait_id, actor="fixture", payload={"approved": True, "code": 42},
            ) == "accepted"
            assert not task.done()
            os._exit(73)  # No event-loop turn, SQLite close, or Python cleanup.

    asyncio.run(once())


@pytest.mark.asyncio
async def test_real_process_exit_after_signal_commit(tmp_path: Path) -> None:
    import multiprocessing

    db = tmp_path / "process.sqlite"
    process = multiprocessing.get_context("spawn").Process(target=_crash_worker, args=(db,))
    process.start()
    try:
        process.join(8)
        assert process.exitcode == 73
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()
    with WorkflowLedger(db) as ledger:
        snap = ledger.get_submission("W", "request")
        assert snap is not None and snap.admission.workflow_run_id is not None
        run_id = snap.admission.workflow_run_id
        run = ledger.get_run(run_id)
        assert run is not None and run.status == "running"
        definition = WorkflowDefinition("W", "1", WorkflowQuota(timeout_ms=30_000), Input, Input, _process_workflow)
        async with asyncio.timeout(2):
            assert await execute_workflow_run(ledger, run_id, definition) == Input(value=42)
