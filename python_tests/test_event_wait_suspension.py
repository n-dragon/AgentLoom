"""A run that only waits for events releases its slot and resumes by replay (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable)."""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Awaitable, Callable

import pytest

from agentengine import (
    EngineRuntimeConfig, EventWaits, PendingEventWait, Received, StrictModel, TimedOut,
    WorkflowAgentEngine, WorkflowContext, WorkflowDefinition, WorkflowLedger, WorkflowQuota, WorkflowStore,
)

from memory_store import MemoryStore
from test_engine import FakeBackend

GAP_S = 0.05


class Input(StrictModel):
    n: int


class Output(StrictModel):
    n: int


class Question(StrictModel):
    text: str


class Answer(StrictModel):
    approved: bool


Handler = Callable[[WorkflowContext[Input]], Awaitable[Output]]


@pytest.fixture(autouse=True)
def short_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("agentengine.workflow.application.runtime._STEP_GAP_S", GAP_S)


def _engine(
    store: WorkflowStore, handler: Handler, *, slots: int = 1, timeout_ms: int = 60_000,
) -> WorkflowAgentEngine:
    engine = WorkflowAgentEngine(EngineRuntimeConfig(
        store=store, max_active_attempts=slots, poll_interval_s=0.01, stop_grace_s=0.0), FakeBackend())
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=timeout_ms),
        input_model=Input, output_model=Output, handler=handler,
    ))
    return engine


async def _status(engine: WorkflowAgentEngine, submission_id: str, *expected: str) -> str:
    """The run id, once the run has one of the expected statuses."""
    seen: str | None = None
    try:
        async with asyncio.timeout(5):
            while True:
                snapshot = engine.ledger.get_submission("w", submission_id)
                run_id = snapshot.admission.workflow_run_id if snapshot is not None else None
                run = engine.ledger.get_run(run_id) if run_id is not None else None
                seen = run.status if run is not None else None
                if run is not None and seen in expected:
                    return run.id
                await asyncio.sleep(0.005)
    except TimeoutError:
        raise AssertionError(f"run is {seen}, expected {expected}") from None


def _answer(engine: WorkflowAgentEngine, wait: PendingEventWait, approved: bool = True) -> str:
    return engine.event_waits.signal(
        wait.run_id, wait.step_key, wait_id=wait.wait_id, actor="ann", payload={"approved": approved})


def _result(engine: WorkflowAgentEngine, run_id: str) -> str | None:
    pinned = engine.ledger.journal(run_id).pinned_version()
    return None if pinned is None else pinned[1]


async def _echo(payload: Input) -> Output:
    return Output(n=payload.n)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["sqlite", "memory"])
async def test_waiting_run_frees_its_only_slot_and_replays_without_repeating_effects(
    tmp_path: Path, kind: str,
) -> None:
    effects: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def analyse(payload: Input) -> Output:
            effects.append(payload.n)
            return Output(n=payload.n)
        done = await ctx.step.code("analyse", ctx.input, analyse, output_model=Output)
        if ctx.input.n == 0:
            return done
        answer = await ctx.step.wait_for_event(
            "approve", event_model=Answer, timeout_ms=60_000, request=Question(text="deploy?"))
        return Output(n=100 if isinstance(answer, Received) and answer.value.approved else -1)

    store: WorkflowStore = WorkflowLedger(tmp_path / "s.sqlite") if kind == "sqlite" else MemoryStore()
    engine = _engine(store, handler)
    await engine.start()
    try:
        first = await engine.submit_workflow("w", {"n": 1})
        run_id = await _status(engine, first, "waiting")
        # One slot in all: another run can only finish if the first one released it.
        await _status(engine, await engine.submit_workflow("w", {"n": 0}), "completed")
        (wait,) = engine.event_waits.pending()
        assert (wait.run_id, wait.step_key, wait.request) == (run_id, "approve", {"text": "deploy?"})
        assert engine.event_waits.signal(
            run_id, "approve", wait_id=wait.wait_id, actor="ann", payload={"approved": "yes"}) == "invalid_payload"
        assert _answer(engine, wait) == "accepted"
        assert engine.event_waits.pending() == ()
        await _status(engine, first, "completed")
        assert _result(engine, run_id) == '{"n":100}'
        assert effects == [1, 0]
        # The host lost the first reply and delivers again after the run ended.
        assert _answer(engine, wait) == "duplicate"
        assert _answer(engine, wait, approved=False) == "conflict"
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_restart_keeps_the_wait_and_makes_it_answerable_again(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.wait_for_event("approve", event_model=Answer, timeout_ms=60_000)
        assert isinstance(answer, Received)
        return await ctx.step.code("after", ctx.input, _echo, output_model=Output)

    with WorkflowLedger(tmp_path / "s.sqlite") as store:
        engine = _engine(store, handler)
        await engine.start()
        submission = await engine.submit_workflow("w", {"n": 7})
        await _status(engine, submission, "waiting")
        (before,) = engine.event_waits.pending()
        await engine.stop()
        assert EventWaits(store).signal(
            before.run_id, "approve", wait_id=before.wait_id, actor="ann", payload={"approved": True},
        ) == "unavailable"  # The model is not known yet: nothing is consumed.
    with WorkflowLedger(tmp_path / "s.sqlite") as store:
        engine = _engine(store, handler)
        await engine.start()
        try:
            run_id = await _status(engine, submission, "waiting")
            assert engine.event_waits.pending() == (before,)
            assert _answer(engine, before) == "accepted"
            await _status(engine, submission, "completed")
            assert _result(engine, run_id) == '{"n":7}'
        finally:
            await engine.stop()


@pytest.mark.asyncio
async def test_wait_and_run_deadlines_end_a_suspension() -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.wait_for_event("approve", event_model=Answer, timeout_ms=ctx.input.n)
        assert isinstance(answer, TimedOut)
        return Output(n=0)

    engine = _engine(MemoryStore(), handler, timeout_ms=400)
    await engine.start()
    try:
        short = await engine.submit_workflow("w", {"n": 150})
        await _status(engine, short, "waiting")
        await _status(engine, short, "completed")
        long = await engine.submit_workflow("w", {"n": 60_000})
        await _status(engine, long, "waiting")
        (wait,) = engine.event_waits.pending()
        time.sleep(0.4)  # Blocks the loop: past the run deadline, before the engine notices it.
        assert engine.event_waits.pending() == ()
        run_id = await _status(engine, long, "timed_out")
        assert _answer(engine, wait) == "terminal"
        step = engine.ledger.journal(run_id).step("approve")
        assert step is not None and step.failure_reason == "workflow_deadline_exceeded"
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_cancelled_while_suspended() -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.wait_for_event("approve", event_model=Answer, timeout_ms=60_000)
        raise AssertionError("never resumed")

    engine = _engine(MemoryStore(), handler)
    await engine.start()
    try:
        run_id = await _status(engine, await engine.submit_workflow("w", {"n": 1}), "waiting")
        (wait,) = engine.event_waits.pending()
        assert await engine.cancel_run(run_id) == "cancelled"
        assert engine.event_waits.pending() == ()
        assert _answer(engine, wait) == "terminal"
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_a_working_branch_keeps_the_run_active_then_waits_are_answered_one_by_one() -> None:
    release = asyncio.Event()
    calls = 0

    async def child(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.wait_for_event("approve", event_model=Answer, timeout_ms=60_000)
        return Output(n=int(isinstance(answer, Received)))

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal calls
            calls += 1
            await release.wait()
            return Output(n=10)
        sub = WorkflowDefinition[Input, Output](
            id="child", version="1", quota=WorkflowQuota(timeout_ms=60_000),
            input_model=Input, output_model=Output, handler=child)
        parts = await asyncio.gather(
            ctx.step.workflow("a", sub, ctx.input), ctx.step.workflow("b", sub, ctx.input),
            ctx.step.code("work", ctx.input, work, output_model=Output),
        )
        return Output(n=sum(part.n for part in parts))

    engine = _engine(MemoryStore(), handler)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"n": 1})
        run_id = await _status(engine, submission, "running")
        await asyncio.sleep(GAP_S * 4)
        assert engine.ledger.get_run(run_id).status == "running"  # type: ignore[union-attr]
        release.set()
        await _status(engine, submission, "waiting")
        first, second = sorted(engine.event_waits.pending(), key=lambda wait: wait.step_key)
        assert (first.step_key, second.step_key) == ("a/approve", "b/approve")
        assert _answer(engine, first) == "accepted"
        await _status(engine, submission, "waiting")  # replayed, then only `b` is left
        assert engine.event_waits.pending() == (second,)
        assert _answer(engine, second) == "accepted"
        await _status(engine, submission, "completed")
        assert _result(engine, run_id) == '{"n":12}'
        assert calls == 1
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_a_handler_that_swallows_the_suspension_records_nothing() -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        try:
            answer = await ctx.step.wait_for_event("approve", event_model=Answer, timeout_ms=60_000)
        except asyncio.CancelledError:
            return Output(n=-1)
        assert isinstance(answer, Received)
        return Output(n=1)

    engine = _engine(MemoryStore(), handler)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"n": 1})
        run_id = await _status(engine, submission, "waiting")
        (wait,) = engine.event_waits.pending()
        assert _answer(engine, wait) == "accepted"
        await _status(engine, submission, "completed")
        assert _result(engine, run_id) == '{"n":1}'
    finally:
        await engine.stop()


class OtherAnswer(StrictModel):
    approved: bool
    comment: str = ""


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["timeout", "model", "request"])
async def test_changed_wait_is_a_replay_divergence(change: str) -> None:
    changed = False

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        model: type[StrictModel] = OtherAnswer if changed and change == "model" else Answer
        await ctx.step.wait_for_event(
            "approve", event_model=model, timeout_ms=50_000 if changed and change == "timeout" else 60_000,
            request=Question(text="other" if changed and change == "request" else "deploy?"))
        return Output(n=1)

    engine = _engine(MemoryStore(), handler)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"n": 1})
        await _status(engine, submission, "waiting")
        (wait,) = engine.event_waits.pending()
        changed = True
        assert _answer(engine, wait) == "accepted"
        await _status(engine, submission, "failed")
    finally:
        await engine.stop()
