"""The durable runtime depends only on its journal port (Architecture cible — Onion Architecture et inversion des dépendances).

The in-memory store runs, replays and refuses workflows without SQLite,
container or network: the replay rules live in the application layer.
"""
from __future__ import annotations

import asyncio
from typing import Awaitable, Callable

import pytest

from agentengine import (
    AdmittableWorkflow, RunJournal, StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota, WorkflowStore,
)
from agentengine.workflow.application.runtime import StepError, execute_workflow_run

from memory_store import MemoryStore


class Input(StrictModel):
    n: int


class Output(StrictModel):
    value: int


def _admitted(store: MemoryStore, timeout_ms: int = 90_000) -> str:
    receipt = store.record_submission("W", {"n": 4})
    (candidate,) = store.due()
    run_id = store.resolve(candidate, AdmittableWorkflow("W", timeout_ms)).workflow_run_id
    assert run_id is not None and receipt.admission.status == "pending"
    return run_id


def _definition(handler: Callable[[WorkflowContext[Input]], Awaitable[Output]]) -> WorkflowDefinition[Input, Output]:
    return WorkflowDefinition(id="W", version="1", quota=WorkflowQuota(timeout_ms=90_000),
                              input_model=Input, output_model=Output, handler=handler)


def test_memory_store_satisfies_the_ports() -> None:
    store: WorkflowStore = MemoryStore()
    journal: RunJournal = store.journal("r1")
    assert journal.step_keys() == () and store.get_run("r1") is None


@pytest.mark.asyncio
async def test_workflow_runs_and_replays_on_a_memory_journal() -> None:
    calls: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def double(payload: Input) -> Output:
            calls.append(payload.n)
            return Output(value=payload.n * 2)
        first = await ctx.step.code("double", ctx.input, double, output_model=Output)
        clock = await ctx.step.now("clock")
        await ctx.step.sleep("pause", 0)
        return Output(value=first.value + (1 if clock > 0 else 0))

    store = MemoryStore()
    run_id = _admitted(store)
    assert (await execute_workflow_run(store, run_id, _definition(handler))).value == 9
    assert calls == [4]
    assert store.get_run(run_id).status == "completed"  # type: ignore[union-attr]
    assert [row.status for row in store.journal(run_id).steps()] == ["completed", "completed", "completed"]

    # Replay of the journal: the completed code step is never executed again.
    assert (await execute_workflow_run(store, run_id, _definition(handler))).value == 9
    assert calls == [4]


@pytest.mark.asyncio
async def test_refused_transition_becomes_the_runtime_error() -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            return Output(value=payload.n)
        return await ctx.step.code("work", ctx.input, work, output_model=Output)

    store = MemoryStore()
    run_id = _admitted(store, timeout_ms=1)
    await asyncio.sleep(0.01)
    with pytest.raises(StepError, match="workflow_deadline_exceeded"):
        await execute_workflow_run(store, run_id, _definition(handler))
    assert store.journal(run_id).steps() == ()
