"""End-to-end observer registration on a workflow orchestrator."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine import WorkflowObservation


class In(StrictModel):
    n: int


class Out(StrictModel):
    doubled: int


class NoAgentBackend:
    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("unexpected agent")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("unexpected agent")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("unexpected agent")

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        pass


@pytest.mark.asyncio
async def test_engine_publishes_complete_workflow_events(tmp_path: Path) -> None:
    events: list[WorkflowObservation] = []
    async def handler(ctx: WorkflowContext[In]) -> Out:
        async def twice(payload: In) -> Out:
            return Out(doubled=payload.n * 2)
        return await ctx.step.code("twice", ctx.input, twice, output_model=Out)

    path = tmp_path / "workflow.sqlite"
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01),
        NoAgentBackend(), observer=events.append,
    )
    engine.register_workflow(
        WorkflowDefinition[In, Out](
            id="w", version="1", quota=WorkflowQuota(timeout_ms=10_000),
            input_model=In, output_model=Out, handler=handler,
        )
    )
    await engine.start()
    try:
        sub_id = await engine.submit_workflow("w", {"n": 2, "private": None})
        # Invalid input will fail before steps, but the run terminal status is still observed.
        async with asyncio.timeout(3):
            while not any(e.type == "run" and e.status == "failed" for e in events):
                await asyncio.sleep(0.01)
        assert any(e.type == "admission" and e.status == "admitted" for e in events)
        assert all(e.workflow_id == "w" and e.submission_id == sub_id for e in events)
        assert not any("private" in repr(e) for e in events)
    finally:
        await engine.stop()
