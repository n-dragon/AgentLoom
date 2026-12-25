"""Graceful shutdown lets safe active work finish, then cancels remaining work."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.workflow.infrastructure.reports import build_workflow_runs_report


class Request(StrictModel):
    n: int


class Response(StrictModel):
    n: int


class NeverBackend:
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


def create_engine(path: Path, handler: object, grace: float) -> WorkflowAgentEngine:
    from typing import Callable, Awaitable, cast
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01, stop_grace_s=grace),
        NeverBackend(),
    )
    engine.register_workflow(WorkflowDefinition[Request, Response](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=10_000),
        input_model=Request, output_model=Response,
        handler=cast(Callable[[WorkflowContext[Request]], Awaitable[Response]], handler),
    ))
    return engine


@pytest.mark.asyncio
async def test_stop_grace_allows_inflight_code_completion(tmp_path: Path) -> None:
    started = asyncio.Event()
    async def handler(ctx: WorkflowContext[Request]) -> Response:
        async def execute(payload: Request) -> Response:
            started.set()
            await asyncio.sleep(0.05)
            return Response(n=payload.n)
        return await ctx.step.code("task", ctx.input, execute, output_model=Response)

    path = tmp_path / "db.sqlite"
    engine = create_engine(path, handler, 0.5)
    await engine.start()
    await engine.submit_workflow("w", {"n": 4})
    await asyncio.wait_for(started.wait(), 2)
    await engine.stop()
    report = build_workflow_runs_report(path)
    assert len(report.runs) == 1
    assert report.runs[0].status == "completed"
    assert report.runs[0].steps[0].status == "completed"


@pytest.mark.asyncio
async def test_stop_after_grace_cancels_uncommitted_code(tmp_path: Path) -> None:
    started = asyncio.Event()
    async def handler(ctx: WorkflowContext[Request]) -> Response:
        async def execute(payload: Request) -> Response:
            started.set()
            await asyncio.Event().wait()
            return Response(n=payload.n)
        return await ctx.step.code("task", ctx.input, execute, output_model=Response)

    path = tmp_path / "db.sqlite"
    engine = create_engine(path, handler, 0.01)
    await engine.start()
    await engine.submit_workflow("w", {"n": 5})
    await asyncio.wait_for(started.wait(), 2)
    await engine.stop()
    report = build_workflow_runs_report(path)
    assert len(report.runs) == 1
    assert report.runs[0].status == "running"
    assert report.runs[0].steps[0].status == "running"
