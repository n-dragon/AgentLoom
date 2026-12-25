"""Regression: cancellation cannot race with remote Pod/Container creation."""
from __future__ import annotations

import asyncio
from typing import cast
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from agentengine import (
    AgentQuota, WorkflowQuota,
    AgentDefinition, CLIEngine, EngineConfig, EngineRuntimeConfig,
    ModelDefinition, SecretRef, StrictModel, WorkflowAgentEngine,
    WorkflowContext, WorkflowDefinition,
)
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot, WorkflowLedger


class Input(StrictModel):
    source: str


class Output(StrictModel):
    approved: bool


@dataclass
class DelayedStartBackend:
    began: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    active: set[str] = field(default_factory=set)
    calls: list[str] = field(default_factory=list)

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.calls.append("start-enter")
        self.began.set()
        await self.release.wait()
        self.active.add(request.attempt_id)
        self.calls.append("start-done")
        return ExecutionInstance("remote", request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        return AttemptStatus(attempt_id, "running")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        return None

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        assert attempt_id in self.active, "must not stop before start returns"
        self.calls.append("stop")

    async def cleanup(self, attempt_id: str) -> None:
        assert attempt_id in self.active, "must not cleanup before start returns"
        self.active.remove(attempt_id)
        self.calls.append("cleanup")


class Secrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str,
                      attempt_id: str) -> str:
        return "fake-secret"


@pytest.mark.asyncio
async def test_cancel_waits_for_remote_start_then_stops_and_cleans(tmp_path: Path) -> None:
    backend = DelayedStartBackend()
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "db.sqlite", poll_interval_s=0.01),
        backend, Secrets(),
    )
    agent = AgentDefinition[Input, Output](
        id="agent", engine="codex", model="model",
        input_model=Input, output_model=Output,
        quota=AgentQuota(timeout_ms=60_000),
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
    )
    engine.register_engine(CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="1.0",
        secret_env=("CODEX_API_KEY",),
    )))
    engine.register_model(ModelDefinition(
        id="model", provider="codex", options={"model": "fixture/model"},
    ))
    engine.register_agent(agent)

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.agent("agent", agent, ctx.input)

    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="race", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Input, output_model=Output, handler=handler,
    ))
    await engine.start()
    try:
        sub = await engine.submit_workflow("race", {"source": "slow"})
        await asyncio.wait_for(backend.began.wait(), 3)
        snap = engine.ledger.get_submission("race", sub)
        assert isinstance(snap, SubmissionSnapshot)
        run_id = snap.admission.workflow_run_id
        assert run_id is not None
        cancelling = asyncio.create_task(engine.cancel_run(run_id))
        await asyncio.sleep(0.05)
        # If cancellation deletes a resource before backend.start settles,
        # the late-started container is orphaned and can still run.
        assert not cancelling.done()
        assert backend.calls == ["start-enter"]
        backend.release.set()
        assert await asyncio.wait_for(cancelling, 3) == "cancelled"
        assert backend.calls == ["start-enter", "start-done", "stop", "cleanup"]
        assert backend.active == set()
        assert engine.ledger.get_run(run_id).status == "cancelled"  # type: ignore[union-attr]
        row = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT status FROM wf_imperative_attempts WHERE run_id=?", (run_id,),
        ).fetchone()
        assert row is not None and row["status"] == "discarded"
    finally:
        backend.release.set()
        await engine.stop()
