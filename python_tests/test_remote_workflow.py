"""Durable isolated agent steps: no double-start, Pydantic validation, unknown outcomes."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Awaitable, Callable, cast

import pytest

from agentengine import (
    WorkflowQuota,
    AgentDefinition, ModelDefinition, AgentQuota, SecretRef, StrictModel,
    WorkflowContext, WorkflowDefinition,
)
from agentengine.agent.infrastructure.backends import AttemptNotStartedError, AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig
from agentengine.agent.application.execution import IsolatedAgentRunner
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.infrastructure.reports import build_workflow_runs_report, render_workflow_runs_html
from agentengine.workflow.application.runtime import DurableSteps, StepError, execute_workflow_run


class Request(StrictModel):
    message: str


class Response(StrictModel):
    approved: bool


@dataclass
class Backend:
    launches: list[StartAttempt] = field(default_factory=list)
    cleaned: list[str] = field(default_factory=list)
    crash_on_result: bool = False
    fail_start: bool = False
    invalid_first: bool = False
    first_technical_code: int = 0
    refuse_starts: int = 0
    failed_exit: bool = False  # the worker process exited non-zero after writing its result

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.launches.append(request)
        if self.refuse_starts:
            self.refuse_starts -= 1
            raise AttemptNotStartedError("backend_start_refused")
        if self.fail_start:
            raise RuntimeError("connection dropped after pod start")
        return ExecutionInstance("pod-id", request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        return AttemptStatus(attempt_id, "failed" if self.failed_exit else "completed")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        if self.crash_on_result:
            raise KeyboardInterrupt("simulated orchestrator crash")
        run_id = self.launches[0].run_id
        payload: object = {"approved": True}
        if self.invalid_first and attempt_id == self.launches[0].attempt_id:
            payload = {"approved": "yes"}
        first = attempt_id == self.launches[0].attempt_id
        code = self.first_technical_code if first else 0
        return BackendResult(run_id, attempt_id, payload if code == 0 else None, code)

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        self.cleaned.append(attempt_id)


class Secrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        return "not_on_argv_secret"


def _ports(
    backend: Backend, *, retry: int = 1, resolver: Secrets | None = None,
) -> tuple[IsolatedAgentRunner, AgentDefinition[Request, Response]]:
    runner = IsolatedAgentRunner(
        backend, {"codex": CLIEngine(EngineConfig(
            id="codex", provider="codex", expected_version="fake-1",
            secret_env=("CODEX_API_KEY",),
        ))},
        {
            "m": ModelDefinition(id="m", provider="codex", options={"model": "model-x"}),
            "backup": ModelDefinition(id="backup", provider="codex", options={"model": "model-y"}),
            "other": ModelDefinition(id="other", provider="cursor", options={"model": "model-z"}),
        },
        resolver, poll_interval_s=0.01, result_recovery_s=0.05,
    )
    agent = AgentDefinition[Request, Response](
        id="review", engine="codex", model="m", input_model=Request,
        output_model=Response, quota=AgentQuota(timeout_ms=60_000, max_attempts=retry),
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
    )
    return runner, agent


def _workflow(agent: AgentDefinition[Request, Response]) -> WorkflowDefinition[Request, Response]:
    async def handler(ctx: WorkflowContext[Request]) -> Response:
        return await ctx.step.agent("review", agent, ctx.input)
    return WorkflowDefinition[Request, Response](
        id="wf", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Request, output_model=Response, handler=handler,
    )


def _run(ledger: WorkflowLedger) -> str:
    ledger.record_submission("wf", {"message": "hi"})
    receipt = ledger.resolve(ledger.due()[0], AdmittableWorkflow("wf", 60_000))
    assert receipt.workflow_run_id is not None
    return receipt.workflow_run_id


@pytest.mark.asyncio
async def test_agent_step_is_typed_committed_and_not_reexecuted(tmp_path: Path) -> None:
    backend = Backend()
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        answer = await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert answer.approved
        assert len(backend.launches) == 1 and len(backend.cleaned) == 1
        assert "not_on_argv_secret" not in " ".join(backend.launches[0].argv)
        again = await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert again == answer
        assert len(backend.launches) == 1
        snapshots = DurableSteps(ledger, rid).snapshots()
        assert snapshots[0].kind == "agent"
        assert snapshots[0].attempts == ("committed",)


@pytest.mark.asyncio
async def test_crash_after_remote_start_reattaches_same_attempt_id(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    backend = Backend(crash_on_result=True)
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(path) as ledger:
        rid = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("running",)
    backend.crash_on_result = False
    with WorkflowLedger(path) as resumed:
        outcome = await execute_workflow_run(resumed, rid, _workflow(agent), runner)
        assert outcome.approved
        assert len(backend.launches) == 1
        assert backend.cleaned == [backend.launches[0].attempt_id]
        assert DurableSteps(resumed, rid).snapshots()[0].attempts == ("committed",)


@pytest.mark.asyncio
async def test_invalid_output_retries_with_new_attempt(tmp_path: Path) -> None:
    backend = Backend(invalid_first=True)
    runner, agent = _ports(backend, retry=2, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        outcome = await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert outcome.approved
        assert len(backend.launches) == 2
        assert backend.launches[0].attempt_id != backend.launches[1].attempt_id
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("failed", "committed")


@pytest.mark.asyncio
async def test_unknown_remote_start_is_indeterminate_not_duplicated(tmp_path: Path) -> None:
    backend = Backend(fail_start=True)
    runner, agent = _ports(backend, retry=2, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="step_outcome_unknown"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert len(backend.launches) == 1
        assert ledger.get_run(rid).status == "indeterminate"  # type: ignore[union-attr]
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("unknown",)


@pytest.mark.asyncio
async def test_refused_start_is_a_certain_failure_and_is_retried(tmp_path: Path) -> None:
    # Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain: a Pod refused by a quota never ran; the step retries, never indeterminate.
    backend = Backend(refuse_starts=1)
    runner, agent = _ports(backend, retry=2, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        assert (await execute_workflow_run(ledger, rid, _workflow(agent), runner)).approved
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("failed", "committed")
    assert len(backend.launches) == 2
    assert backend.cleaned == [backend.launches[1].attempt_id]  # nothing to clean for the refused one


@pytest.mark.asyncio
async def test_refused_start_exhausting_the_budget_fails_the_step_with_a_typed_reason(
    tmp_path: Path,
) -> None:
    backend = Backend(refuse_starts=2)
    runner, agent = _ports(backend, retry=2, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="backend_start_refused"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        step = DurableSteps(ledger, rid).snapshots()[0]
        assert (step.status, step.failure_reason, step.attempts) == (
            "failed", "backend_start_refused", ("failed", "failed"))
        assert ledger.get_run(rid).status != "indeterminate"  # type: ignore[union-attr]
    assert backend.cleaned == []


@pytest.mark.asyncio
async def test_missing_secret_is_failed_without_start_or_cleanup(tmp_path: Path) -> None:
    backend = Backend()
    runner, agent = _ports(backend)
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="secret_resolve_failed"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        assert backend.launches == []
        assert backend.cleaned == []
        assert DurableSteps(ledger, rid).snapshots()[0].attempts == ("failed",)


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [27, 28])
async def test_provider_failure_never_switches_model_or_engine(tmp_path: Path, code: int) -> None:
    """Supprimer le repli sur quota (fallback_models, fallbacks, AgentFallback): no fallback on quota; the step fails with the agent's own model."""
    backend = Backend(first_technical_code=code)
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="engine_failed"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        step = DurableSteps(ledger, rid).snapshots()[0]
        assert step.attempts == ("failed",)
        assert step.attempt_diagnostics[0].technical_exit_code == code
        assert step.attempt_diagnostics[0].model_id == "m"
        assert step.attempt_diagnostics[0].model_fallback is False
    assert [json.loads(item.argv[3])["model"] for item in backend.launches] == ["model-x"]


@pytest.mark.asyncio
async def test_request_refused_by_the_worker_is_a_certain_engine_failure_with_code_31(tmp_path: Path) -> None:
    """Image of another version: the worker exits 1 after publishing code 31; the step fails, never indeterminate."""
    backend = Backend(first_technical_code=31, failed_exit=True)
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="engine_failed"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        step = DurableSteps(ledger, rid).snapshots()[0]
        assert (step.status, step.attempts) == ("failed", ("failed",))
        assert step.attempt_diagnostics[0].technical_exit_code == 31
        assert ledger.get_run(rid).status != "indeterminate"  # type: ignore[union-attr]


def test_agent_definition_has_no_fallback_fields() -> None:
    _, agent = _ports(Backend())
    for removed in ("fallback_models", "fallbacks"):
        with pytest.raises(TypeError):
            replace(agent, **{removed: ()})  # type: ignore[arg-type]


def test_agent_quota_groups_timeout_and_attempts() -> None:
    """one quota per agent; the former flat fields are gone, values are bounded."""
    _, agent = _ports(Backend(), retry=2)
    assert agent.quota == AgentQuota(timeout_ms=60_000, max_attempts=2)
    assert AgentQuota(timeout_ms=1).max_attempts == 1
    for removed in ("run_timeout_ms", "retry"):
        with pytest.raises(TypeError):
            replace(agent, **{removed: 1})  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        replace(agent, quota={"timeout_ms": 1})  # type: ignore[arg-type]
    for bad in ({"timeout_ms": 0}, {"timeout_ms": 1, "max_attempts": 0}, {"timeout_ms": 1, "backoff_ms": 5}):
        with pytest.raises(ValueError):
            AgentQuota.model_validate(bad)


@pytest.mark.asyncio
async def test_step_journaled_with_a_fallback_plan_is_not_resumed(tmp_path: Path) -> None:
    """A run started before v7 with a pinned fallback plan diverges; history stays readable."""
    path = tmp_path / "db.sqlite"
    backend = Backend(crash_on_result=True)
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(path) as ledger:
        rid = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        with ledger._transaction():
            ledger._db.execute("UPDATE wf_imperative_steps SET model_plan=?", (json.dumps(["m", "backup"]),))
            ledger._db.execute("UPDATE wf_imperative_attempts SET model_id='backup',model_fallback=1")
    backend.crash_on_result = False
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
    assert len(backend.launches) == 1
    assert "backup (fallback)" in render_workflow_runs_html(build_workflow_runs_report(path))


@pytest.mark.asyncio
async def test_fallback_plan_refuses_the_whole_run_before_any_branch_resumes(tmp_path: Path) -> None:
    """supprimer le repli sur quota review: a parallel branch must not run a new effect before the divergence."""
    path = tmp_path / "db.sqlite"
    backend = Backend(crash_on_result=True)
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(path) as ledger:
        rid = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)
        with ledger._transaction():
            ledger._db.execute("UPDATE wf_imperative_steps SET model_plan=?", (json.dumps(["m", "backup"]),))
    effects: list[str] = []

    async def effect(value: Request) -> Response:
        effects.append(value.message)
        return Response(approved=True)

    async def handler(ctx: WorkflowContext[Request]) -> Response:
        effects.append("handler")
        fresh, reviewed = await asyncio.gather(
            ctx.step.code("fresh", ctx.input, effect, output_model=Response),
            ctx.step.agent("review", agent, ctx.input),
        )
        return reviewed
    parallel = WorkflowDefinition[Request, Response](
        id="wf", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Request, output_model=Response, handler=handler,
    )
    backend.crash_on_result = False
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, rid, parallel, runner)
        assert ledger.get_run(rid).status == "failed"  # type: ignore[union-attr]
    assert effects == [] and len(backend.launches) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [27, 28])
async def test_provider_failure_code_survives_reopening_the_workflow_journal(tmp_path: Path, code: int) -> None:
    path = tmp_path / "db.sqlite"
    runner, agent = _ports(Backend(first_technical_code=code), resolver=Secrets())
    with WorkflowLedger(path) as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="engine_failed"):
            await execute_workflow_run(ledger, rid, _workflow(agent), runner)

    with WorkflowLedger(path) as reopened:
        step = DurableSteps(reopened, rid).snapshots()[0]
        assert step.attempt_diagnostics[0].technical_exit_code == code
    report = build_workflow_runs_report(path)
    assert report.runs[0].steps[0].attempt_diagnostics == step.attempt_diagnostics
    assert f"code {code}" in render_workflow_runs_html(report)


@pytest.mark.asyncio
async def test_invalid_engine_options_fail_without_starting(tmp_path: Path) -> None:
    # An engine configuration error is a definition error, never an ambiguous start.
    backend = Backend()
    runner, agent = _ports(backend, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run(ledger)
        with pytest.raises(StepError, match="step_failed|definition_unavailable"):
            await execute_workflow_run(
                ledger, rid, _workflow(replace(agent, engine_options={"allowedTools": ["Read"]})), runner)
        assert DurableSteps(ledger, rid).snapshots()[0].status == "failed"
    assert backend.launches == []


def _run_with(ledger: WorkflowLedger, message: str) -> str:
    ledger.record_submission("wf", {"message": message})
    receipt = ledger.resolve(ledger.due()[0], AdmittableWorkflow("wf", 60_000))
    assert receipt.workflow_run_id is not None
    return receipt.workflow_run_id


@pytest.mark.asyncio
@pytest.mark.parametrize(("message", "options", "cause"), [
    ("x" * 70_000, None, "engine_input_oversized"),
    ("hi", {"allowedTools": ["Read"]}, "engine_options_invalid"),
])
async def test_definition_failure_keeps_the_engine_cause_on_the_attempt(
    tmp_path: Path, message: str, options: dict[str, object] | None, cause: str,
) -> None:
    # definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…): the step contract stays `definition_unavailable`; the attempt, the step
    # snapshot and runs-report give the precise engine code, never a value.
    backend = Backend()
    runner, agent = _ports(backend, retry=2, resolver=Secrets())
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        rid = _run_with(ledger, message)
        with pytest.raises(StepError, match="definition_unavailable"):
            await execute_workflow_run(
                ledger, rid, _workflow(replace(agent, engine_options=options)), runner)
        step = DurableSteps(ledger, rid).snapshots()[0]
        assert step.failure_reason == "definition_unavailable"
        assert [d.failure_reason for d in step.attempt_diagnostics] == [cause, cause]
    assert backend.launches == [] and backend.cleaned == []
    report = build_workflow_runs_report(tmp_path / "db.sqlite", limit=5)
    line = report.runs[0].steps[0]
    assert line.failure_reason == "definition_unavailable"
    assert line.attempt_diagnostics[0].failure_reason == cause
    assert cause in render_workflow_runs_html(report)
