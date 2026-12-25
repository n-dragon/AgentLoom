"""Budget du run : usage rapporté par chaque tentative, plafond cumulé du run."""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Awaitable, Callable, Literal, cast

import pytest

from agentengine import (
    AgentDefinition, AgentQuota, AttemptObservations, AttemptUsage, IsolatedAgentRunner, StrictModel,
    WorkflowContext, WorkflowDefinition, WorkflowQuota, parse_observations,
)
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, WorkerRequest
from agentengine.agent.infrastructure import worker
from agentengine.agent.infrastructure.worker import _usage, run_worker
from agentengine.workflow.application.runtime import DurableSteps, StepError, execute_workflow_run
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.infrastructure.reports import build_workflow_runs_report


def _lines(*events: dict[str, object]) -> bytes:
    return "\n".join(json.dumps(event) for event in events).encode()


def test_usage_is_read_from_each_engine_report() -> None:
    claude = _lines(
        {"type": "assistant"},
        {"type": "result", "total_cost_usd": 0.25, "usage": {
            "input_tokens": 10, "cache_creation_input_tokens": 5, "cache_read_input_tokens": 100,
            "output_tokens": 7}},
    )
    assert _usage("claude-code", claude) == {"inputTokens": 115, "outputTokens": 7, "costUsd": 0.25}
    codex = _lines(
        {"type": "turn.completed", "usage": {"input_tokens": 80, "cached_input_tokens": 60, "output_tokens": 9}},
        {"type": "turn.completed", "usage": {"input_tokens": 20, "cached_input_tokens": 0, "output_tokens": 1}},
    )
    assert _usage("codex", codex) == {"inputTokens": 100, "outputTokens": 10}
    opencode = _lines(
        {"type": "step_finish", "part": {"cost": 0.5, "tokens": {
            "input": 3, "output": 4, "reasoning": 1, "cache": {"read": 10, "write": 2}}}},
        {"type": "step_finish", "part": {"cost": 0, "tokens": {"input": 1, "output": 1}}},
    )
    assert _usage("opencode", opencode) == {"inputTokens": 16, "outputTokens": 6, "costUsd": 0.5}


@pytest.mark.parametrize(("provider", "raw"), [
    ("claude-code", _lines({"type": "result", "total_cost_usd": True, "usage": {"output_tokens": 1}})),
    ("claude-code", _lines({"type": "result", "total_cost_usd": 1.0, "usage": {"output_tokens": -1}})),
    ("claude-code", _lines({"type": "result", "total_cost_usd": 1.0, "usage": {"output_tokens": 1}})),
    ("codex", _lines({"type": "turn.completed"})),
    ("opencode", _lines({"type": "step_finish", "part": {"cost": 1.0, "tokens": {"input": "3", "output": 1}}})),
    ("cursor", _lines({"type": "result", "total_cost_usd": 1.0, "usage": {"output_tokens": 1}})),
    ("claude-code", b"\xff\xfe"),
])
def test_malformed_or_missing_usage_is_unknown_never_guessed(provider: str, raw: bytes) -> None:
    assert _usage(provider, raw) is None


def test_engines_declare_what_they_measure() -> None:
    def measures(provider: Literal["cursor", "opencode", "claude-code", "codex"]) -> frozenset[str]:
        config = EngineConfig(id=provider, provider=provider, expected_version="1", secret_env=("KEY",))
        return CLIEngine(config).usage_measures
    assert measures("claude-code") == {"tokens", "cost"}
    assert measures("opencode") == {"tokens", "cost"}
    assert measures("codex") == {"tokens"}
    assert measures("cursor") == frozenset()


def test_worker_publishes_usage_in_the_session_observation(tmp_path: Path) -> None:
    executable = tmp_path / "claude"
    result = {"type": "result", "subtype": "success", "is_error": False, "result": "{}",
              "total_cost_usd": 0.1, "usage": {"input_tokens": 2, "output_tokens": 3}}
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n"
        f"else:\n print({json.dumps(result)!r})\n"
    )
    executable.chmod(0o700)
    request = WorkerRequest(
        provider="claude-code", executable=str(executable), expected_version="1.2.3",
        model="m", run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
    )
    run_worker(request, tmp_path / "result.json", tmp_path / "events")
    observed = parse_observations((tmp_path / "events").read_text())
    assert observed.status == "complete"
    assert observed.usage == AttemptUsage(input_tokens=2, output_tokens=3, cost_usd=0.1)


def test_cancelled_attempt_still_reports_what_it_consumed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    executable = tmp_path / "opencode"
    step = {"type": "step_finish", "part": {"reason": "tool-calls", "cost": 0.3,
                                            "tokens": {"input": 5, "output": 2}}}
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys, time\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n"
        f"else:\n print({json.dumps(step)!r}, flush=True)\n time.sleep(30)\n"
    )
    executable.chmod(0o700)
    request = WorkerRequest(
        provider="opencode", executable=str(executable), expected_version="1.2.3",
        model="p/m", run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
    )
    monkeypatch.setattr(worker, "_CANCELLED", False)
    events = tmp_path / "events"

    def cancel_once_streamed() -> None:  # what SIGTERM does (`_stop`), once the step was streamed
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            child = worker._CHILD
            if child is not None and "--version" not in cast(tuple[str, ...], child.args):
                break
            time.sleep(0.02)
        time.sleep(0.5)  # the CLI prints its step before sleeping
        worker._stop(15, None)

    thread = threading.Thread(target=cancel_once_streamed)
    thread.start()
    run_worker(request, tmp_path / "result.json", events)
    thread.join()
    assert not (tmp_path / "result.json").exists()  # cancelled: no late result
    assert parse_observations(events.read_text()).usage == AttemptUsage(
        input_tokens=5, output_tokens=2, cost_usd=0.3,
    )


def test_session_usage_with_unknown_key_is_invalid() -> None:
    line = json.dumps({"v": 1, "kind": "session", "durationMs": 1, "at": 1, "usage": {"prompt": "x"}})
    assert parse_observations(line).status == "invalid"
    assert parse_observations(line).usage is None


class In(StrictModel):
    n: int


class Out(StrictModel):
    n: int


AGENT = AgentDefinition[In, Out](
    id="a", engine="claude", input_model=In, output_model=Out, quota=AgentQuota(timeout_ms=1000),
)


class Runner:
    """Each attempt reports `usage`; `measures` is what its engine declares."""

    def __init__(self, usage: AttemptUsage, measures: frozenset[str] = frozenset({"tokens", "cost"})) -> None:
        self.usage = usage
        self.measures = measures
        self.invoked = 0

    def usage_measures(self, engine: str) -> frozenset[str]:
        return self.measures

    async def invoke(self, definition: AgentDefinition[In, Out], payload: In, **_: object) -> Out:
        self.invoked += 1
        return Out(n=payload.n)

    async def observations(self, attempt_id: str) -> AttemptObservations:
        return AttemptObservations(status="complete", usage=self.usage)

    async def cleanup(self, attempt_id: str) -> None:
        return None


async def _run(tmp_path: Path, quota: WorkflowQuota, runner: Runner) -> tuple[list[str], tuple[str, ...]]:
    seen: list[str] = []

    async def handler(ctx: WorkflowContext[In]) -> Out:
        for key in ("first", "second", "third"):
            try:
                await ctx.step.agent(key, AGENT, ctx.input)
                seen.append(f"{key}:ok")
            except StepError as error:  # the handler decides: here, carry on
                seen.append(f"{key}:{error.reason}")
        return Out(n=ctx.input.n)

    definition = WorkflowDefinition[In, Out](
        id="W", version="1", quota=quota, input_model=In, output_model=Out,
        handler=cast(Callable[[WorkflowContext[In]], Awaitable[Out]], handler),
    )
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        ledger.record_submission("W", {"n": 1})
        admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", quota.timeout_ms))
        run_id = cast(str, admitted.workflow_run_id)
        await execute_workflow_run(ledger, run_id, definition, cast(IsolatedAgentRunner, runner))
        reasons = tuple(step.failure_reason or step.status for step in DurableSteps(ledger, run_id).snapshots())
    return seen, reasons


@pytest.mark.asyncio
async def test_no_new_attempt_once_the_run_budget_is_reached(tmp_path: Path) -> None:
    runner = Runner(AttemptUsage(input_tokens=60, output_tokens=0, cost_usd=0.4))
    seen, reasons = await _run(tmp_path, WorkflowQuota(timeout_ms=60_000, max_cost_usd=0.5), runner)
    # 0.4 spent: the second attempt starts (the cap is not reached) and overshoots to 0.8.
    assert seen == ["first:ok", "second:ok", "third:run_budget_exceeded"]
    assert runner.invoked == 2
    assert reasons[2] == "run_budget_exceeded"
    report = build_workflow_runs_report(tmp_path / "db.sqlite")
    assert report.runs[0].usage == AttemptUsage(input_tokens=120, output_tokens=0, cost_usd=0.8)
    data = json.loads(json.dumps(report.as_json_data()))
    assert data["runs"][0]["usage"] == {"input_tokens": 120, "output_tokens": 0, "cost_usd": 0.8}


@pytest.mark.asyncio
async def test_token_cap_counts_input_and_output(tmp_path: Path) -> None:
    runner = Runner(AttemptUsage(input_tokens=60, output_tokens=40))
    seen, _ = await _run(tmp_path, WorkflowQuota(timeout_ms=60_000, max_tokens=100), runner)
    assert seen == ["first:ok", "second:run_budget_exceeded", "third:run_budget_exceeded"]


@pytest.mark.asyncio
async def test_budget_needs_an_engine_that_measures_it(tmp_path: Path) -> None:
    runner = Runner(AttemptUsage(input_tokens=1), measures=frozenset({"tokens"}))
    seen, _ = await _run(tmp_path, WorkflowQuota(timeout_ms=60_000, max_cost_usd=1.0), runner)
    assert seen == [f"{key}:run_budget_unmeasurable" for key in ("first", "second", "third")]
    assert runner.invoked == 0


@pytest.mark.asyncio
async def test_unreported_usage_counts_zero_and_no_cap_means_no_check(tmp_path: Path) -> None:
    runner = Runner(AttemptUsage())
    seen, _ = await _run(tmp_path, WorkflowQuota(timeout_ms=60_000, max_tokens=1), runner)
    assert seen == ["first:ok", "second:ok", "third:ok"]
    free = Runner(AttemptUsage(input_tokens=10**9), measures=frozenset())
    (tmp_path / "free").mkdir()
    seen, _ = await _run(tmp_path / "free", WorkflowQuota(timeout_ms=60_000), free)
    assert seen == ["first:ok", "second:ok", "third:ok"]


def test_workflow_quota_is_bounded() -> None:
    for bad in ({"timeout_ms": 0}, {"timeout_ms": 1, "max_tokens": 0},
                {"timeout_ms": 1, "max_cost_usd": 0}, {"timeout_ms": 1, "max_cost_usd": float("inf")}):
        with pytest.raises(ValueError):
            WorkflowQuota.model_validate(bad)
