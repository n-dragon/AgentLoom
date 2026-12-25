"""Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement: a contract_invalid retry tells the next attempt what to fix, without values."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Awaitable, Callable, cast

import pytest

from agentengine import AgentQuota, WorkflowQuota
from agentengine import AgentDefinition, StrictModel, WorkflowContext, WorkflowDefinition
from agentengine.agent.application.boundary import MAX_DIAGNOSTICS, ContractViolation, invoke_agent
from agentengine import AgentRequest, ModelDefinition
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, EngineContext, WorkerRequest
from agentengine.agent.application.execution import IsolatedAgentRunner
from agentengine.agent.domain.observations import AttemptObservations
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.agent.infrastructure.worker import _prompt
from agentengine.workflow.application.runtime import DurableSteps, StepError, execute_workflow_run


class Input(StrictModel):
    n: int


class Item(StrictModel):
    label: str


class Output(StrictModel):
    value: int
    items: list[Item]


AGENT = AgentDefinition[Input, Output](
    id="reviewer", engine="codex", input_model=Input,
    output_model=Output, quota=AgentQuota(timeout_ms=1000),
)


class Fixed:
    def __init__(self, raw: object) -> None:
        self.raw = raw
        self.requests: list[AgentRequest] = []

    async def execute(self, request: AgentRequest) -> object:
        self.requests.append(request)
        return self.raw


async def _violation(raw: object) -> ContractViolation:
    with pytest.raises(ContractViolation) as caught:
        await invoke_agent(AGENT, Fixed(raw), Input(n=1), run_id="r", attempt_id="a")
    return caught.value


@pytest.mark.asyncio
async def test_schema_diagnostics_are_pointer_and_type_only() -> None:
    raw = json.dumps({"value": "leaked-secret", "items": [{"label": 7}], "extra": "leaked-too"})
    failure = await _violation(raw)
    assert failure.reason == "contract_invalid"
    assert failure.diagnostics == (
        "/extra: extra_forbidden", "/items/0/label: string_type", "/value: int_type",
    )
    assert "leaked" not in " ".join(failure.diagnostics)
    assert str(failure) == "contract_invalid"


@pytest.mark.asyncio
async def test_invalid_json_and_non_finite_numbers_are_classified() -> None:
    assert (await _violation("```json\n{}```")).diagnostics == ("/: invalid_json",)
    assert (await _violation('{"value": NaN, "items": []}')).diagnostics == ("/: non_finite_number",)
    missing = await _violation({"items": []})
    assert missing.diagnostics == ("/value: missing",)


@pytest.mark.asyncio
async def test_diagnostics_are_bounded() -> None:
    failure = await _violation({"value": 1, "items": [{"label": i} for i in range(30)]})
    assert len(failure.diagnostics) == MAX_DIAGNOSTICS + 1
    assert failure.diagnostics[-1] == f"... {30 - MAX_DIAGNOSTICS} more"


@pytest.mark.asyncio
async def test_first_attempt_request_carries_no_diagnostics() -> None:
    transport = Fixed({"value": 1, "items": []})
    await invoke_agent(AGENT, transport, Input(n=1), run_id="r", attempt_id="a")
    assert transport.requests[0].validation_errors == ()


def _engine_request(errors: tuple[str, ...]) -> tuple[str, WorkerRequest]:
    engine = CLIEngine(EngineConfig(id="cursor", provider="cursor", expected_version="1"))
    command = engine.command(EngineContext(
        run_id="run", attempt_id="attempt", input_payload={},
        output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="cursor", options={"model": "vendor/model"}),
        validation_errors=errors,
    ))
    return command[3], WorkerRequest.model_validate_json(command[3], strict=True)


def test_worker_prompt_includes_diagnostics_only_on_retry() -> None:
    encoded, first = _engine_request(())
    # Omitted when empty: older worker images (strict, no such field) still accept it.
    assert "validation_errors" not in json.loads(encoded)
    assert "validationErrors" not in json.loads(_prompt(first))

    _, retry = _engine_request(("/value: int_type",))
    prompt = json.loads(_prompt(retry))
    assert prompt["validationErrors"] == ["/value: int_type"]
    assert "retryInstruction" in prompt


class FlakyRunner:
    """First attempt returns an invalid output, second a valid one."""

    def __init__(self) -> None:
        self.hints: list[tuple[str, ...]] = []

    async def invoke(
        self, definition: AgentDefinition[Input, Output], payload: Input,
        *, run_id: str, attempt_id: str, recover: bool = False,
        validation_errors: tuple[str, ...] = (), environment: object = None,
        prior_attempt_outcomes: object = None,
    ) -> Output:
        self.hints.append(validation_errors)
        raw: object = {"value": "x", "items": []} if len(self.hints) == 1 else {"value": 2, "items": []}
        return await invoke_agent(definition, Fixed(raw), payload, run_id=run_id, attempt_id=attempt_id)

    async def observations(self, attempt_id: str) -> AttemptObservations:
        return AttemptObservations(status="unavailable")

    async def cleanup(self, attempt_id: str) -> None:
        return None


@pytest.mark.asyncio
async def test_retry_receives_previous_attempt_diagnostics_never_journaled(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.agent("review", AGENT, ctx.input, max_attempts=2)

    definition = WorkflowDefinition(
        id="W", version="1", quota=WorkflowQuota(timeout_ms=90_000), input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], handler),
    )
    runner = FlakyRunner()
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        ledger.record_submission("W", {"n": 4})
        admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 90_000))
        run_id = cast(str, admitted.workflow_run_id)
        result = await execute_workflow_run(
            ledger, run_id, definition, agent_runner=cast(IsolatedAgentRunner, runner),
        )
        assert result.value == 2
        assert runner.hints == [(), ("/value: int_type",)]
        assert DurableSteps(ledger, run_id).snapshots()[0].attempts == ("failed", "committed")
        dump = "\n".join(ledger._db.iterdump())
        assert "int_type" not in dump


@pytest.mark.asyncio
async def test_exhausted_budget_still_fails_with_public_reason_only(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.agent("review", AGENT, ctx.input, max_attempts=1)

    definition = WorkflowDefinition(
        id="W", version="1", quota=WorkflowQuota(timeout_ms=90_000), input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], handler),
    )
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        ledger.record_submission("W", {"n": 4})
        admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("W", 90_000))
        with pytest.raises(StepError, match="contract_invalid") as error:
            await execute_workflow_run(
                ledger, cast(str, admitted.workflow_run_id), definition,
                agent_runner=cast(IsolatedAgentRunner, FlakyRunner()),
            )
        assert "int_type" not in str(error.value)
