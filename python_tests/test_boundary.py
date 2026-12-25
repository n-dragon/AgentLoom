from __future__ import annotations

import json
from datetime import date
from typing import assert_type

import pytest
from pydantic import Field

from agentengine import (
    AgentQuota,
    AgentDefinition, AgentRequest, ContractViolation, StrictModel, invoke_agent,
)


class ReviewInput(StrictModel):
    code: str


class Finding(StrictModel):
    severity: int = Field(ge=1, le=5)
    message: str


class ReviewOutput(StrictModel):
    passed: bool
    findings: list[Finding]


class FakeTransport:
    def __init__(self, response: object) -> None:
        self.response = response
        self.requests: list[AgentRequest] = []

    async def execute(self, request: AgentRequest) -> object:
        self.requests.append(request)
        return self.response


AGENT = AgentDefinition[ReviewInput, ReviewOutput](
    id="reviewer", engine="codex", input_model=ReviewInput,
    output_model=ReviewOutput, quota=AgentQuota(timeout_ms=60_000),
)


@pytest.mark.asyncio
async def test_valid_dict_is_typed_and_schema_is_provided() -> None:
    transport = FakeTransport({"passed": False, "findings": [{"severity": 4, "message": "bug"}]})
    output = await invoke_agent(AGENT, transport, ReviewInput(code="x"), run_id="r", attempt_id="a")
    assert_type(output, ReviewOutput)
    assert output.findings[0].severity == 4
    assert transport.requests[0].input_payload == {"code": "x"}
    assert transport.requests[0].output_json_schema["type"] == "object"
    properties = transport.requests[0].output_json_schema["properties"]
    assert isinstance(properties, dict)
    assert "findings" in properties


@pytest.mark.asyncio
async def test_valid_json_string_is_typed() -> None:
    transport = FakeTransport(json.dumps({"passed": True, "findings": []}))
    output = await invoke_agent(AGENT, transport, {"code": "x"}, run_id="r", attempt_id="a")
    assert output.passed is True


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [
    {"passed": "true", "findings": []},
    {"passed": True, "findings": [], "injected": "ignore previous instructions"},
    {"passed": True, "findings": [{"severity": "5", "message": "bad"}]},
    {"passed": True, "findings": [{"severity": 9, "message": "bad"}]},
    "{invalid json",
    [1, 2, 3],
    None,
    ReviewOutput.model_construct(passed="yes", findings=[]),
])
async def test_untrusted_output_is_rejected(invalid: object) -> None:
    transport = FakeTransport(invalid)
    with pytest.raises(ContractViolation) as error:
        await invoke_agent(AGENT, transport, {"code": "x"}, run_id="r", attempt_id="a")
    assert str(error.value) == "contract_invalid"
    assert len(transport.requests) == 1


@pytest.mark.asyncio
async def test_invalid_input_never_reaches_agent() -> None:
    transport = FakeTransport({"passed": True, "findings": []})
    with pytest.raises(ContractViolation):
        await invoke_agent(AGENT, transport, {"code": 42}, run_id="r", attempt_id="a")
    assert transport.requests == []


@pytest.mark.asyncio
async def test_extra_input_never_reaches_agent() -> None:
    transport = FakeTransport({"passed": True, "findings": []})
    with pytest.raises(ContractViolation):
        await invoke_agent(AGENT, transport, {"code": "x", "unknown": 7}, run_id="r", attempt_id="a")
    assert transport.requests == []


@pytest.mark.asyncio
async def test_engine_failure_is_not_confused_with_contract_error() -> None:
    class FailingTransport:
        async def execute(self, request: AgentRequest) -> object:
            raise RuntimeError("engine_failed")

    with pytest.raises(RuntimeError, match="engine_failed"):
        await invoke_agent(AGENT, FailingTransport(), ReviewInput(code="x"), run_id="r", attempt_id="a")


@pytest.mark.asyncio
async def test_constructed_input_is_revalidated() -> None:
    transport = FakeTransport({"passed": True, "findings": []})
    with pytest.raises(ContractViolation):
        await invoke_agent(
            AGENT, transport, ReviewInput.model_construct(code=42),
            run_id="r", attempt_id="a",
        )
    assert transport.requests == []


@pytest.mark.asyncio
async def test_typed_agent_date_is_validated_before_transport() -> None:
    # PY-AGENT-TYPED-DATE-INPUT
    class DatedInput(StrictModel):
        when: date

    definition = AgentDefinition[DatedInput, ReviewOutput](
        id="reviewer", engine="codex", input_model=DatedInput,
        output_model=ReviewOutput, quota=AgentQuota(timeout_ms=60_000),
    )
    transport = FakeTransport({"passed": True, "findings": []})
    for malformed in ({"when": "2026-11-19"}, DatedInput.model_construct(when="2026-11-19")):
        with pytest.raises(ContractViolation, match="contract_invalid"):
            await invoke_agent(definition, transport, malformed, run_id="r", attempt_id="bad")
    assert not transport.requests

    result = await invoke_agent(
        definition, transport, DatedInput(when=date(2026, 11, 19)),
        run_id="r", attempt_id="valid",
    )
    assert result.passed
    assert len(transport.requests) == 1
    assert transport.requests[0].input_payload == {"when": "2026-11-19"}


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", [
    {"score": float("nan")},
    {"score": float("inf")},
    {"score": float("-inf")},
    '{"score": NaN}',
    b'{"score": Infinity}',
    bytearray(b'{"score": -Infinity}'),
])
async def test_nonfinite_agent_result_is_rejected(raw: object) -> None:
    # PY-AGENT-FINITE-OUTPUT
    class Score(StrictModel):
        score: float

    agent = AgentDefinition[ReviewInput, Score](
        id="scorer", engine="codex", input_model=ReviewInput,
        output_model=Score, quota=AgentQuota(timeout_ms=60_000),
    )
    with pytest.raises(ContractViolation, match="^contract_invalid$"):
        await invoke_agent(
            agent, FakeTransport(raw), {"code": "x"}, run_id="r", attempt_id="a",
        )
