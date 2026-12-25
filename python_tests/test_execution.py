"""Backend-runner-to-Pydantic contract tests with an in-memory isolated backend."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Mapping, cast
from uuid import uuid4

import pytest

from agentengine import AgentDefinition, AgentQuota, ModelDefinition, SecretRef, StrictModel
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig
from agentengine.agent.application.execution import AgentExecutionError, IsolatedAgentRunner


class Input(StrictModel):
    question: str


class Output(StrictModel):
    approved: bool


@dataclass
class FakeBackend:
    launches: list[StartAttempt] = field(default_factory=list)
    cleans: list[str] = field(default_factory=list)
    polls: int = 0
    payload: object = field(default_factory=lambda: {"approved": True})

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.launches.append(request)
        return ExecutionInstance("pod-id", request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        self.polls += 1
        return AttemptStatus(attempt_id, "completed")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        return BackendResult("r", attempt_id, self.payload, 0)

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        return None

    async def cleanup(self, attempt_id: str) -> None:
        self.cleans.append(attempt_id)


class Secrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        assert ref.id == "CODEX_API_KEY" and agent_id == "reviewer" and run_id == "r"
        return "private_auth_token"


def _fixture(backend: FakeBackend, *, resolver: Secrets | None = None) -> tuple[
    IsolatedAgentRunner, AgentDefinition[Input, Output],
]:
    engine = CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="1.0",
        secret_env=("CODEX_API_KEY",),
    ))
    runner = IsolatedAgentRunner(
        backend, {"codex": engine},
        {"m": ModelDefinition(id="m", provider="codex", options={"model": "gpt-5"})},
        resolver, poll_interval_s=0.01, result_recovery_s=0.05,
    )
    agent = AgentDefinition[Input, Output](
        id="reviewer", engine="codex", input_model=Input,
        output_model=Output, quota=AgentQuota(timeout_ms=1000), model="m",
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
    )
    return runner, agent


@pytest.mark.asyncio
async def test_untrusted_backend_result_is_typed_after_pydantic_validation() -> None:
    backend = FakeBackend()
    runner, agent = _fixture(backend, resolver=Secrets())
    attempt = str(uuid4())
    answer = await runner.invoke(agent, Input(question="yes?"), run_id="r", attempt_id=attempt)
    assert isinstance(answer, Output)
    assert answer.approved is True
    assert len(backend.launches) == 1
    cmd = backend.launches[0]
    assert cmd.argv[:3] == ("python", "-m", "agentengine.agent.infrastructure.worker")
    assert cmd.environment == {"CODEX_API_KEY": "private_auth_token"}
    assert "private_auth_token" not in " ".join(cmd.argv)
    await runner.cleanup(attempt)
    assert backend.cleans == [attempt]


@pytest.mark.asyncio
async def test_recover_attaches_without_starting_new_attempt() -> None:
    backend = FakeBackend()
    runner, agent = _fixture(backend)
    attempt = str(uuid4())
    result = await runner.invoke(
        agent, Input(question="yes?"), run_id="r", attempt_id=attempt, recover=True,
    )
    assert result.approved and backend.polls > 0
    assert backend.launches == []


@pytest.mark.asyncio
async def test_missing_secret_fails_before_backend_start() -> None:
    backend = FakeBackend()
    runner, agent = _fixture(backend)
    with pytest.raises(AgentExecutionError, match="secret_resolve_failed"):
        await runner.invoke(agent, Input(question="hi"), run_id="r", attempt_id=str(uuid4()))
    assert backend.launches == []


@pytest.mark.asyncio
async def test_invalid_backend_result_never_becomes_typed() -> None:
    from agentengine.agent.application.boundary import ContractViolation
    backend = FakeBackend(payload={"approved": "true"})
    runner, agent = _fixture(backend, resolver=Secrets())
    with pytest.raises(ContractViolation, match="contract_invalid"):
        await runner.invoke(agent, Input(question="hi"), run_id="r", attempt_id=str(uuid4()))


@pytest.mark.asyncio
async def test_result_not_found_is_not_equivalent_to_safe_retry() -> None:
    class Missing(FakeBackend):
        async def get_result(self, attempt_id: str) -> BackendResult | None:
            return None

    backend = Missing()
    runner, agent = _fixture(backend)
    with pytest.raises(AgentExecutionError, match="result_unavailable"):
        await runner.invoke(
            agent, Input(question="hi"), run_id="r", attempt_id=str(uuid4()), recover=True,
        )
    assert backend.launches == []

@pytest.mark.asyncio
@pytest.mark.parametrize("recover", [False, True])
async def test_backend_json_date_is_validated_in_json_mode(recover: bool) -> None:
    # PY-ISOLATED-JSON-DATE
    class DateOutput(StrictModel):
        day: date

    backend = FakeBackend(payload={"day": "2026-11-19"})
    runner, original = _fixture(backend, resolver=Secrets())
    agent = AgentDefinition[Input, DateOutput](
        id=original.id, engine=original.engine, input_model=Input,
        output_model=DateOutput, quota=AgentQuota(timeout_ms=1000), model=original.model,
        allowed_secrets=original.allowed_secrets,
    )
    result = await runner.invoke(
        agent, Input(question="date?"), run_id="r", attempt_id=str(uuid4()), recover=recover,
    )
    assert result.day == date(2026, 11, 19)
    assert len(backend.launches) == (0 if recover else 1)


@dataclass
class SlowBackend(FakeBackend):
    """Reports ``running`` for ``running_polls`` polls, then completes."""

    running_polls: int = 0
    stops: list[str] = field(default_factory=list)
    stop_fails: bool = False

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        self.polls += 1
        return AttemptStatus(attempt_id, "running" if self.polls <= self.running_polls else "completed")

    async def stop(self, attempt_id: str, mode: str) -> None:
        if self.stop_fails:
            raise RuntimeError("unreachable")
        self.stops.append(attempt_id)


@pytest.mark.asyncio
async def test_running_attempt_outlives_result_recovery_window() -> None:
    # Regression: the 30 s result-recovery window used to bound the whole
    # attempt, so any real agent ended as result_unavailable (indeterminate).
    backend = SlowBackend(running_polls=20)  # ~0.2 s running, recovery window 0.05 s
    runner, agent = _fixture(backend, resolver=Secrets())
    answer = await runner.invoke(agent, Input(question="slow"), run_id="r", attempt_id=str(uuid4()))
    assert answer.approved is True and backend.stops == []


@pytest.mark.asyncio
async def test_running_attempt_past_agent_timeout_is_stopped_then_fails() -> None:
    backend = SlowBackend(running_polls=10_000)
    runner, agent = _fixture(backend, resolver=Secrets())
    agent = AgentDefinition[Input, Output](
        id=agent.id, engine=agent.engine, input_model=Input, output_model=Output,
        quota=AgentQuota(timeout_ms=100), model="m", allowed_secrets=agent.allowed_secrets,
    )
    attempt = str(uuid4())
    with pytest.raises(AgentExecutionError, match="agent_timeout"):
        await runner.invoke(agent, Input(question="stuck"), run_id="r", attempt_id=attempt)
    assert backend.stops == [attempt]


@pytest.mark.asyncio
async def test_timeout_with_unconfirmed_stop_is_ambiguous() -> None:
    backend = SlowBackend(running_polls=10_000, stop_fails=True)
    runner, agent = _fixture(backend, resolver=Secrets())
    agent = AgentDefinition[Input, Output](
        id=agent.id, engine=agent.engine, input_model=Input, output_model=Output,
        quota=AgentQuota(timeout_ms=100), model="m", allowed_secrets=agent.allowed_secrets,
    )
    with pytest.raises(AgentExecutionError, match="result_unavailable"):
        await runner.invoke(agent, Input(question="stuck"), run_id="r", attempt_id=str(uuid4()))


class PoolSecrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        return f"value-of-{ref.id}"


def _pool_runner(backend: FakeBackend, engine: CLIEngine, provider: str) -> IsolatedAgentRunner:
    return IsolatedAgentRunner(
        backend, {engine.id: engine},
        {"m": ModelDefinition(id="m", provider=provider, options={"model": "gpt-5"})},
        PoolSecrets(), poll_interval_s=0.01, result_recovery_s=0.05,
    )


def _pool_agent(engine: str, *secrets: str) -> AgentDefinition[Input, Output]:
    return AgentDefinition[Input, Output](
        id="reviewer", engine=engine, input_model=Input, output_model=Output,
        quota=AgentQuota(timeout_ms=1000), model="m", allowed_secrets=tuple(SecretRef(id=s) for s in secrets),
    )


def _worker_secret_env(start: StartAttempt) -> list[str]:
    import json
    return cast(list[str], json.loads(start.argv[-1])["secret_env"])


@pytest.mark.asyncio
async def test_engine_secret_env_is_a_pool_only_allowed_secrets_are_injected() -> None:
    """Inject worker secrets from agent allowed_secrets (engine secret_env as pool): one engine serves agents with different secrets; each gets only its own."""
    backend = FakeBackend()
    engine = CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="1.0",
        secret_env=("CODEX_API_KEY", "CODEX_AUTH_JSON"),
    ))
    runner = _pool_runner(backend, engine, "codex")
    for secret in ("CODEX_API_KEY", "CODEX_AUTH_JSON"):
        await runner.invoke(_pool_agent("codex", secret), Input(question="q"),
                            run_id="r", attempt_id=str(uuid4()))
    first, second = backend.launches
    assert first.environment == {"CODEX_API_KEY": "value-of-CODEX_API_KEY"}
    assert second.environment == {"CODEX_AUTH_JSON": "value-of-CODEX_AUTH_JSON"}
    assert _worker_secret_env(first) == ["CODEX_API_KEY"]
    assert _worker_secret_env(second) == ["CODEX_AUTH_JSON"]


@pytest.mark.asyncio
async def test_allowed_secret_outside_engine_pool_fails_before_start() -> None:
    backend = FakeBackend()
    engine = CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="1.0", secret_env=("CODEX_API_KEY",),
    ))
    runner = _pool_runner(backend, engine, "codex")
    with pytest.raises(AgentExecutionError, match="secret_resolve_failed"):
        await runner.invoke(_pool_agent("codex", "CODEX_API_KEY", "GITHUB_TOKEN"), Input(question="q"),
                            run_id="r", attempt_id=str(uuid4()))
    assert backend.launches == []


@pytest.mark.asyncio
async def test_engine_required_secret_not_allowed_fails_before_start() -> None:
    """Cursor needs CURSOR_API_KEY: an agent that does not allow it is refused before any start."""
    backend = FakeBackend()
    engine = CLIEngine(EngineConfig(
        id="cursor", provider="cursor", expected_version="1.0", secret_env=("CURSOR_API_KEY", "GITHUB_TOKEN"),
    ))
    runner = _pool_runner(backend, engine, "cursor")
    with pytest.raises(AgentExecutionError, match="definition_unavailable") as raised:
        await runner.invoke(_pool_agent("cursor", "GITHUB_TOKEN"), Input(question="q"),
                            run_id="r", attempt_id=str(uuid4()))
    assert raised.value.detail == "engine_request_invalid"
    assert backend.launches == []
