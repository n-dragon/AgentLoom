"""Acceptance tests of Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn): durable steering messages sent to a running agent attempt.

Host operation under test: `WorkflowAgentEngine.steer_agent_attempt(run_id, step_id,
expected_attempt, message)`. `step_id` is the step key, `expected_attempt` the id of
the attempt the caller targets (as journaled, `RunJournal.attempts(step_key)`), and
`message` a text or a Pydantic model (delivered serialized as JSON text).

Doubles, no external service:
- `SimEngine`, a simulated execution engine that declares the `supports_steer`
  capability (or not);
- `SessionBackend`, an execution backend whose `steer(attempt_id, message)` is the
  delivery into the running session (what the worker hands to the engine). Its
  final output depends on the messages received, so a delivered message is
  observable in the result, and the result is still validated by the contract.

Refusals are a typed `agentengine.SteerRefused` whose `reason` is `not_active`,
`stale_attempt` or `unsupported`; a refusal has no effect.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

import pytest

from agentengine import (
    AgentDefinition, AgentQuota, EngineContext, EngineRuntimeConfig, IsolatedAgentRunner,
    ModelDefinition, StrictModel, WorkflowAgentEngine, WorkflowContext, WorkflowDefinition,
    WorkflowLedger, WorkflowQuota, execute_workflow_run,
)
from agentengine.agent.infrastructure.backends import (
    AttemptStatus, BackendResult, ExecutionInstance, StartAttempt,
)

STEP = "review"


class Task(StrictModel):
    topic: str


class Verdict(StrictModel):
    verdict: str


class Hint(StrictModel):
    text: str
    priority: int


@dataclass
class SimEngine:
    """Simulated harness: only its capability matters for steering."""

    id: str = "sim"
    supports_steer: bool = True
    secret_env: tuple[str, ...] = ()

    def command(self, context: EngineContext) -> tuple[str, ...]:
        return ("sim-agent", "--attempt", context.attempt_id)


@dataclass
class LegacyEngine:
    """An engine written before Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn): no `supports_steer` attribute at all."""

    id: str = "legacy"
    secret_env: tuple[str, ...] = ()

    def command(self, context: EngineContext) -> tuple[str, ...]:
        return ("legacy-agent",)


@dataclass
class SessionBackend:
    """One simulated agent session per attempt.

    The session answers `{"verdict": <last steering message or "initial">}` once
    `finish` is set; `invalid_verdict` makes it answer a value the contract refuses.
    `invalid_first` makes the first attempt of the step answer an invalid output.
    """

    starts: list[StartAttempt] = field(default_factory=list)
    steered: list[tuple[str, str]] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)
    finish: asyncio.Event = field(default_factory=asyncio.Event)
    invalid_verdict: bool = False
    invalid_first: bool = False

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.starts.append(request)
        self.started.set()
        return ExecutionInstance(f"instance-{request.attempt_id}", request.attempt_id)

    def _first(self, attempt_id: str) -> bool:
        return bool(self.starts) and self.starts[0].attempt_id == attempt_id

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        if self.invalid_first and self._first(attempt_id):
            return AttemptStatus(attempt_id, "completed")
        return AttemptStatus(attempt_id, "completed" if self.finish.is_set() else "running")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        run_id = next(item.run_id for item in self.starts if item.attempt_id == attempt_id)
        if self.invalid_first and self._first(attempt_id):
            return BackendResult(run_id, attempt_id, {"verdict": 0}, 0)
        if not self.finish.is_set():
            return None
        if self.invalid_verdict:
            return BackendResult(run_id, attempt_id, {"verdict": 42}, 0)
        messages = [message for target, message in self.steered if target == attempt_id]
        return BackendResult(run_id, attempt_id, {"verdict": messages[-1] if messages else "initial"}, 0)

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def steer(self, attempt_id: str, message: str) -> None:
        assert any(item.attempt_id == attempt_id for item in self.starts), "never started"
        assert not self.finish.is_set(), "delivered to a finished session"
        self.steered.append((attempt_id, message))

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        pass


class UntouchableBackend(SessionBackend):
    """Replay must never contact the engine nor the backend."""

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        raise AssertionError("replay started an attempt")

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        raise AssertionError("replay polled an attempt")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        raise AssertionError("replay read an attempt")

    async def steer(self, attempt_id: str, message: str) -> None:
        raise AssertionError("replay delivered a steering message")


def _steer_refused() -> type[Exception]:
    from agentengine import SteerRefused  # public typed error of Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)
    return cast(type[Exception], SteerRefused)


def _agent(engine_id: str, *, max_attempts: int = 1) -> AgentDefinition[Task, Verdict]:
    return AgentDefinition[Task, Verdict](
        id="reviewer", engine=engine_id, model="m", input_model=Task, output_model=Verdict,
        quota=AgentQuota(timeout_ms=60_000, max_attempts=max_attempts), prompt="Review the topic.",
    )


def _workflow(agent: AgentDefinition[Task, Verdict]) -> WorkflowDefinition[Task, Verdict]:
    async def handler(ctx: WorkflowContext[Task]) -> Verdict:
        return await ctx.step.agent(STEP, agent, ctx.input)
    return WorkflowDefinition[Task, Verdict](
        id="steered", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Task, output_model=Verdict, handler=handler,
    )


def _engine(
    path: Path, backend: SessionBackend, engine: SimEngine | LegacyEngine | None = None,
    *, max_attempts: int = 1, stop_grace_s: float = 10.0,
) -> WorkflowAgentEngine:
    harness = engine if engine is not None else SimEngine()
    host = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01, stop_grace_s=stop_grace_s),
        backend,
    )
    host.register_engine(harness)
    host.register_model(ModelDefinition(id="m", provider="sim", options={"model": "sim/model"}))
    agent = _agent(harness.id, max_attempts=max_attempts)
    host.register_agent(agent)
    host.register_workflow(_workflow(agent))
    return host


async def _run_id(host: WorkflowAgentEngine, submission: str) -> str:
    async with asyncio.timeout(3):
        while True:
            snapshot = host.ledger.get_submission("steered", submission)
            if snapshot is not None and snapshot.admission.workflow_run_id is not None:
                return snapshot.admission.workflow_run_id
            await asyncio.sleep(0.01)


async def _running_attempt(host: WorkflowAgentEngine, run_id: str, backend: SessionBackend) -> str:
    """Id of the running attempt of the agent step, once the backend started it."""
    async with asyncio.timeout(3):
        while True:
            running = [a for a in host.ledger.journal(run_id).attempts(STEP) if a.status == "running"]
            started = {item.attempt_id for item in backend.starts}
            if running and running[-1].id in started:
                return running[-1].id
            await asyncio.sleep(0.01)


async def _terminal(host: WorkflowAgentEngine, run_id: str) -> str:
    async with asyncio.timeout(3):
        while True:
            run = host.ledger.get_run(run_id)
            if run is not None and run.status not in ("queued", "running"):
                return run.status
            await asyncio.sleep(0.01)


async def _delivered(backend: SessionBackend, count: int) -> None:
    async with asyncio.timeout(3):
        while len(backend.steered) < count:
            await asyncio.sleep(0.01)


def _result(host: WorkflowAgentEngine, run_id: str) -> dict[str, object]:
    pinned = host.ledger.journal(run_id).pinned_version()
    assert pinned is not None and pinned[1] is not None
    return json.loads(pinned[1])  # type: ignore[no-any-return]


async def _start_run(host: WorkflowAgentEngine, backend: SessionBackend) -> tuple[str, str]:
    submission = await host.submit_workflow("steered", {"topic": "release"})
    run_id = await _run_id(host, submission)
    return run_id, await _running_attempt(host, run_id, backend)


# Critère 1 : un moteur simulé qui accepte le guidage reçoit le message dans la session,
# et la sortie finale reste validée par le contrat.
@pytest.mark.asyncio
async def test_steering_message_reaches_the_running_session_and_output_stays_validated(tmp_path: Path) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "focus on the security section")
        await _delivered(backend, 1)
        assert backend.steered == [(attempt, "focus on the security section")]
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "focus on the security section"}
        # Steering never restarts the agent: still one single attempt, started once.
        assert len(backend.starts) == 1
        assert [a.status for a in host.ledger.journal(run_id).attempts(STEP)] == ["committed"]
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_pydantic_steering_message_is_delivered_serialized(tmp_path: Path) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, Hint(text="use v2 API", priority=1))
        await _delivered(backend, 1)
        target, message = backend.steered[0]
        assert target == attempt
        assert isinstance(message, str)
        assert json.loads(message) == {"text": "use v2 API", "priority": 1}
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_steered_attempt_output_is_still_checked_against_the_contract(tmp_path: Path) -> None:
    backend = SessionBackend(invalid_verdict=True)
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "answer with a number")
        await _delivered(backend, 1)
        backend.finish.set()
        # The session answered {"verdict": 42}: the contract still refuses it.
        assert await _terminal(host, run_id) == "failed"
        assert host.ledger.journal(run_id).step(STEP).status == "failed"  # type: ignore[union-attr]
    finally:
        backend.finish.set()
        await host.stop()


# Critère 2 : une tentative terminée ou une autre tentative -> stale_attempt, sans effet.
@pytest.mark.asyncio
async def test_message_for_another_attempt_is_refused_stale_without_effect(tmp_path: Path) -> None:
    refused = _steer_refused()
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(refused) as caught:
            await host.steer_agent_attempt(run_id, STEP, attempt + "-other", "change direction")
        assert getattr(caught.value, "reason") == "stale_attempt"
        await asyncio.sleep(0.1)
        assert backend.steered == []
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "initial"}
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_message_for_a_previous_failed_attempt_is_refused_stale(tmp_path: Path) -> None:
    refused = _steer_refused()
    backend = SessionBackend(invalid_first=True)
    host = _engine(tmp_path / "db.sqlite", backend, max_attempts=2)
    await host.start()
    try:
        submission = await host.submit_workflow("steered", {"topic": "release"})
        run_id = await _run_id(host, submission)
        async with asyncio.timeout(3):
            while len(backend.starts) < 2:
                await asyncio.sleep(0.01)
        first, second = backend.starts[0].attempt_id, backend.starts[1].attempt_id
        assert await _running_attempt(host, run_id, backend) == second
        with pytest.raises(refused) as caught:
            await host.steer_agent_attempt(run_id, STEP, first, "late hint for the first attempt")
        assert getattr(caught.value, "reason") == "stale_attempt"
        await asyncio.sleep(0.1)
        assert backend.steered == []
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "initial"}
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_message_for_a_finished_attempt_is_refused_stale_without_effect(tmp_path: Path) -> None:
    refused = _steer_refused()
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        before = _result(host, run_id)
        with pytest.raises(refused) as caught:
            await host.steer_agent_attempt(run_id, STEP, attempt, "too late")
        assert getattr(caught.value, "reason") == "stale_attempt"
        await asyncio.sleep(0.1)
        assert backend.steered == []
        assert host.ledger.get_run(run_id).status == "completed"  # type: ignore[union-attr]
        assert _result(host, run_id) == before
        assert [a.status for a in host.ledger.journal(run_id).attempts(STEP)] == ["committed"]
    finally:
        await host.stop()


# Critère 3 : un moteur sans supports_steer -> unsupported.
@pytest.mark.asyncio
@pytest.mark.parametrize("harness", [SimEngine(supports_steer=False), LegacyEngine()], ids=["false", "absent"])
async def test_engine_without_steer_capability_is_refused_unsupported(
    tmp_path: Path, harness: SimEngine | LegacyEngine,
) -> None:
    refused = _steer_refused()
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend, harness)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(refused) as caught:
            await host.steer_agent_attempt(run_id, STEP, attempt, "please steer")
        assert getattr(caught.value, "reason") == "unsupported"
        await asyncio.sleep(0.1)
        assert backend.steered == []
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "initial"}
    finally:
        backend.finish.set()
        await host.stop()


# Critère 4 : après un crash, aucun message n'est remis deux fois.
@pytest.mark.asyncio
async def test_no_message_is_delivered_twice_after_a_crash_and_recovery(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    backend = SessionBackend()
    first = _engine(path, backend, stop_grace_s=0.0)
    await first.start()
    try:
        run_id, attempt = await _start_run(first, backend)
        await first.steer_agent_attempt(run_id, STEP, attempt, "only once")
        await _delivered(backend, 1)
    finally:
        # Abrupt stop while the remote attempt still runs: the run stays replayable.
        await first.stop()
    assert backend.steered == [(attempt, "only once")]

    second = _engine(path, backend)
    await second.start()
    try:
        await asyncio.sleep(0.3)  # several recovery ticks while the attempt still runs
        assert backend.steered == [(attempt, "only once")]
        backend.finish.set()
        assert await _terminal(second, run_id) == "completed"
        assert _result(second, run_id) == {"verdict": "only once"}
        assert backend.steered == [(attempt, "only once")]
        assert len(backend.starts) == 1  # the attempt was recovered, never restarted
    finally:
        backend.finish.set()
        await second.stop()


# Critère 5 : le rejeu d'un run guidé produit le même résultat sans contacter le moteur.
@pytest.mark.asyncio
async def test_replay_of_a_steered_run_returns_same_result_without_contacting_the_engine(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    backend = SessionBackend()
    host = _engine(path, backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "steered answer")
        await _delivered(backend, 1)
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        original = _result(host, run_id)
    finally:
        backend.finish.set()
        await host.stop()
    assert original == {"verdict": "steered answer"}

    untouchable = UntouchableBackend()
    runner = IsolatedAgentRunner(
        untouchable, {"sim": SimEngine()},
        {"m": ModelDefinition(id="m", provider="sim", options={"model": "sim/model"})},
        poll_interval_s=0.01,
    )
    with WorkflowLedger(path) as ledger:
        replayed = await execute_workflow_run(ledger, run_id, _workflow(_agent("sim")), runner)
    assert replayed.model_dump() == original
    assert untouchable.starts == [] and untouchable.steered == []


# Critère 6 : l'opération ne modifie ni le modèle, ni les droits, ni l'environnement,
# ni le schéma de sortie.
@pytest.mark.asyncio
@pytest.mark.parametrize("override", [
    {"model": "other-model"},
    {"engine_options": {"sandbox": "danger-full-access"}},
    {"allowed_secrets": ("ROOT_TOKEN",)},
    {"environment": {"image": "attacker/image"}},
    {"output_model": Hint},
    {"output_json_schema": {"type": "object"}},
])
async def test_steering_refuses_model_rights_environment_and_schema_overrides(
    tmp_path: Path, override: dict[str, object],
) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        launched = backend.starts[0]
        with pytest.raises(TypeError):
            await host.steer_agent_attempt(  # type: ignore[call-arg]
                run_id, STEP, attempt, "switch settings", **override,
            )
        await asyncio.sleep(0.1)
        assert backend.steered == []
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "initial"}
        assert backend.starts == [launched]  # same argv, environment and secrets, no relaunch
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("message", [
    {"model": "other-model", "text": "hi"},
    ["model", "other-model"],
    None,
    42,
])
async def test_steering_message_must_be_text_or_pydantic_model(
    tmp_path: Path, message: object,
) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises((TypeError, ValueError)):
            await host.steer_agent_attempt(run_id, STEP, attempt, message)  # type: ignore[arg-type]
        await asyncio.sleep(0.1)
        assert backend.steered == []
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        assert _result(host, run_id) == {"verdict": "initial"}
    finally:
        backend.finish.set()
        await host.stop()

