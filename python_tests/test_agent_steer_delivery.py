"""Delivery of steering messages (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)): inbox, backends, engines, worker, confirmation,
cancellation, OpenTelemetry span and run report.

Complements the acceptance tests of `test_agent_steer.py`, whose doubles are reused.
Agents are simulated by `tests/fixtures/steer-agents-fixture.py`.
"""
from __future__ import annotations

import asyncio
import io
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agentengine import (
    AcpEngine, AcpEngineConfig, CLIEngine, EngineConfig, EngineContext, ModelDefinition, SteeringJournal,
    SteerRecord, SteerRefused, WorkflowAgentEngine, build_workflow_runs_report, render_workflow_runs_html,
)
from agentengine.agent.application.ports import AttemptStatus, BackendError, EngineError
from agentengine.agent.domain.observations import parse_observations
from agentengine.agent.infrastructure import bootstrap, steering
from agentengine.agent.infrastructure.backends import CommandResult, KubernetesBackend, PodmanBackend
from agentengine.agent.infrastructure.engines import WorkerRequest
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig, PodmanBackendConfig, PodmanConnection
from agentengine.agent.infrastructure.worker import _ClaudeSession, run_worker

from test_agent_steer import STEP, SessionBackend, _engine, _start_run, _terminal

FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "steer-agents-fixture.py"
ATTEMPT = "00000000-0000-4000-8000-000000000001"


def _steers(host: WorkflowAgentEngine, run_id: str, attempt: str) -> tuple[SteerRecord, ...]:
    journal = host.ledger.journal(run_id)
    assert isinstance(journal, SteeringJournal)
    return journal.steers(attempt)


# --- Inbox and bootstrap ------------------------------------------------------------------------

def test_inbox_keeps_order_reads_once_and_refuses_after_close(tmp_path: Path) -> None:
    path = tmp_path / "inbox"
    assert steering.deliver(b"early", path) == steering.EXIT_CLOSED  # no worker listening yet
    inbox = steering.Inbox(path)
    assert steering.deliver("première".encode(), path) == 0
    assert steering.deliver(b"second", path) == 0
    assert inbox.take() == ["première", "second"]
    assert inbox.take() == []
    assert steering.deliver(b"last", path) == 0
    assert inbox.close() == ["last"]  # written before the close: still handed over
    assert steering.deliver(b"too late", path) == steering.EXIT_CLOSED
    assert inbox.close() == [] and inbox.take() == []


@pytest.mark.parametrize("data", [b"", b"   ", b"\xff\xfe", b"x" * (steering.MAX_MESSAGE_BYTES + 1)])
def test_inbox_refuses_invalid_messages(tmp_path: Path, data: bytes) -> None:
    steering.Inbox(tmp_path / "inbox")
    assert steering.deliver(data, tmp_path / "inbox") == steering.EXIT_INVALID


def test_bootstrap_steer_reads_the_message_on_stdin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import io
    inbox = steering.Inbox(tmp_path / "inbox")
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(b"use the v2 API")))
    assert bootstrap.main(["steer"], inbox=tmp_path / "inbox") == 0
    assert inbox.take() == ["use the v2 API"]


# --- Backends -----------------------------------------------------------------------------------

@dataclass
class Recorder:
    codes: list[int]
    calls: list[tuple[tuple[str, ...], bytes | None]] = field(default_factory=list)

    async def __call__(self, argv: tuple[str, ...], *, stdin: bytes | None = None, **options: object,
                       ) -> CommandResult:
        self.calls.append((argv, stdin))
        return CommandResult(self.codes.pop(0))


def _running(status: str = "running") -> object:
    async def get_status(attempt_id: str) -> AttemptStatus:
        return AttemptStatus(attempt_id, status)  # type: ignore[arg-type]
    return get_status


@pytest.mark.asyncio
async def test_podman_and_kubernetes_hand_the_message_to_the_bootstrap(monkeypatch: pytest.MonkeyPatch) -> None:
    podman_runner, kube_runner = Recorder([0]), Recorder([0])
    podman = PodmanBackend(PodmanBackendConfig(connection=PodmanConnection(mode="local"), image="img"), podman_runner)
    kube = KubernetesBackend(KubernetesBackendConfig(namespace="ns", image="img"), kube_runner)
    for backend in (podman, kube):
        monkeypatch.setattr(backend, "get_status", _running())
        await backend.steer(ATTEMPT, "focus")
    [(argv, stdin)] = podman_runner.calls
    assert argv[:4] == ("podman", "--remote=false", "exec", "--interactive")
    assert argv[-4:] == ("python", "-m", "agentengine.agent.infrastructure.bootstrap", "steer")
    assert stdin == b"focus"
    [(argv, stdin)] = kube_runner.calls
    assert ("--container", "agent") == argv[argv.index("--container"):argv.index("--container") + 2]
    assert argv[-1] == "steer" and stdin == b"focus"


@pytest.mark.asyncio
@pytest.mark.parametrize("code,status,outcome", [
    (steering.EXIT_CLOSED, "running", "not_active"),
    (steering.EXIT_INVALID, "running", "unsupported"),  # image older than Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)
    (None, "completed", "not_active"),
    (1, "running", None),
])
async def test_backend_steer_refusals_are_certain_other_failures_unknown(
    monkeypatch: pytest.MonkeyPatch, code: int | None, status: str, outcome: str | None,
) -> None:
    runner = Recorder([code] if code is not None else [])
    backend = PodmanBackend(PodmanBackendConfig(connection=PodmanConnection(mode="local"), image="img"), runner)
    monkeypatch.setattr(backend, "get_status", _running(status))
    if outcome is None:
        with pytest.raises(BackendError, match="backend_steer_failed"):
            await backend.steer(ATTEMPT, "focus")
    else:
        with pytest.raises(SteerRefused) as caught:
            await backend.steer(ATTEMPT, "focus")
        assert caught.value.reason == outcome
    if code is None:
        assert runner.calls == []  # not running: nothing executed


# --- Engines ------------------------------------------------------------------------------------

def _context(provider: str) -> EngineContext:
    return EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider=provider, options={"model": "x"}), options={},
    )


def _request_of(argv: tuple[str, ...]) -> dict[str, object]:
    value: object = json.loads(argv[-1])
    assert isinstance(value, dict)
    return value


def test_steering_is_opt_in_per_engine() -> None:
    plain = CLIEngine(EngineConfig(id="c", provider="claude-code", expected_version="1"))
    steered = CLIEngine(EngineConfig(id="c", provider="claude-code", expected_version="1", steer=True))
    assert plain.supports_steer is False and steered.supports_steer is True
    assert "steer" not in _request_of(plain.command(_context("claude-code")))  # older images accept it
    assert _request_of(steered.command(_context("claude-code")))["steer"] is True
    codex = CLIEngine(EngineConfig(id="x", provider="codex", expected_version="1",
                                   secret_env=("CODEX_AUTH_JSON",), steer=True))
    assert codex.supports_steer is True and codex.usage_measures == frozenset()
    acp = AcpEngine(AcpEngineConfig(id="a", executable="agent", expected_version="1", steer=True))
    assert acp.supports_steer is True
    assert _request_of(acp.command(_context("acp")))["steer"] is True


@pytest.mark.parametrize("config", [
    dict(provider="cursor", secret_env=("CURSOR_API_KEY",)),
    dict(provider="opencode"),
    dict(provider="codex", secret_env=("CODEX_API_KEY",)),  # app-server reads auth.json
])
def test_engines_that_cannot_steer_refuse_the_option(config: dict[str, object]) -> None:
    with pytest.raises(EngineError):
        EngineConfig(id="e", expected_version="1", steer=True, **config)  # type: ignore[arg-type]


# --- Worker -------------------------------------------------------------------------------------

def _wrapper(tmp_path: Path, mode: str, inbox: Path, steer: str) -> str:
    script = tmp_path / f"{mode}-agent"
    script.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{FIXTURE}" {mode} "{inbox}" "{steer}" "$@"\n')
    script.chmod(0o700)
    return str(script)


def _work(tmp_path: Path, mode: str, steer: str = "use the v2 API", *, steered: bool = True,
          ) -> tuple[dict[str, object], list[dict[str, object]], Path]:
    inbox = tmp_path / "inbox"
    fields: dict[str, object] = dict(
        run_id="r", attempt_id="a", expected_version="fixture-1.0", model="default", steer=steered,
        input_payload={"topic": "release"}, output_json_schema={"type": "object"},
    )
    if mode == "acp":
        fields.update(provider="acp", executable=sys.executable, args=(str(FIXTURE), "acp", str(inbox), steer))
    elif mode.startswith("claude"):
        fields.update(provider="claude-code", executable=_wrapper(tmp_path, mode, inbox, steer))
    else:
        fields.update(provider="codex", executable=_wrapper(tmp_path, mode, inbox, steer),
                      secret_env=("CODEX_AUTH_JSON",))
    output, observations = tmp_path / "result.json", tmp_path / "events.jsonl"
    run_worker(WorkerRequest.model_validate(fields), output, observations, inbox)
    events = [json.loads(line) for line in observations.read_text().splitlines()] if observations.exists() else []
    return json.loads(output.read_text()), events, inbox


@pytest.mark.parametrize("mode,turns", [
    ("acp", 2), ("claude", 1), ("claude-late", 2), ("codex", 1), ("codex-late", 2)])
def test_worker_hands_the_steering_message_to_the_engine_session(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str, turns: int,
) -> None:
    monkeypatch.setenv("CODEX_AUTH_JSON", json.dumps({"tokens": {"access_token": "fixture-token-value"}}))
    result, events, inbox = _work(tmp_path, mode)
    assert result["technicalExitCode"] == 0 and "outputFormatError" not in result
    # The message is in the session: in the running turn (Codex `turn/steer`, Claude Code
    # `stream-json`) or, when that turn ended meanwhile, in the next one (and ACP's next turn).
    assert result["payload"] == {"turns": turns, "seen": ["use the v2 API"]}
    assert parse_observations("\n".join(json.dumps(e) for e in events)).steers_applied == 1
    assert steering.deliver(b"after the end", inbox) == steering.EXIT_CLOSED


class _Stdin(io.BytesIO):
    def close(self) -> None:
        self.closed_by_session = True


def _line(event: dict[str, object]) -> bytes:
    return json.dumps(event).encode() + b"\n"


def test_claude_code_message_is_written_mid_turn_and_confirmed_only_by_its_echo(tmp_path: Path) -> None:
    inbox = steering.Inbox(tmp_path / "inbox")
    applied: list[int] = []
    session, stdin = _ClaudeSession("prompt", inbox, applied.append), _Stdin()
    session.start(stdin)
    session.feed(_line({"type": "user", "isReplay": True, "message": {"content": []}}))  # the prompt
    assert steering.deliver(b"use the v2 API", tmp_path / "inbox") == 0
    session.poll()  # during the turn, before any `result`
    assert [json.loads(line)["message"]["content"][0]["text"] for line in stdin.getvalue().splitlines()] == [
        "prompt", "use the v2 API"]
    assert applied == []  # written, not yet in the conversation
    session.feed(_line({"type": "result", "is_error": False}))
    assert not getattr(stdin, "closed_by_session", False)  # waits for the turn that takes it
    session.feed(_line({"type": "user", "isReplay": True, "message": {"content": []}}))
    assert applied == [1]
    session.feed(_line({"type": "result", "is_error": False}))
    assert getattr(stdin, "closed_by_session", False)
    assert steering.deliver(b"late", tmp_path / "inbox") == steering.EXIT_CLOSED


def test_claude_code_message_not_echoed_before_a_failed_turn_is_never_confirmed(tmp_path: Path) -> None:
    inbox = steering.Inbox(tmp_path / "inbox")
    applied: list[int] = []
    session, stdin = _ClaudeSession("prompt", inbox, applied.append), _Stdin()
    session.start(stdin)
    assert steering.deliver(b"hint", tmp_path / "inbox") == 0
    session.poll()
    session.feed(_line({"type": "result", "is_error": True}))
    assert applied == [] and getattr(stdin, "closed_by_session", False)
    assert steering.deliver(b"late", tmp_path / "inbox") == steering.EXIT_CLOSED


def test_worker_without_steering_opens_no_inbox(tmp_path: Path) -> None:
    result, events, inbox = _work(tmp_path, "acp", steered=False, steer="-")
    assert result["payload"] == {"turns": 1, "seen": []}
    assert not inbox.exists() and steering.deliver(b"hint", inbox) == steering.EXIT_CLOSED
    assert parse_observations("\n".join(json.dumps(e) for e in events)).steers_applied is None


# --- Host: confirmation, cancellation, strict text, span, report ------------------------------

class ObservedBackend(SessionBackend):
    """The worker reports `applied` messages handed to its engine."""

    applied: int = 1

    async def get_observations(self, attempt_id: str) -> str | None:
        return json.dumps({"v": 1, "kind": "steer_applied", "count": self.applied, "at": 1})


@pytest.mark.asyncio
async def test_messages_reported_by_the_worker_become_confirmed(tmp_path: Path) -> None:
    backend = ObservedBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "first")
        await host.steer_agent_attempt(run_id, STEP, attempt, "second")
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        async with asyncio.timeout(3):
            while [r.status for r in _steers(host, run_id, attempt)] != ["confirmed", "delivered"]:
                await asyncio.sleep(0.01)
    finally:
        backend.finish.set()
        await host.stop()


class FlakyThenObservedBackend(ObservedBackend):
    applied = 2
    calls = 0

    async def steer(self, attempt_id: str, message: str) -> None:
        self.calls += 1
        if self.calls == 1:
            raise ConnectionError("lost")
        await super().steer(attempt_id, message)


@pytest.mark.asyncio
async def test_confirmation_stops_at_an_unknown_delivery(tmp_path: Path) -> None:
    backend = FlakyThenObservedBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(BackendError):
            await host.steer_agent_attempt(run_id, STEP, attempt, "maybe")
        await host.steer_agent_attempt(run_id, STEP, attempt, "surely")
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
        await asyncio.sleep(0.1)
        # Two applied, but the first may not be "maybe": nothing is confirmed by guess.
        assert [r.status for r in _steers(host, run_id, attempt)] == ["unknown", "delivered"]
    finally:
        backend.finish.set()
        await host.stop()


class HangingBackend(SessionBackend):
    entered: asyncio.Event

    async def steer(self, attempt_id: str, message: str) -> None:
        self.entered.set()
        await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_cancelled_delivery_is_journaled_unknown(tmp_path: Path) -> None:
    backend = HangingBackend()
    backend.entered = asyncio.Event()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        call = asyncio.ensure_future(host.steer_agent_attempt(run_id, STEP, attempt, "hint"))
        await backend.entered.wait()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        [record] = _steers(host, run_id, attempt)
        assert (record.status, record.reason) == ("unknown", "steer_delivery_unknown")
    finally:
        backend.finish.set()
        await host.stop()


@pytest.mark.asyncio
async def test_lone_surrogate_is_refused_before_any_effect(tmp_path: Path) -> None:
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        with pytest.raises(ValueError, match="steer_message_invalid"):
            await host.steer_agent_attempt(run_id, STEP, attempt, "bad \ud800 text")
        assert _steers(host, run_id, attempt) == () and backend.steered == []
    finally:
        backend.finish.set()
        await host.stop()


@pytest.fixture(scope="module")
def spans() -> InMemorySpanExporter:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return exporter


@pytest.mark.asyncio
async def test_each_steering_call_emits_one_span_without_the_text(
    tmp_path: Path, spans: InMemorySpanExporter,
) -> None:
    spans.clear()
    backend = SessionBackend()
    host = _engine(tmp_path / "db.sqlite", backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "secret plan")
        with pytest.raises(SteerRefused):
            await host.steer_agent_attempt(run_id, STEP, attempt + "-other", "secret plan")
    finally:
        backend.finish.set()
        await host.stop()
    finished = [s for s in spans.get_finished_spans() if s.name == "agentengine.steer_agent_attempt"]
    assert [dict(s.attributes or {}).get("agentengine.steer.status") for s in finished] == ["delivered", "refused"]
    first = dict(finished[0].attributes or {})
    assert first["agentengine.workflow_run_id"] == run_id and first["agentengine.attempt_id"] == attempt
    assert dict(finished[1].attributes or {})["agentengine.steer.reason"] == "stale_attempt"
    assert "secret plan" not in json.dumps([dict(s.attributes or {}) for s in finished])


@pytest.mark.asyncio
async def test_run_report_lists_steering_messages_text_on_request(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    backend = SessionBackend()
    host = _engine(path, backend)
    await host.start()
    try:
        run_id, attempt = await _start_run(host, backend)
        await host.steer_agent_attempt(run_id, STEP, attempt, "<b>focus</b>")
        backend.finish.set()
        assert await _terminal(host, run_id) == "completed"
    finally:
        backend.finish.set()
        await host.stop()
    [run] = build_workflow_runs_report(path).runs
    [step] = run.steps
    [steer] = step.steers
    assert (steer.attempt_id, steer.status, steer.message) == (attempt, "delivered", None)
    assert "focus" not in json.dumps(build_workflow_runs_report(path).as_json_data())
    detailed = build_workflow_runs_report(path, include_steer_messages=True)
    assert detailed.runs[0].steps[0].steers[0].message == "<b>focus</b>"
    html = render_workflow_runs_html(detailed)
    assert "&lt;b&gt;focus&lt;/b&gt;" in html and "<b>focus" not in html
