"""MCP servers named by the agent, described by the host, started by the engine (stdio)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from agentengine import (
    AgentQuota,
    AcpEngine, AcpEngineConfig, AgentDefinition, CLIEngine, EngineConfig, EngineContext, EngineRuntimeConfig,
    HostCatalog, McpResolver, McpServerRef, ModelDefinition, ResolvedMcpServer, SecretRef, StrictModel,
    WorkflowAgentEngine,
)
from agentengine.agent.application.execution import AgentExecutionError, IsolatedAgentRunner
from agentengine.agent.application.ports import BackendError, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure import worker
from agentengine.agent.infrastructure.engines import WorkerRequest

ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
GITHUB = ResolvedMcpServer(command="github-mcp-server", args=("stdio",), secrets=("GITHUB_TOKEN",))
FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "acp-agent-fixture.py"


class _In(StrictModel):
    q: str


class _Out(StrictModel):
    ok: bool


class _Engine:
    """Records the context it receives; `transports` empty means it cannot start MCP servers."""

    secret_env: tuple[str, ...] = ()

    def __init__(self, transports: frozenset[str] = frozenset({"stdio"})) -> None:
        self.id = "e"
        self._transports = transports
        self.contexts: list[EngineContext] = []

    @property
    def mcp_transports(self) -> frozenset[str]:
        return self._transports

    def command(self, context: EngineContext) -> tuple[str, ...]:
        self.contexts.append(context)
        return ("worker",)


class _Backend:
    def __init__(self) -> None:
        self.started: list[StartAttempt] = []

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.started.append(request)
        raise BackendError("stop_here")

    async def stop(self, attempt_id: str, mode: str) -> None: ...
    async def cleanup(self, attempt_id: str) -> None: ...


class _Secrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        return f"value-of-{ref.id}"


def _agent(*servers: str, secrets: tuple[str, ...] = ("GITHUB_TOKEN",)) -> AgentDefinition[_In, _Out]:
    return AgentDefinition[_In, _Out](
        id="a", engine="e", model="m", input_model=_In, output_model=_Out, quota=AgentQuota(timeout_ms=1000),
        mcp_servers=tuple(McpServerRef(id=name) for name in servers),
        allowed_secrets=tuple(SecretRef(id=name) for name in secrets),
    )


async def _run(engine: _Engine, agent: AgentDefinition[_In, _Out]) -> tuple[AgentExecutionError, _Backend]:
    backend = _Backend()
    runner = IsolatedAgentRunner(
        backend, {"e": engine},  # type: ignore[arg-type]
        {"m": ModelDefinition(id="m", provider="p")}, _Secrets(),
        mcp_resolver=HostCatalog(mcp_servers={"github": GITHUB}),
    )
    with pytest.raises(AgentExecutionError) as raised:
        await runner.invoke(agent, _In(q="x"), run_id="r", attempt_id=ID)
    return raised.value, backend


def test_mcp_names_and_servers_are_validated() -> None:
    for name in ("GitHub", "-x", "a/b", ""):
        with pytest.raises(ValidationError):
            McpServerRef(id=name)
    with pytest.raises(ValueError, match="unique"):
        _agent("github", "github")
    with pytest.raises(TypeError):
        AgentDefinition[_In, _Out](id="a", engine="e", input_model=_In, output_model=_Out, quota=AgentQuota(timeout_ms=1),
                                   mcp_servers=("github",))  # type: ignore[arg-type]
    for bad in ({"command": ""}, {"command": "x\0"}, {"command": "x", "secrets": ("A", "A")},
                {"command": "x", "secrets": ("not-env",)}):
        with pytest.raises(ValidationError):
            ResolvedMcpServer.model_validate(bad)
    resolver: McpResolver = HostCatalog()
    assert isinstance(resolver, HostCatalog)


@pytest.mark.asyncio
async def test_resolved_servers_reach_the_engine_with_their_secrets_in_the_attempt() -> None:
    engine = _Engine()
    _, backend = await _run(engine, _agent("github"))
    assert engine.contexts[0].mcp_servers == {"github": GITHUB}
    assert backend.started[0].environment == {"GITHUB_TOKEN": "value-of-GITHUB_TOKEN"}
    # Inject worker secrets from agent allowed_secrets (engine secret_env as pool): GITHUB_TOKEN is outside the engine's (empty) pool but needed by the agent's MCP server.
    assert engine.contexts[0].secret_env == ()


@pytest.mark.asyncio
async def test_mcp_fails_for_certain_before_any_start() -> None:
    error, backend = await _run(_Engine(frozenset()), _agent("github"))
    assert (error.reason, error.detail, backend.started) == ("definition_unavailable", "mcp_unsupported", [])
    error, backend = await _run(_Engine(), _agent("missing"))
    assert (error.reason, error.detail, backend.started) == ("environment_resolve_failed", "mcp_resolve_failed", [])
    # The server runs in the agent's instance: a secret the agent did not ask for is refused.
    error, backend = await _run(_Engine(), _agent("github", secrets=()))
    assert (error.reason, backend.started) == ("secret_resolve_failed", [])


@pytest.mark.asyncio
async def test_engine_start_refuses_mcp_on_an_engine_that_cannot_start_servers(tmp_path: Path) -> None:
    engine = WorkflowAgentEngine(EngineRuntimeConfig(storage_path=tmp_path / "w.sqlite"), _Backend())  # type: ignore[arg-type]
    engine.register_model(ModelDefinition(id="m", provider="p"))
    engine.register_engine(_Engine(frozenset()))
    engine.register_agent(_agent("github"))
    with pytest.raises(ValueError, match="workflow_definition_unavailable"):
        await engine.start()


def _context(provider: str, **changes: object) -> EngineContext:
    return EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider=provider, options={"model": "vendor/model"}),
        mcp_servers={"github": GITHUB}, **changes,  # type: ignore[arg-type]
    )


def test_claude_code_and_acp_carry_the_servers_and_their_secret_names() -> None:
    claude = CLIEngine(EngineConfig(id="cc", provider="claude-code", expected_version="1", secret_env=("ANTHROPIC_API_KEY",)))
    assert claude.mcp_transports == {"stdio"}
    request = WorkerRequest.model_validate_json(claude.command(_context("claude-code"))[3], strict=True)
    assert request.mcp_servers == {"github": GITHUB}
    assert request.secret_env == ("ANTHROPIC_API_KEY", "GITHUB_TOKEN")
    acp = AcpEngine(AcpEngineConfig(id="x", executable="agent", expected_version="1"))
    assert acp.mcp_transports == {"stdio"}
    assert WorkerRequest.model_validate_json(acp.command(_context("acp"))[3]).mcp_servers == {"github": GITHUB}
    codex = CLIEngine(EngineConfig(id="cx", provider="codex", expected_version="1", secret_env=("CODEX_API_KEY",)))
    assert codex.mcp_transports == frozenset()
    with pytest.raises(ValueError):  # the worker request refuses servers for another CLI
        codex.command(_context("codex"))
    # Without servers, the field is left out: older worker images still accept the request.
    plain = claude.command(EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="claude-code", options={"model": "vendor/model"}),
    ))
    assert "mcp_servers" not in plain[3]


def test_claude_worker_gets_a_private_strict_mcp_config(tmp_path: Path) -> None:
    request = WorkerRequest.model_validate({
        "run_id": "r", "attempt_id": "a", "provider": "claude-code", "executable": "claude",
        "expected_version": "1", "model": "vendor/model", "secret_env": ("GITHUB_TOKEN",),
        "input_payload": {}, "output_json_schema": {}, "mcp_servers": {"github": GITHUB},
    })
    worker._write_mcp_config(request, tmp_path, {"GITHUB_TOKEN": "t0ken"})
    path = tmp_path / "mcp.json"
    assert os.stat(path).st_mode & 0o777 == 0o600
    assert json.loads(path.read_text()) == {"mcpServers": {"github": {
        "type": "stdio", "command": "github-mcp-server", "args": ["stdio"], "env": {"GITHUB_TOKEN": "t0ken"},
    }}}
    argv = worker._argv(request, "prompt", tmp_path)
    assert argv[-3:] == ("--mcp-config", str(path), "--strict-mcp-config")


def test_acp_agent_receives_the_servers_in_session_new(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "t0ken-value-123")
    request = WorkerRequest.model_validate({
        "provider": "acp", "executable": sys.executable, "args": (str(FIXTURE),), "expected_version": "fixture-1.0",
        "model": "default", "run_id": "r", "attempt_id": "a", "secret_env": ("GITHUB_TOKEN",),
        "input_payload": {"source": "plain"}, "output_json_schema": {"type": "object"},
        "mcp_servers": {"github": GITHUB},
    })
    output = tmp_path / "result.json"
    worker.run_worker(request, output, tmp_path / "events.jsonl")
    result = json.loads(output.read_text())
    assert result["technicalExitCode"] == 0
    assert result["payload"]["mcp"] == [["github", "github-mcp-server", ["GITHUB_TOKEN"]]]
