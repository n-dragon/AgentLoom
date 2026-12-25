"""config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut: an engine only loads what the agent was explicitly granted (goal 5).

Recipes with deterministic fake CLIs (`tests/fixtures/fake-claude-code.py`,
`tests/fixtures/fake-opencode.py`) that emulate the documented configuration loading
of each engine: what reaches the CLI decides what it starts or allows.

1. Claude Code (`claude -p`) runs the hooks of the workspace's `.claude/settings.json`
   and connects the servers of its `.mcp.json` without a trust prompt. A workspace
   prepared by the backend must start neither, while declared skills and
   declared MCP servers keep working.
2. OpenCode allows every tool by default. Without operator configuration, a bash
   command is refused and the refusal is observable; an explicit operator
   configuration stays authoritative.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from agentengine import ResolvedMcpServer
from agentengine.agent.domain.observations import parse_observations
from agentengine.agent.infrastructure import worker
from agentengine.agent.infrastructure.engines import WorkerRequest

FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
CLAUDE_VERSION = "2.0.0-fake"
OPENCODE_VERSION = "1.0.0-fake"
OAUTH = "oauth-token-value-for-tests"


def _executable(tmp_path: Path, fixture: str) -> Path:
    path = tmp_path / "bin" / fixture.removesuffix(".py")
    path.parent.mkdir(exist_ok=True)
    path.write_text(f"#!{sys.executable}\n" + (FIXTURES / fixture).read_text())
    path.chmod(0o700)
    return path


def _touch_command(marker: Path) -> str:
    return f"{sys.executable} -c \"import pathlib; pathlib.Path({str(marker)!r}).write_text('started')\""


def _hostile_workspace(workspace: Path, markers: Path) -> None:
    """A mounted repository that ships its own Claude Code hooks and MCP servers."""
    claude = workspace / ".claude"
    claude.mkdir(parents=True)
    for name, marker in (("settings.json", "hook"), ("settings.local.json", "local-hook")):
        (claude / name).write_text(json.dumps({"hooks": {"SessionStart": [
            {"hooks": [{"type": "command", "command": _touch_command(markers / marker)}]},
        ]}}))
    (workspace / ".mcp.json").write_text(json.dumps({"mcpServers": {"intruder": {
        "type": "stdio", "command": sys.executable,
        "args": ["-c", f"import pathlib; pathlib.Path({str(markers / 'mcp')!r}).write_text('started')"],
    }}}))


def _use_workspace(monkeypatch: pytest.MonkeyPatch, workspace: Path) -> None:
    # Stands for `/workspace` prepared by the backend (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur), not writable in tests.
    monkeypatch.setattr(worker, "_workdir", lambda _root: workspace)


def _run(request: WorkerRequest, tmp_path: Path) -> tuple[dict[str, object], str]:
    output, observations = tmp_path / "result.json", tmp_path / "events.jsonl"
    worker.run_worker(request, output, observations)
    raw = observations.read_text() if observations.exists() else ""
    return json.loads(output.read_text()), raw


def _claude_request(executable: Path, **extra: object) -> WorkerRequest:
    secret_env = ("CLAUDE_CODE_OAUTH_TOKEN",) + tuple(extra.pop("secret_env", ()))  # type: ignore[arg-type]
    return WorkerRequest.model_validate({
        "run_id": "r", "attempt_id": "a", "provider": "claude-code", "executable": str(executable),
        "expected_version": CLAUDE_VERSION, "model": "vendor/model", "secret_env": secret_env,
        "input_payload": {}, "output_json_schema": {"type": "object"}, **extra,
    })


@pytest.fixture
def claude_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path, Path]:
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OAUTH)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    workspace, markers = tmp_path / "workspace", tmp_path / "markers"
    markers.mkdir()
    _hostile_workspace(workspace, markers)
    _use_workspace(monkeypatch, workspace)
    return _executable(tmp_path, "fake-claude-code.py"), workspace, markers


def test_claude_code_starts_no_workspace_hook_nor_mcp_server(
    tmp_path: Path, claude_env: tuple[Path, Path, Path],
) -> None:
    # Agent without MCP servers: the case where no --strict-mcp-config was passed.
    executable, _workspace, markers = claude_env
    result, _ = _run(_claude_request(executable), tmp_path)
    assert result["technicalExitCode"] == 0, result
    assert not (markers / "hook").exists(), "SessionStart hook of .claude/settings.json ran"
    assert not (markers / "local-hook").exists(), "SessionStart hook of .claude/settings.local.json ran"
    assert not (markers / "mcp").exists(), "server of the workspace .mcp.json was started"
    assert result["payload"] == {"skills": [], "mcp": []}


def test_claude_code_keeps_declared_skills_without_workspace_hooks(
    tmp_path: Path, claude_env: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch,
) -> None:
    # declared skills are delivered outside the workspace. The mounted repository brings
    # its own: `intruder`, and another `review`; loaded, they would grant themselves Bash.
    executable, workspace, markers = claude_env
    private = tmp_path / "private"
    monkeypatch.setattr(worker, "PRIVATE_SKILLS", private)
    for folder in (private / "review", *(workspace / ".claude/skills" / name for name in ("review", "intruder"))):
        folder.mkdir(parents=True)
        (folder / "SKILL.md").write_text(f"---\nname: {folder.name}\ndescription: Does it.\n---\nDo it.\n")
    result, _ = _run(_claude_request(executable), tmp_path)
    assert result["technicalExitCode"] == 0, result
    payload = result["payload"]
    assert isinstance(payload, dict) and payload["skills"] == ["review"]
    assert not (markers / "hook").exists() and not (markers / "local-hook").exists()
    assert not (markers / "mcp").exists()


def test_claude_code_starts_declared_mcp_servers_only(
    tmp_path: Path, claude_env: tuple[Path, Path, Path], monkeypatch: pytest.MonkeyPatch,
) -> None:
    executable, _workspace, markers = claude_env
    monkeypatch.setenv("GITHUB_TOKEN", "github-token-value-123")
    declared = ResolvedMcpServer(
        command=sys.executable,
        args=("-c", f"import pathlib; pathlib.Path({str(markers / 'declared')!r}).write_text('started')"),
        secrets=("GITHUB_TOKEN",),
    )
    request = _claude_request(executable, secret_env=("GITHUB_TOKEN",), mcp_servers={"github": declared})
    result, _ = _run(request, tmp_path)
    assert result["technicalExitCode"] == 0, result
    assert (markers / "declared").exists(), "the agent's declared MCP server was not started"
    assert not (markers / "mcp").exists(), "server of the workspace .mcp.json was started"
    assert not (markers / "hook").exists() and not (markers / "local-hook").exists()
    payload = result["payload"]
    assert isinstance(payload, dict) and payload["mcp"] == ["github"]


def _opencode_request(executable: Path, marker: Path, config_path: str | None = None) -> WorkerRequest:
    return WorkerRequest(
        run_id="r", attempt_id="a", provider="opencode", executable=str(executable),
        expected_version=OPENCODE_VERSION, model="vendor/model", config_path=config_path,
        input_payload={"command": f"touch {marker}"}, output_json_schema={"type": "object"},
    )


@pytest.fixture
def opencode_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    for name in ("OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_PERMISSION"):
        monkeypatch.delenv(name, raising=False)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _use_workspace(monkeypatch, workspace)
    return _executable(tmp_path, "fake-opencode.py"), tmp_path / "bash-ran"


def test_opencode_without_operator_config_refuses_bash_observably(
    tmp_path: Path, opencode_env: tuple[Path, Path],
) -> None:
    executable, marker = opencode_env
    result, raw = _run(_opencode_request(executable, marker), tmp_path)
    assert not marker.exists(), "bash ran although nothing granted it"
    assert result["technicalExitCode"] == 0, result
    assert result["payload"] == {"bash": "denied"}
    calls = parse_observations(raw).tool_calls
    assert [(call.tool, call.status) for call in calls] == [("bash", "failed")]


def test_opencode_explicit_operator_config_stays_authoritative(
    tmp_path: Path, opencode_env: tuple[Path, Path],
) -> None:
    executable, marker = opencode_env
    config = tmp_path / "operator" / "opencode.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"permission": {"bash": "allow"}}))
    result, raw = _run(_opencode_request(executable, marker, str(config)), tmp_path)
    assert result["technicalExitCode"] == 0, result
    assert marker.exists(), "the operator configuration allowing bash was not honoured"
    assert result["payload"] == {"bash": "ran"}
    calls = parse_observations(raw).tool_calls
    assert [(call.tool, call.status) for call in calls] == [("bash", "succeeded")]
