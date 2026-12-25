"""Provider command and container-worker protocol tests with deterministic fake CLIs."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import cast

import pytest
from pydantic import ValidationError

from agentengine import ModelDefinition
from agentengine.agent.infrastructure.engines import (
    AcpEngine, AcpEngineConfig, CLIEngine, EngineConfig, EngineContext, EngineError, WorkerRequest,
)
from agentengine.agent.infrastructure.worker import run_worker


@pytest.mark.parametrize(
    ("config_secret_env", "expected"),
    [
        ((), ("CURSOR_API_KEY",)),
        (("CURSOR_API_KEY",), ("CURSOR_API_KEY",)),
        (("CURSOR_API_KEY", "GH_TOKEN"), ("CURSOR_API_KEY", "GH_TOKEN")),
        (("GH_TOKEN",), ("CURSOR_API_KEY", "GH_TOKEN")),
    ],
)
def test_cursor_secret_env_honors_config_and_requires_cursor_api_key(
    config_secret_env: tuple[str, ...], expected: tuple[str, ...],
) -> None:
    engine = CLIEngine(EngineConfig(
        id="cursor", provider="cursor", expected_version="1",
        secret_env=config_secret_env,
    ))
    assert engine.secret_env == expected
    context = EngineContext(
        run_id="r", attempt_id="a", input_payload={"q": "x"},
        output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="cursor", options={"model": "vendor/model"}),
        options={"mode": "ask", "allowWrites": False},
    )
    request = WorkerRequest.model_validate_json(engine.command(context)[3], strict=True)
    assert request.secret_env == expected


@pytest.mark.parametrize("provider", ["codex", "cursor", "opencode", "claude-code"])
def test_engine_builds_typed_worker_request_with_no_secrets(provider: str) -> None:
    from typing import Literal
    kind = cast(Literal["codex", "cursor", "opencode", "claude-code"], provider)
    engine = CLIEngine(EngineConfig(
        id=provider, provider=kind,
        expected_version="1.2.3",
        secret_env=("CODEX_API_KEY",) if provider == "codex" else (),
        instructions="Always return JSON",
    ))
    command = engine.command(EngineContext(
        run_id="run", attempt_id="attempt",
        input_payload={"question": "what?"}, output_json_schema={"type": "object"},
        model=ModelDefinition(
            id="m", provider=provider, options={"model": "vendor/model"},
        ),
    ))
    assert command[:3] == ("python", "-m", "agentengine.agent.infrastructure.worker")
    assert "password_secret_value" not in command[3]
    request = WorkerRequest.model_validate_json(command[3], strict=True)
    assert request.provider == provider
    assert request.output_json_schema == {"type": "object"}
    assert request.expected_version == "1.2.3"


@pytest.mark.parametrize("provider", ["cursor", "opencode"])
def test_agent_prompt_replaces_legacy_instructions(provider: str) -> None:
    from typing import Literal

    kind = cast(Literal["cursor", "opencode"], provider)
    engine = CLIEngine(EngineConfig(
        id=provider, provider=kind, expected_version="1", instructions="common",
    ))
    for prompt, expected in (
        ("agent one", ("common", "agent one")),
        ("agent two", ("common", "agent two")),
        (None, ("common", "legacy")),
        ("", ("common",)),
    ):
        command = engine.command(EngineContext(
            run_id="run", attempt_id="attempt", input_payload={"question": "unchanged"},
            output_json_schema={"type": "object"},
            model=ModelDefinition(id="m", provider=provider, options={"model": "vendor/model"}),
            agent_prompt=prompt, options={"instructions": "legacy"},
        ))
        request = WorkerRequest.model_validate_json(command[3], strict=True)
        assert request.instructions == expected
        assert request.input_payload == {"question": "unchanged"}


def test_engine_rejects_provider_mismatch_or_unsafe_options() -> None:
    engine = CLIEngine(EngineConfig(
        id="cursor", provider="cursor", expected_version="1",
    ))
    context = EngineContext(
        run_id="r", attempt_id="a", input_payload={},
        output_json_schema={"type": "string"},
        model=ModelDefinition(id="m", provider="cursor", options={"model": "vendor/model"}),
        options={"mode": "ask", "allowWrites": True},
    )
    with pytest.raises((EngineError, ValidationError)):
        engine.command(context)
    wrong = EngineContext(
        run_id="r", attempt_id="a", input_payload={},
        output_json_schema={"type": "string"},
        model=ModelDefinition(id="m", provider="codex", options={"model": "vendor/model"}),
    )
    with pytest.raises(EngineError):
        engine.command(wrong)


def _fake_cli(path: Path) -> None:
    code = r'''#!/usr/bin/env python3
import json
import os
import sys
if "--version" in sys.argv:
    print("1.2.3")
    sys.exit(0)
provider = "cursor" if "--print" in sys.argv else "claude-code" if "-p" in sys.argv else "opencode"
# The mock is deterministic and emits the same documented provider envelopes.
# Its final business payload is JSON text, not already typed Python.
payload = json.dumps({"approved": True, "score": 3})
if "--json" in sys.argv:
    print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": payload}}))
    print(json.dumps({"type": "turn.completed"}))
elif provider in ("cursor", "claude-code"):
    print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": payload}))
else:
    print(json.dumps({"type": "step_start", "part": {}}))
    print(json.dumps({"type": "text", "part": {"text": "running a tool"}}))
    print(json.dumps({"type": "step_finish", "part": {"reason": "tool-calls"}}))
    print(json.dumps({"type": "step_start", "part": {}}))
    print(json.dumps({"type": "text", "part": {"text": payload}}))
    print(json.dumps({"type": "step_finish", "part": {"reason": "stop"}}))
'''
    path.write_text(code)
    path.chmod(0o700)


@pytest.mark.parametrize("provider", ["codex", "cursor", "opencode", "claude-code"])
def test_mocked_cli_worker_returns_structured_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: str,
) -> None:
    from typing import Literal
    executable = tmp_path / "fake-agent"
    _fake_cli(executable)
    # Secrets exist in the worker's isolated env, but are never serialized
    # in output or argv. A secret-like substring in provider text would fail.
    monkeypatch.setenv("FAKE_PROVIDER", provider)
    if provider == "codex":
        monkeypatch.setenv("CODEX_API_KEY", "secret_token_for_testing")
    if provider == "cursor":
        monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    config = EngineConfig(
        id=provider,
        provider=cast(Literal["codex", "cursor", "opencode", "claude-code"], provider),
        expected_version="1.2.3", executable=str(executable),
        secret_env=("CODEX_API_KEY",) if provider == "codex" else (),
    )
    engine = CLIEngine(config)
    context = EngineContext(
        run_id="r", attempt_id="a", input_payload={"prompt": "hello"},
        output_json_schema={"type": "object"},
        model=ModelDefinition(id="model", provider=provider, options={"model": "vendor/model"}),
    )
    request = WorkerRequest.model_validate_json(engine.command(context)[3], strict=True)
    output = tmp_path / "result.json"
    observations = tmp_path / "events.jsonl"
    run_worker(request, output, observations)
    result = json.loads(output.read_text())
    assert result["runId"] == "r" and result["attemptId"] == "a"
    assert result["payload"] == {"approved": True, "score": 3}
    assert result["technicalExitCode"] == 0
    assert "secret_token_for_testing" not in output.read_text()
    assert json.loads(observations.read_text())["kind"] == "session"


@pytest.mark.parametrize("raw", [
    "not valid json",
    'Summary:\n{"status": "ok"}\nThanks.',  # prose after the object
    'Quoted {"a": 1} in prose.\nEnd.',
    'Summary:\n```json\n{"score": NaN}\n```',
    'Summary:\n{"score": NaN}',
    '{"score": NaN}',
    '{"score": Infinity}',
    '{"score": -Infinity}',
    '{"score": 1e400}',
])
def test_worker_rejects_non_json_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str,
) -> None:
    # PY-WORKER-INVALID-JSON-ENVELOPE
    executable = tmp_path / "fake-agent"
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys,json\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n"
        "else:\n print(json.dumps({'type':'result','subtype':'success','is_error':False,"
        f"'result':{raw!r}}}))\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    request = WorkerRequest(
        provider="cursor", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a", mode="ask",
        secret_env=("CURSOR_API_KEY",), input_payload={}, output_json_schema={"type": "object"},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    result = json.loads(output.read_text())
    assert result["outputFormatError"] == "invalid_json"
    assert result["payload"] is None
    assert result["runId"] == "r" and result["attemptId"] == "a"
    assert result["technicalExitCode"] == 0
    assert not output.with_suffix(".json.tmp").exists()


def test_worker_tool_metadata_never_exposes_command_args() -> None:
    from agentengine.agent.infrastructure.worker import _tool_events
    request = WorkerRequest(
        run_id="r", attempt_id="a", provider="cursor",
        executable="agent", expected_version="1", model="vendor/model",
        mode="ask", secret_env=("CURSOR_API_KEY",),
        input_payload={}, output_json_schema={"type": "object"},
    )
    raw = b"\n".join((
        json.dumps({
            "type": "tool_call", "subtype": "started", "call_id": "call1",
            "tool_call": {"ReadToolCall": {"path": "/private/secrets"}},
        }).encode(),
        json.dumps({
            "type": "tool_call", "subtype": "completed", "call_id": "call1",
            "tool_call": {"ReadToolCall": {"result": "hidden-output " + "ghp_" + "C" * 36}},
        }).encode(),
    ))
    events = _tool_events(request, raw)
    assert [e["kind"] for e in events] == ["tool_started", "tool_finished"]
    assert events[0]["tool"] == "Read"
    assert events[1]["status"] == "unknown"
    assert "private" not in json.dumps(events)
    # Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise: the result only as a redacted, bounded excerpt, never raw.
    assert events[1]["resultExcerpt"] == "hidden-output [REDACTED]"
    assert "ghp_" not in json.dumps(events)


@pytest.mark.parametrize(("provider", "exit_status"), [
    ("claude-code", 0), ("cursor", 1), ("opencode", 0), ("codex", 1),
])
@pytest.mark.parametrize(("status", "expected"), [(402, 27), (429, 27), (401, 28), (500, 22)])
def test_worker_classifies_provider_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    provider: str, exit_status: int, status: int, expected: int,
) -> None:
    secret = "private_provider_diagnostic"
    diagnostic = f"API Error: {status} {secret}"
    events = {
        "claude-code": {
            "type": "result", "is_error": True, "api_error_status": status, "result": secret,
        },
        "cursor": {"type": "system", "message": secret},
        "opencode": {
            "type": "error", "error": {
                "name": "APIError", "data": {"statusCode": status, "message": secret},
            },
        },
        "codex": {"type": "turn.failed", "error": {"message": f"unexpected status {status}: {secret}"}},
    }
    executable = tmp_path / "fake-agent"
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n sys.exit(0)\n"
        f"print({json.dumps(events[provider])!r})\n"
        + (f"print({diagnostic!r}, file=sys.stderr)\n"
           "print('x' * 200_000, file=sys.stderr)\n" if provider == "cursor" else "")
        + f"sys.exit({exit_status})\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", secret)
    monkeypatch.setenv("CODEX_API_KEY", secret)
    credentials = {"cursor": ("CURSOR_API_KEY",), "codex": ("CODEX_API_KEY",)}
    request = WorkerRequest.model_validate({
        "provider": provider, "executable": str(executable), "expected_version": "1.2.3",
        "model": "vendor/model", "run_id": "r", "attempt_id": "a",
        "mode": "ask" if provider == "cursor" else None,
        "secret_env": credentials.get(provider, ()),
        "input_payload": {}, "output_json_schema": {},
    })
    output = tmp_path / "result.json"
    observations = tmp_path / "events"
    run_worker(request, output, observations)
    assert json.loads(output.read_text()) == {
        "runId": "r", "attemptId": "a", "payload": None, "technicalExitCode": expected,
    }
    assert json.loads(observations.read_text())["kind"] == "session"
    assert secret not in observations.read_text()
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("stderr", ["request ID 429", "API Error: 403 Forbidden"])
def test_worker_does_not_classify_ambiguous_cursor_diagnostic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stderr: str,
) -> None:
    executable = tmp_path / "fake-agent"
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n sys.exit(0)\n"
        "print('{\"type\":\"assistant\",\"message\":\"API Error: 429\"}')\n"
        f"print({stderr!r}, file=sys.stderr)\nsys.exit(1)\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", "private_provider_diagnostic")
    request = WorkerRequest(
        provider="cursor", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a", mode="ask",
        secret_env=("CURSOR_API_KEY",), input_payload={}, output_json_schema={},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    assert json.loads(output.read_text())["technicalExitCode"] == 22


def test_worker_uses_final_claude_result_after_internal_retry(tmp_path: Path) -> None:
    executable = tmp_path / "claude"
    executable.write_text(
        "#!/usr/bin/env python3\nimport json, sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n sys.exit(0)\n"
        "print(json.dumps({'type':'system','subtype':'api_retry','api_error_status':429}))\n"
        "print(json.dumps({'type':'result','subtype':'success','is_error':False,'result':'{}'}))\n"
    )
    executable.chmod(0o700)
    request = WorkerRequest(
        provider="claude-code", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a",
        input_payload={}, output_json_schema={},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    assert json.loads(output.read_text())["technicalExitCode"] == 0


@pytest.mark.parametrize("leaks_secret", [False, True])
def test_worker_observations_visible_before_exit_and_retained_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leaks_secret: bool,
) -> None:
    from agentengine.agent.domain.observations import parse_observations
    observations = tmp_path / "events.jsonl"
    executable = tmp_path / "fake-opencode"
    secret = "private_tool_secret"
    monkeypatch.setenv("TEST_TOKEN", secret)
    event = {"type": "tool_use", "part": {"callID": "c1", "tool": "bash",
             "state": {"status": "running", "input": {"command": "private-argument"}}}}
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys, time, pathlib\n"
        "if '--version' in sys.argv:\n print('1')\n sys.exit(0)\n"
        + f"print({json.dumps(event)!r}, flush=True)\n"
        + f"p = pathlib.Path({str(observations)!r})\n"
        + "for _ in range(200):\n"
        + " if p.exists() and 'tool_started' in p.read_text(): break\n"
        + " time.sleep(0.01)\n"
        + "else: sys.exit(1)\n"
        + (f"print({secret!r}, flush=True)\n" if leaks_secret else "")
    )
    executable.chmod(0o700)
    request = WorkerRequest(
        run_id="r", attempt_id="a", provider="opencode", executable=str(executable),
        expected_version="1", model="vendor/model", secret_env=("TEST_TOKEN",),
        input_payload={}, output_json_schema={"type": "object"},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, observations)
    assert json.loads(output.read_text())["technicalExitCode"] == (25 if leaks_secret else 23)
    raw = observations.read_text()
    parsed = parse_observations(raw)
    assert len(parsed.tool_calls) == 1
    assert parsed.tool_calls[0].tool == "bash"
    assert parsed.tool_calls[0].status == "unfinished"
    assert "private-argument" not in raw and secret not in raw


def _cursor_stream(tmp_path: Path, events: list[dict[str, object]]) -> dict[str, object]:
    # PY-CURSOR-LAST-ASSISTANT-MESSAGE (Moteur Cursor : contract_invalid car 'result' concatène tout le texte de la session au lieu du dernier message)
    executable = tmp_path / "fake-agent"
    lines = "\n".join(json.dumps(event) for event in events)
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n"
        f"else:\n print({lines!r})\n"
    )
    executable.chmod(0o700)
    request = WorkerRequest(
        provider="cursor", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a", mode="ask",
        secret_env=("CURSOR_API_KEY",), input_payload={}, output_json_schema={"type": "object"},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    return cast(dict[str, object], json.loads(output.read_text()))


def _assistant(text: str) -> dict[str, object]:
    return {"type": "assistant", "message": {
        "role": "assistant", "content": [{"type": "text", "text": text}],
    }}


def test_cursor_output_is_last_assistant_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    final = json.dumps({"status": "ok"})
    result = _cursor_stream(tmp_path, [
        _assistant("I will list files."),
        {"type": "tool_call", "subtype": "started", "call_id": "c1",
         "tool_call": {"ShellToolCall": {}}},
        {"type": "tool_call", "subtype": "completed", "call_id": "c1",
         "tool_call": {"ShellToolCall": {}}},
        _assistant(final),
        {"type": "result", "subtype": "success", "is_error": False,
         "result": "I will list files.\n" + final},
    ])
    assert result["payload"] == {"status": "ok"}
    assert result.get("outputFormatError") is None
    assert result["technicalExitCode"] == 0


def test_cursor_output_falls_back_to_result_without_assistant_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    result = _cursor_stream(tmp_path, [
        {"type": "result", "subtype": "success", "is_error": False,
         "result": json.dumps({"status": "ok"})},
    ])
    assert result["payload"] == {"status": "ok"}
    assert result["technicalExitCode"] == 0


def test_cursor_error_result_fails_despite_assistant_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    result = _cursor_stream(tmp_path, [
        _assistant(json.dumps({"status": "ok"})),
        {"type": "result", "subtype": "error", "is_error": True, "result": "boom"},
    ])
    assert result["payload"] is None
    assert result["technicalExitCode"] == 22
_CURSOR_PERMISSIONS = {"allow": ["Shell(git)", "Shell(ls)", "Write(**)"], "deny": []}
_RECORDING_CURSOR = r'''#!/usr/bin/env python3
import json
import os
import sys
if "--version" in sys.argv:
    print("1.2.3")
    sys.exit(0)
path = os.path.join(os.getcwd(), ".cursor", "cli.json")
with open(path) as file:
    config = json.load(file)
with open(RECORD, "w") as file:
    json.dump({
        "argv": sys.argv[1:-1], "config": config,
        "mode": oct(os.stat(path).st_mode & 0o777),
    }, file)
print(json.dumps({
    "type": "result", "subtype": "success", "is_error": False,
    "result": json.dumps({"ok": True}),
}))
'''


def _cursor_context(options: dict[str, object]) -> EngineContext:
    return EngineContext(
        run_id="r", attempt_id="a", input_payload={"prompt": "hello"},
        output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="cursor", options={"model": "vendor/model"}),
        options=options,
    )


def test_cursor_trust_and_permissions_write_cli_json_without_force(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Moteur Cursor inutilisable en écriture quand « Run Everything » est désactivé par l'équipe (--force refusé) : besoin de --trust + permissions: a team with "Run Everything" disabled refuses --force; --trust and
    # a project cli.json are the compatible path.
    executable = tmp_path / "fake-agent"
    record = tmp_path / "record.json"
    executable.write_text(_RECORDING_CURSOR.replace("RECORD", repr(str(record))))
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    engine = CLIEngine(EngineConfig(
        id="cursor", provider="cursor", expected_version="1.2.3", executable=str(executable),
    ))
    command = engine.command(_cursor_context(
        {"mode": "agent", "trust": True, "permissions": _CURSOR_PERMISSIONS},
    ))
    request = WorkerRequest.model_validate_json(command[3], strict=True)
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    assert json.loads(output.read_text())["payload"] == {"ok": True}
    seen = json.loads(record.read_text())
    assert "--trust" in seen["argv"] and "--force" not in seen["argv"]
    assert "--mode" not in seen["argv"]
    assert seen["config"] == {"permissions": _CURSOR_PERMISSIONS}
    assert seen["mode"] == "0o600"


def test_cursor_new_options_are_omitted_when_unused() -> None:
    # A worker image older than Moteur Cursor inutilisable en écriture quand « Run Everything » est désactivé par l'équipe (--force refusé) : besoin de --trust + permissions still accepts requests without them.
    engine = CLIEngine(EngineConfig(id="cursor", provider="cursor", expected_version="1"))
    command = engine.command(_cursor_context({"mode": "agent", "allowWrites": True}))
    encoded = json.loads(command[3])
    assert "trust" not in encoded and "cursor_permissions" not in encoded


@pytest.mark.parametrize("options", [
    {"mode": "agent", "trust": "yes"},
    {"mode": "ask", "permissions": _CURSOR_PERMISSIONS},
    {"mode": "agent", "permissions": {"allow": ["Shell(git)"], "extra": []}},
    {"mode": "agent", "permissions": {"allow": "Shell(git)"}},
    {"mode": "agent", "permissions": {"allow": ["Shell(git)", "Shell(git)"]}},
    {"mode": "agent", "permissions": {"allow": ["git"]}},
    {"mode": "agent", "permissions": {"allow": ["Shell(a\nb)"]}},
    {"mode": "agent", "permissions": {"deny": [1]}},
    {"mode": "agent", "permissions": ["Shell(git)"]},
])
def test_cursor_rejects_invalid_trust_or_permissions(options: dict[str, object]) -> None:
    engine = CLIEngine(EngineConfig(id="cursor", provider="cursor", expected_version="1"))
    with pytest.raises((EngineError, ValidationError)):
        engine.command(_cursor_context(options))


def test_trust_and_permissions_are_cursor_only() -> None:
    engine = CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="1", secret_env=("CODEX_API_KEY",),
    ))
    context = EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={},
        model=ModelDefinition(id="m", provider="codex", options={"model": "vendor/model"}),
        options={"trust": True},
    )
    with pytest.raises(EngineError):
        engine.command(context)
    with pytest.raises((EngineError, ValidationError)):
        WorkerRequest(
            run_id="r", attempt_id="a", provider="codex", executable="codex",
            expected_version="1", model="m", secret_env=("CODEX_API_KEY",),
            input_payload={}, output_json_schema={}, trust=True,
        )


_POLICY = (
    "Error: Your team administrator has disabled the 'Run Everything' option.\n"
    "Please run without '--force' to approve commands individually, "
    "or contact your administrator to enable this feature."
)


@pytest.mark.parametrize(("stream", "message", "expected"), [
    ("stderr", _POLICY, 29),
    ("stdout", _POLICY, 29),
    ("stderr", "Workspace Trust Required\nPass --trust, --yolo, or -f to trust this workspace.", 30),
    ("stdout", "│ Workspace Trust Required │", 30),
    ("stdout", '{"type":"assistant","message":"Workspace Trust Required"}', 22),
])
def test_worker_classifies_cursor_policy_and_trust_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    stream: str, message: str, expected: int,
) -> None:
    executable = tmp_path / "fake-agent"
    target = "sys.stderr" if stream == "stderr" else "sys.stdout"
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n sys.exit(0)\n"
        f"print({message!r}, file={target})\nsys.exit(1)\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", "private_provider_diagnostic")
    request = WorkerRequest(
        provider="cursor", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a", mode="agent", allow_writes=True,
        secret_env=("CURSOR_API_KEY",), input_payload={}, output_json_schema={},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    assert json.loads(output.read_text()) == {
        "runId": "r", "attemptId": "a", "payload": None, "technicalExitCode": expected,
    }
    assert capsys.readouterr() == ("", "")


def _cursor_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str) -> dict[str, object]:
    executable = tmp_path / "fake-agent"
    executable.write_text(
        "#!/usr/bin/env python3\nimport sys,json\n"
        "if '--version' in sys.argv:\n print('1.2.3')\n"
        "else:\n print(json.dumps({'type':'result','subtype':'success','is_error':False,"
        f"'result':{raw!r}}}))\n"
    )
    executable.chmod(0o700)
    monkeypatch.setenv("CURSOR_API_KEY", "secret_token_for_testing")
    request = WorkerRequest(
        provider="cursor", executable=str(executable), expected_version="1.2.3",
        model="vendor/model", run_id="r", attempt_id="a", mode="ask",
        secret_env=("CURSOR_API_KEY",), input_payload={}, output_json_schema={"type": "object"},
    )
    output = tmp_path / "result.json"
    run_worker(request, output, tmp_path / "events")
    return cast(dict[str, object], json.loads(output.read_text()))


@pytest.mark.parametrize("raw", [
    'Work complete.\n\n**Summary:** done.\n\n{"status": "ok", "nested": {"a": [1, 2]}}\n',
    'Work complete.\n```json\n{"status": "ok", "nested": {"a": [1, 2]}}\n```\n',
    'Work complete.\n```\n{"status": "ok", "nested": {"a": [1, 2]}}\n```',
    'Seen {"x": 1} earlier.\n  {"status": "ok",\n   "nested": {"a": [1, 2]}}',
    'Done. {"status": "ok", "nested": {"a": [1, 2]}}',
    'Example:\n```json\n{"x": 1}\n```\nResult:\n```json\n{"status": "ok", "nested": {"a": [1, 2]}}\n```',
])
def test_worker_accepts_a_json_object_ending_the_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw: str,
) -> None:
    # accept a trailing JSON object after prose in the final message: models add prose before the requested JSON despite the prompt.
    result = _cursor_result(tmp_path, monkeypatch, raw)
    assert "outputFormatError" not in result
    assert result["payload"] == {"status": "ok", "nested": {"a": [1, 2]}}


def test_worker_secret_scan_covers_the_prose_before_the_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _cursor_result(tmp_path, monkeypatch, 'token secret_token_for_testing\n{"status": "ok"}')
    assert result["payload"] is None
    assert result["technicalExitCode"] == 25


def test_worker_accepts_a_final_object_with_many_line_start_children(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    items = ",\n".join('{"i": %d}' % i for i in range(100))
    result = _cursor_result(tmp_path, monkeypatch, f'Summary.\n{{"items": [\n{items}\n]}}')
    assert "outputFormatError" not in result
    assert len(cast(dict[str, list[object]], result["payload"])["items"]) == 100



def _pool_context(provider: str, model: str, secrets: tuple[str, ...]) -> EngineContext:
    return EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={},
        model=ModelDefinition(id="m", provider=provider, options={"model": model}), secret_env=secrets,
    )


def test_attempt_secrets_outside_engine_pool_are_refused() -> None:
    """Inject worker secrets from agent allowed_secrets (engine secret_env as pool): the runtime may only pick secret names from the engine's pool, for CLI and ACP engines."""
    cli = CLIEngine(EngineConfig(id="cx", provider="codex", expected_version="1", secret_env=("CODEX_API_KEY",)))
    acp = AcpEngine(AcpEngineConfig(id="acp", executable="agent", expected_version="1", secret_env=("TOKEN",)))
    for engine, provider, model in ((cli, "codex", "gpt-5"), (acp, "acp", "default")):
        with pytest.raises(EngineError, match="engine_secret_names_invalid"):
            engine.command(_pool_context(provider, model, ("OTHER",)))
    request = json.loads(acp.command(_pool_context("acp", "default", ()))[-1])
    assert request.get("secret_env", []) == []


def test_codex_agent_allowing_no_secret_of_the_pool_is_refused() -> None:
    """Inject worker secrets from agent allowed_secrets (engine secret_env as pool): Codex needs at least one of its secrets; none allowed is refused before any start."""
    cli = CLIEngine(EngineConfig(id="cx", provider="codex", expected_version="1", secret_env=("CODEX_API_KEY",)))
    # Refused by the worker request model: the runner reports `engine_request_invalid`.
    with pytest.raises(ValidationError, match="engine_config_invalid"):
        cli.command(_pool_context("codex", "gpt-5", ()))
