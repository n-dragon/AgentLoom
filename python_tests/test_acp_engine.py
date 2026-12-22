"""Moteur ACP (Agent Client Protocol) : le worker devient client ACP / ACP engine — the worker is an ACP client of a deterministic fixture agent."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from agentengine import AcpEngine, AcpEngineConfig, CLIEngine, EngineConfig, EngineContext, ModelDefinition
from agentengine.agent.infrastructure.engines import EngineError, WorkerRequest
from agentengine.agent.infrastructure.worker import run_worker

FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "acp-agent-fixture.py"


def _request(source: str, **changes: object) -> WorkerRequest:
    fields: dict[str, object] = dict(
        provider="acp", executable=sys.executable, args=(str(FIXTURE),), expected_version="fixture-1.0",
        model="default", run_id="r", attempt_id="a",
        input_payload={"source": source}, output_json_schema={"type": "object"},
    )
    return WorkerRequest.model_validate({**fields, **changes})


def _run(tmp_path: Path, request: WorkerRequest) -> tuple[dict[str, object], list[dict[str, object]]]:
    output, observations = tmp_path / "result.json", tmp_path / "events.jsonl"
    run_worker(request, output, observations)
    events = [json.loads(line) for line in observations.read_text().splitlines()] if observations.exists() else []
    return json.loads(output.read_text()), events


def test_acp_session_returns_the_final_assistant_message(tmp_path: Path) -> None:
    result, _ = _run(tmp_path, _request("plain"))
    assert result["technicalExitCode"] == 0 and "outputFormatError" not in result
    payload = result["payload"]
    assert isinstance(payload, dict) and payload["approved"] is True and payload["model"] == "builtin"
    # The agent runs in the attempt's private work directory, like the CLI engines.
    assert payload["cwd"].endswith("/work")


@pytest.mark.parametrize("policy,expected,status", [
    ("reject", "no", "failed"), ("allow", "yes", "succeeded"),
])
def test_permission_requests_are_answered_by_policy_and_tools_are_observed(
    tmp_path: Path, policy: str, expected: str, status: str,
) -> None:
    result, events = _run(tmp_path, _request("tool", permission_policy=policy))
    payload = result["payload"]
    # Rejected by default; `allow` grants once, never the broader `allow_always`.
    # Text emitted before the tool call is not part of the final answer.
    assert isinstance(payload, dict) and payload["permission"] == expected and payload["approved"] is True
    tools = [event for event in events if event["kind"] in ("tool_started", "tool_finished")]
    assert [event["kind"] for event in tools] == ["tool_started", "tool_finished"]
    assert tools[0]["tool"] == "execute" and tools[1]["status"] == status
    assert "git status" not in json.dumps(events)


@pytest.mark.parametrize("grouped", ["0", "1"])
def test_model_is_selected_through_the_session_config_option(tmp_path: Path, grouped: str) -> None:
    # ACP v1 lists select values flat or in groups: both forms are read.
    agent = _wrapper(tmp_path, FIXTURE_MODELS="vendor/small,vendor/large", FIXTURE_GROUPED=grouped)
    result, _ = _run(tmp_path, _request("plain", model="vendor/large", executable=str(agent), args=()))
    assert result["technicalExitCode"] == 0
    assert isinstance(result["payload"], dict) and result["payload"]["model"] == "vendor/large"


def _wrapper(tmp_path: Path, **env: str) -> Path:
    """Agent executable with fixed fixture settings (the worker passes no ambient variable)."""
    path = tmp_path / "acp-agent"
    exports = "".join(f"export {key}={value!r}\n" for key, value in env.items())
    path.write_text(f"#!/bin/sh\n{exports}exec {sys.executable!r} {str(FIXTURE)!r}\n", encoding="utf-8")
    path.chmod(0o700)
    return path


@pytest.mark.parametrize("source,changes,env,code", [
    ("plain", {"expected_version": "other-2.0"}, {}, 21),       # pinned agent version, from the handshake
    ("plain", {"model": "vendor/unknown"}, {"FIXTURE_MODELS": "vendor/small"}, 22),  # model not offered
    ("plain", {"model": "vendor/large"}, {}, 22),                # agent without model option
    ("plain", {"model": "vendor/large"},                         # change accepted but not applied
     {"FIXTURE_MODELS": "vendor/small,vendor/large", "FIXTURE_STICKY": "1"}, 22),
    ("refuse", {}, {}, 22),                                      # turn not completed
    ("auth", {}, {}, 28),                                        # authentication required
])
def test_acp_failures_have_stable_codes_and_no_payload(
    tmp_path: Path, source: str, changes: dict[str, object], env: dict[str, str], code: int,
) -> None:
    request = _request(source, executable=str(_wrapper(tmp_path, **env)), args=(), **changes)
    result, _ = _run(tmp_path, request)
    assert result["technicalExitCode"] == code and result["payload"] is None


def test_session_config_puts_the_agent_in_a_mode_that_asks_before_acting(tmp_path: Path) -> None:
    # The fixture opens its session in `auto` mode, where it would act without asking.
    agent = _wrapper(tmp_path, FIXTURE_AUTO="1")
    result, events = _run(tmp_path, _request(
        "tool", executable=str(agent), args=(), session_config={"mode": "default"},
    ))
    payload = result["payload"]
    assert result["technicalExitCode"] == 0
    assert isinstance(payload, dict) and payload["permission"] == "no"
    assert [event["status"] for event in events if event["kind"] == "tool_finished"] == ["failed"]


@pytest.mark.parametrize("session_config,env", [
    ({}, {"FIXTURE_AUTO": "1"}),                                           # agent mode left implicit
    ({"effort": "high"}, {"FIXTURE_AUTO": "1"}),                           # idem, another option set
    ({"other": "x", "mode": "default"}, {"FIXTURE_AUTO": "1"}),            # option not offered
    ({"mode": "yolo"}, {"FIXTURE_AUTO": "1"}),                             # value not offered
    ({"mode": "default"}, {"FIXTURE_AUTO": "1", "FIXTURE_STICKY": "1"}),   # accepted but not applied
    ({"mode": "default", "effort": "high"},                                # a later change resets the mode
     {"FIXTURE_AUTO": "1", "FIXTURE_RESET": "1"}),
    ({"model": "vendor/small"}, {"FIXTURE_MODELS": "vendor/small"}),       # the model is not a session option
])
def test_session_config_not_applied_fails_before_the_prompt(
    tmp_path: Path, session_config: dict[str, str], env: dict[str, str],
) -> None:
    prompts = tmp_path / "prompts.log"
    agent = _wrapper(tmp_path, FIXTURE_PROMPT_LOG=str(prompts), **env)
    result, events = _run(tmp_path, _request("tool", executable=str(agent), args=(), session_config=session_config))
    assert result["technicalExitCode"] == 22 and result["payload"] is None
    assert not prompts.exists()
    assert not [event for event in events if str(event["kind"]).startswith("tool_")]


def test_model_and_session_options_all_hold_before_the_prompt(tmp_path: Path) -> None:
    prompts = tmp_path / "prompts.log"
    # A boolean `model` option listed first is skipped: the model selector is the first `select` one.
    agent = _wrapper(tmp_path, FIXTURE_PROMPT_LOG=str(prompts), FIXTURE_AUTO="1", FIXTURE_BOOL_MODEL="1",
                     FIXTURE_MODELS="vendor/small,vendor/large")
    result, _ = _run(tmp_path, _request(
        "plain", executable=str(agent), args=(), model="vendor/large",
        session_config={"mode": "default", "effort": "high"},
    ))
    assert result["technicalExitCode"] == 0
    assert isinstance(result["payload"], dict) and result["payload"]["model"] == "vendor/large"
    assert prompts.read_text() == "prompt\n"


def test_agent_that_exits_or_speaks_garbage_fails_the_attempt(tmp_path: Path) -> None:
    for name, body in (("silent", "exit 0"), ("garbage", "echo not-json; sleep 5")):
        path = tmp_path / name
        path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
        path.chmod(0o700)
        folder = tmp_path / f"out-{name}"
        folder.mkdir()
        result, _ = _run(folder, _request("plain", executable=str(path), args=()))
        assert result["technicalExitCode"] == 22 and result["payload"] is None


def test_non_json_answer_is_a_contract_error_not_an_engine_failure(tmp_path: Path) -> None:
    result, _ = _run(tmp_path, _request("text"))
    assert result["technicalExitCode"] == 0 and result["outputFormatError"] == "invalid_json"


def test_secret_in_the_answer_fails_the_attempt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AGENT_TOKEN", "builtin")  # the fixture echoes its model name: "builtin"
    result, _ = _run(tmp_path, _request("plain", secret_env=("AGENT_TOKEN",)))
    assert result["technicalExitCode"] == 25 and result["payload"] is None


def test_acp_engine_configuration_and_command() -> None:
    with pytest.raises(EngineError):
        EngineConfig(id="acp", provider="acp", expected_version="1")  # type: ignore[arg-type]
    with pytest.raises(EngineError):
        AcpEngineConfig(id="acp", executable=" ", expected_version="1")
    engine = AcpEngine(AcpEngineConfig(
        id="opencode-acp", executable="opencode", args=("acp",),
        expected_version="1.2.3", secret_env=("ANTHROPIC_API_KEY",),
    ))
    assert engine.provider == "acp" and engine.secret_env == ("ANTHROPIC_API_KEY",)
    with pytest.raises(EngineError):  # a model of another provider is refused
        engine.command(EngineContext(
            run_id="r", attempt_id="a", input_payload={}, output_json_schema={},
            model=ModelDefinition(id="x", provider="codex", options={"model": "default"}),
        ))
    model = ModelDefinition(id="m", provider="acp", options={"model": "default"})

    def command(options: dict[str, object]) -> WorkerRequest:
        argv = engine.command(EngineContext(
            run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
            model=model, options=options,
        ))
        assert argv[:3] == ("python", "-m", "agentengine.agent.infrastructure.worker")
        return WorkerRequest.model_validate_json(argv[3], strict=True)

    request = command({})
    assert (request.provider, request.executable, request.args) == ("acp", "opencode", ("acp",))
    assert request.session_config == {}
    assert request.permission_policy == "reject" and request.secret_env == ("ANTHROPIC_API_KEY",)
    assert command({"permissionPolicy": "allow"}).permission_policy == "allow"
    invalid_options: tuple[dict[str, object], ...] = ({"permissionPolicy": "always"}, {"allowedTools": ["Bash"]})
    for invalid in invalid_options:
        with pytest.raises(EngineError):
            command(invalid)
    # A request of another engine carries no ACP field: older worker images still accept it.
    other = CLIEngine(EngineConfig(id="cc", provider="claude-code", expected_version="1")).command(EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="claude-code", options={"model": "vendor/model"}),
    ))
    assert "permission_policy" not in other[3] and '"args"' not in other[3]


def test_session_config_is_an_engine_setting_validated_early() -> None:
    engine = AcpEngine(AcpEngineConfig(
        id="claude-acp", executable="claude-agent-acp", expected_version="0.115.0",
        session_config={"mode": "default"},
    ))
    argv = engine.command(EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="acp", options={"model": "default"}),
    ))
    assert WorkerRequest.model_validate_json(argv[3], strict=True).session_config == {"mode": "default"}
    invalid: tuple[dict[str, str], ...] = ({"": "x"}, {"mode": " "}, {"mode": "a\0b"}, {f"k{i}": "v" for i in range(17)})
    for config in invalid:
        with pytest.raises(EngineError):
            AcpEngineConfig(id="a", executable="x", expected_version="1", session_config=config)
    codex: dict[str, object] = {
        "provider": "codex", "executable": "codex", "expected_version": "1", "model": "m",
        "run_id": "r", "attempt_id": "a", "input_payload": {}, "output_json_schema": {},
        "secret_env": ("CODEX_API_KEY",),
    }
    WorkerRequest.model_validate(codex)
    with pytest.raises(ValidationError):  # only the ACP engine has session options
        WorkerRequest.model_validate({**codex, "session_config": {"mode": "default"}})
