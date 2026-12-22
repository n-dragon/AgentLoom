"""Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné) : transcript opt-in des tentatives d'agent — masqué, borné, publié aussi en cas d'échec."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Literal

import pytest

from agentengine import ModelDefinition
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, EngineContext, WorkerRequest
from agentengine.agent.domain.observations import (
    MAX_TRANSCRIPT_ENTRIES, MAX_TRANSCRIPT_TEXT, AttemptObservations, parse_observations, stored_observations,
)
from agentengine.agent.infrastructure.worker import run_worker

SECRET = "sk-or-v1-tres-secret-valeur-de-test-0123456789"
Provider = Literal["codex", "cursor", "opencode", "claude-code"]


def _request(executable: Path, provider: Provider, *, transcript: bool, secret_env: tuple[str, ...] = ()) -> WorkerRequest:
    config = EngineConfig(id=provider, provider=provider, expected_version="1.2.3", executable=str(executable),
                          secret_env=secret_env, transcript=transcript)
    context = EngineContext(
        run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider=provider, options={"model": "vendor/model"}))
    return WorkerRequest.model_validate_json(CLIEngine(config).command(context)[3], strict=True)


def _cli(path: Path, body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\nimport json, sys\n"
                    "if '--version' in sys.argv:\n print('1.2.3')\n sys.exit(0)\n" + body)
    path.chmod(0o700)
    return path


def _observations(path: Path) -> AttemptObservations:
    return parse_observations(path.read_text())


def test_transcript_is_opt_in_and_omitted_from_request_when_disabled(tmp_path: Path) -> None:
    cli = tmp_path / "cli"
    off = CLIEngine(EngineConfig(id="c", provider="claude-code", expected_version="1", executable=str(cli)))
    on = CLIEngine(EngineConfig(id="c", provider="claude-code", expected_version="1", executable=str(cli),
                                transcript=True))
    context = EngineContext(run_id="r", attempt_id="a", input_payload={}, output_json_schema={},
                            model=ModelDefinition(id="m", provider="claude-code", options={"model": "x"}))
    # Absent quand désactivé : une image worker antérieure à Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné) accepte toujours la requête.
    assert "transcript" not in json.loads(off.command(context)[3])
    assert json.loads(on.command(context)[3])["transcript"] is True


def _claude_events(tool_output: str) -> list[dict[str, object]]:
    return [
        {"type": "assistant", "message": {"content": [
            {"type": "text", "text": "Je lis le fichier."},
            {"type": "tool_use", "name": "Read", "input": {"path": "a.txt"}}]}},
        {"type": "user", "message": {"content": [
            {"type": "tool_result", "content": [{"type": "text", "text": tool_output}]}]}},
        {"type": "result", "subtype": "success", "is_error": False, "result": '{"ok": true}'},
    ]


def _run_claude(tmp_path: Path, tool_output: str) -> tuple[dict[str, object], Path]:
    events = _claude_events(tool_output)
    cli = _cli(tmp_path / "cli", "".join(f"print({json.dumps(json.dumps(e))})\n" for e in events))
    request = _request(cli, "claude-code", transcript=True, secret_env=("OPENROUTER_API_KEY",))
    result, observations = tmp_path / "result.json", tmp_path / "obs.jsonl"
    run_worker(request, result, observations)
    return json.loads(result.read_text()), observations


def test_successful_attempt_publishes_transcript(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", SECRET)
    result, observations = _run_claude(tmp_path, f"contenu et jeton tiers ghp_{'A' * 30}")
    assert result["payload"] == {"ok": True} and result["technicalExitCode"] == 0
    obs = _observations(observations)
    assert obs.status == "complete"
    assert [(e.role, e.text) for e in obs.transcript] == [
        ("assistant", "Je lis le fichier."), ("tool", 'Read {"path": "a.txt"}'),
        ("result", "contenu et jeton tiers [REDACTED]")]


def test_secret_in_provider_output_still_fails_but_transcript_is_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", SECRET)
    result, observations = _run_claude(tmp_path, f"clé={SECRET}")
    assert result["payload"] is None and result["technicalExitCode"] == 25  # invariant inchangé
    obs = _observations(observations)
    assert ("result", "clé=[REDACTED]") in [(e.role, e.text) for e in obs.transcript]
    assert SECRET not in observations.read_text()


def test_failed_attempt_still_publishes_transcript_with_stderr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENROUTER_API_KEY", SECRET)
    error = {"type": "error", "error": {"name": "ProviderModelNotFoundError", "data": {"modelID": "x"}}}
    cli = _cli(tmp_path / "cli", f"print({json.dumps(json.dumps(error))})\n"
               f"print('fatal: modèle introuvable, clé {SECRET}', file=sys.stderr)\nsys.exit(1)\n")
    request = _request(cli, "opencode", transcript=True, secret_env=("OPENROUTER_API_KEY",))
    result, observations = tmp_path / "result.json", tmp_path / "obs.jsonl"
    run_worker(request, result, observations)
    assert json.loads(result.read_text())["technicalExitCode"] == 22
    obs = _observations(observations)
    roles = [e.role for e in obs.transcript]
    assert roles == ["error", "stderr"]
    assert "ProviderModelNotFoundError" in obs.transcript[0].text
    assert obs.transcript[1].text == "fatal: modèle introuvable, clé [REDACTED]"
    assert obs.engine_duration_ms is not None
    assert SECRET not in observations.read_text()


def test_failed_attempt_without_opt_in_publishes_nothing(tmp_path: Path) -> None:
    cli = _cli(tmp_path / "cli", "print('boom', file=sys.stderr)\nsys.exit(1)\n")
    request = _request(cli, "opencode", transcript=False)
    observations = tmp_path / "obs.jsonl"
    run_worker(request, tmp_path / "result.json", observations)
    # Since Observations d'agent indisponibles pendant la tentative et absentes en cas d'échec (worker v6.4) the metadata journal is kept on failure; without opt-in it
    # carries no transcript and no engine output.
    if observations.exists():
        assert not _observations(observations).transcript
        assert "boom" not in observations.read_text()


def test_transcript_is_bounded(tmp_path: Path) -> None:
    body = ("for i in range(1000):\n"
            " print(json.dumps({'type': 'text', 'part': {'text': f'message {i} ' + 'x' * 10000}}))\nsys.exit(1)\n")
    request = _request(_cli(tmp_path / "cli", body), "opencode", transcript=True)
    observations = tmp_path / "obs.jsonl"
    run_worker(request, tmp_path / "result.json", observations)
    obs = _observations(observations)
    assert obs.status == "complete"
    assert 0 < len(obs.transcript) <= MAX_TRANSCRIPT_ENTRIES
    assert all(len(e.text) <= MAX_TRANSCRIPT_TEXT for e in obs.transcript)
    assert obs.transcript[-1].role == "note"  # taille maximale atteinte, signalée
    assert len(observations.read_bytes()) <= 524_288


@pytest.mark.parametrize("event", [
    {"v": 1, "kind": "transcript", "seq": 0, "role": "system", "text": "x", "at": 1},
    {"v": 1, "kind": "transcript", "seq": 0, "role": "assistant", "text": 3, "at": 1},
    {"v": 1, "kind": "transcript", "seq": 0, "role": "assistant", "text": "x" * (MAX_TRANSCRIPT_TEXT + 1), "at": 1},
    {"v": 1, "kind": "transcript", "seq": MAX_TRANSCRIPT_ENTRIES, "role": "assistant", "text": "x", "at": 1},
])
def test_invalid_transcript_events_are_rejected(event: dict[str, object]) -> None:
    obs = parse_observations(json.dumps(event))
    assert obs.status == "invalid" and obs.transcript == ()


def test_stored_transcript_round_trips_strictly() -> None:
    obs = parse_observations(json.dumps({"v": 1, "kind": "transcript", "seq": 0, "role": "assistant",
                                         "text": "bonjour", "at": 5}))
    stored = stored_observations(obs.model_dump_json())
    assert stored == obs and stored.transcript[0].at_ms == 5
    # Journaux antérieurs à Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné) : pas de champ transcript, toujours lisibles.
    assert stored_observations('{"status": "complete"}').transcript == ()
