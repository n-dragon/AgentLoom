"""A request the worker does not understand (other version) is a certain failure, never a missing result."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from agentengine.agent.infrastructure import worker
from agentengine.agent.infrastructure.backends import _result
from agentengine.agent.infrastructure.engines import WorkerRequest, package_version

REQUEST = WorkerRequest(
    provider="claude-code", executable="claude", expected_version="1.0.0", model="vendor/model",
    run_id="r", attempt_id="a", input_payload={}, output_json_schema={"type": "object"},
)


def _main(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, raw: str) -> tuple[int, Path]:
    path = tmp_path / "result.json"
    monkeypatch.setattr(worker, "RESULT_FILE", path)
    monkeypatch.setattr("sys.argv", ["worker", raw])
    return worker.main(), path


def test_request_with_a_field_of_a_newer_host_is_refused_with_code_31(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    raw = json.dumps({**json.loads(REQUEST.model_dump_json()), "field_of_a_newer_host": True})
    code, path = _main(monkeypatch, tmp_path, raw)
    assert code == 1
    result = _result(path.read_bytes(), "a")
    assert worker.REQUEST_REFUSED == 31  # published contract (specs/README.md), not to be renumbered
    assert (result.run_id, result.payload, result.technical_exit_code) == ("r", None, 31)


@pytest.mark.parametrize("raw", ["not json", "[]", '{"run_id": "r"}', '{"run_id": "", "attempt_id": "a"}'])
def test_request_without_a_readable_identity_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, raw: str,
) -> None:
    code, path = _main(monkeypatch, tmp_path, raw)
    assert code == 1 and not path.exists()


def _raw(**changes: object) -> str:
    return json.dumps({**json.loads(REQUEST.model_dump_json()), **changes})


def test_request_of_a_host_of_another_version_is_refused_with_code_31(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    code, path = _main(monkeypatch, tmp_path, _raw(host_version="0.0.1"))
    assert code == 1
    assert _result(path.read_bytes(), "a").technical_exit_code == 31


def test_request_without_host_version_comes_from_an_older_host_and_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    value = json.loads(REQUEST.model_dump_json())
    del value["host_version"]
    code, path = _main(monkeypatch, tmp_path, json.dumps(value))
    assert code == 1
    assert _result(path.read_bytes(), "a").technical_exit_code == 31


def test_request_of_the_same_version_runs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    ran: list[WorkerRequest] = []
    monkeypatch.setattr(worker, "run_worker", ran.append)
    assert REQUEST.host_version == package_version()  # the host stamps its own version
    code, path = _main(monkeypatch, tmp_path, _raw())
    assert code == 0 and not path.exists()
    assert [request.attempt_id for request in ran] == ["a"]


def test_undetermined_versions_never_match_each_other(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Host and worker both run from sources without an installed package: two revisions could differ."""
    monkeypatch.setattr(worker, "package_version", lambda: "unknown")
    code, path = _main(monkeypatch, tmp_path, _raw(host_version="unknown"))
    assert code == 1
    assert _result(path.read_bytes(), "a").technical_exit_code == 31
