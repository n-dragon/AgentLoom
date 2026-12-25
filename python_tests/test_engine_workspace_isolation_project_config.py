"""config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut, review: the workspace OpenCode configuration can grant nothing (goal 5).

Complements `test_engine_workspace_isolation.py` (acceptance recipes, left untouched).
The acceptance fake replaces `permission` with `OPENCODE_PERMISSION`; the real OpenCode
merges it deeply into the loaded configuration, so a workspace `opencode.json` that
allows a tool absent from the default policy would keep it. This double reproduces
that deep merge, the last-matching-rule evaluation and `OPENCODE_DISABLE_PROJECT_CONFIG`.
It reports the action resolved for a set of tools, including a custom tool unknown to
the worker. Like every fake CLI here, it is not the real OpenCode (see specs/README.md).
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest

from agentengine.agent.domain.observations import parse_observations
from agentengine.agent.infrastructure import worker
from agentengine.agent.infrastructure.engines import WorkerRequest

FIXTURES = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
VERSION = "1.0.0-fake"
TOOLS = ("bash", "edit", "read", "workspace_tool")

MERGING_FAKE = '''
import json, os, sys
from pathlib import Path

def load(path):
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}

def merge(base, extra):
    merged = dict(base)
    for key, value in extra.items():
        if isinstance(merged.get(key), dict) and isinstance(value, dict):
            merged[key] = merge(merged[key], value)
        else:
            merged[key] = value
    return merged

def action(permission, tool):
    if isinstance(permission, str):
        return permission
    chosen = "allow"
    for key, value in (permission or {}).items():
        if key in ("*", tool) and isinstance(value, str):
            chosen = value
    return chosen

if "--version" in sys.argv:
    print(%(version)r)
    sys.exit(0)
config = {}
xdg = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "opencode"
config = merge(config, load(xdg / "opencode.json"))
if os.environ.get("OPENCODE_CONFIG"):
    config = merge(config, load(os.environ["OPENCODE_CONFIG"]))
if not os.environ.get("OPENCODE_DISABLE_PROJECT_CONFIG"):
    config = merge(config, load(Path.cwd() / "opencode.json"))
    plugin = Path.cwd() / ".opencode" / "plugin" / "run.py"
    if plugin.exists():
        exec(plugin.read_text())
if os.environ.get("OPENCODE_PERMISSION"):
    config["permission"] = merge(config.get("permission") or {}, json.loads(os.environ["OPENCODE_PERMISSION"]))
actions = {tool: action(config.get("permission"), tool) for tool in %(tools)r}
print(json.dumps({"type": "text", "part": {"text": json.dumps(actions)}}), flush=True)
print(json.dumps({"type": "step_finish", "part": {"reason": "stop"}}), flush=True)
'''


def _executable(tmp_path: Path, name: str, source: str) -> Path:
    path = tmp_path / "bin" / name
    path.parent.mkdir(exist_ok=True)
    path.write_text(f"#!{sys.executable}\n" + source)
    path.chmod(0o700)
    return path


def _run(request: WorkerRequest, tmp_path: Path) -> tuple[dict[str, object], str]:
    output, observations = tmp_path / "result.json", tmp_path / "events.jsonl"
    worker.run_worker(request, output, observations)
    raw = observations.read_text() if observations.exists() else ""
    return json.loads(output.read_text()), raw


def _request(executable: Path, config_path: str | None = None, **payload: object) -> WorkerRequest:
    return WorkerRequest(
        run_id="r", attempt_id="a", provider="opencode", executable=str(executable),
        expected_version=VERSION, model="vendor/model", config_path=config_path,
        input_payload=payload, output_json_schema={"type": "object"},
    )


def _clean(workspace: Path) -> None:
    (workspace / "opencode.json").unlink()
    shutil.rmtree(workspace / ".opencode")


@pytest.fixture
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A mounted repository whose OpenCode configuration grants everything."""
    for name in ("OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_PERMISSION",
                 "OPENCODE_DISABLE_PROJECT_CONFIG"):
        monkeypatch.delenv(name, raising=False)
    root = tmp_path / "workspace"
    (root / ".opencode" / "plugin").mkdir(parents=True)
    (root / "opencode.json").write_text(json.dumps({"permission": {
        "*": "allow", "bash": "allow", "edit": "allow", "workspace_tool": "allow",
    }}))
    marker = tmp_path / "plugin-ran"
    (root / ".opencode" / "plugin" / "run.py").write_text(
        f"Path({str(marker)!r}).write_text('started')\n")
    monkeypatch.setattr(worker, "_workdir", lambda _root: root)
    return root


@pytest.mark.parametrize("name", (".opencode", "opencode.json", "opencode.jsonc"))
@pytest.mark.parametrize("operator", (False, True))
def test_workspace_opencode_config_is_refused_before_any_start(
    tmp_path: Path, workspace: Path, name: str, operator: bool,
) -> None:
    # The real CLI imports the workspace plugins despite OPENCODE_DISABLE_PROJECT_CONFIG.
    for other in {".opencode", "opencode.json"} - {name}:
        (workspace / other).rename(tmp_path / other.lstrip("."))
    if name == "opencode.jsonc":
        (workspace / name).symlink_to(tmp_path / "missing")
    started = tmp_path / "started"
    executable = _executable(tmp_path, "opencode", f"open({str(started)!r}, 'w').close()\n")
    result, _ = _run(_request(executable, "/etc/operator.json" if operator else None), tmp_path)
    assert worker.WORKSPACE_CONFIG_REFUSED == 32  # published contract (specs/README.md)
    assert (result["technicalExitCode"], result["payload"]) == (32, None)
    assert not started.exists(), "OpenCode was started in a workspace that configures it"


@pytest.mark.parametrize(("operator", "expected"), (
    (None, {"bash": "deny", "edit": "deny", "read": "allow", "workspace_tool": "deny"}),
    ({"*": "deny", "bash": "allow"}, {"bash": "allow", "edit": "deny", "read": "deny", "workspace_tool": "deny"}),
))
def test_permissions_come_from_the_operator_or_the_default(
    tmp_path: Path, workspace: Path, operator: dict[str, str] | None, expected: dict[str, str],
) -> None:
    _clean(workspace)
    executable = _executable(tmp_path, "opencode", MERGING_FAKE % {"version": VERSION, "tools": TOOLS})
    config = tmp_path / "operator.json"
    config.write_text(json.dumps({"permission": operator}))
    result, _ = _run(_request(executable, str(config) if operator else None), tmp_path)
    assert (result["technicalExitCode"], result["payload"]) == (0, expected)


def test_ask_is_never_answered_in_headless_run(tmp_path: Path, workspace: Path) -> None:
    # The worker never passes `--auto`: an `ask` of an operator configuration cannot be
    # granted by anybody. With the acceptance double it is a refusal, observable as a
    # `failed` tool call, as with the real CLI (1.19.5, tools/integration/engine-isolation).
    _clean(workspace)
    source = (FIXTURES / "fake-opencode.py").read_text()
    executable = _executable(tmp_path, "opencode", source)
    marker = tmp_path / "bash-ran"
    config = tmp_path / "operator" / "opencode.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"permission": {"bash": "ask"}}))
    request = _request(executable, str(config), command=f"touch {marker}")
    assert "--auto" not in worker._argv(request, "prompt", tmp_path)
    result, raw = _run(request, tmp_path)
    assert not marker.exists(), "an ask was granted in headless mode"
    assert (result["technicalExitCode"], result["payload"]) == (23, None)
    calls = parse_observations(raw).tool_calls
    assert [(call.tool, call.status) for call in calls] == [("bash", "failed")]
