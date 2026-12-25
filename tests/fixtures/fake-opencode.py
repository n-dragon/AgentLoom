"""Fake `opencode` CLI emulating OpenCode permission resolution in `opencode run` (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut).

Deterministic double, no network, no model. It reproduces the documented rules that
decide whether a tool call is allowed, independently of how the worker configures it:

- Configuration is merged, lowest precedence first: global
  (`$XDG_CONFIG_HOME/opencode/{config.json,opencode.json,opencode.jsonc}`, default
  `~/.config/opencode`), then the file named by `OPENCODE_CONFIG`, then the project
  `opencode.json` of the working directory, then `OPENCODE_CONFIG_CONTENT` (inline JSON).
  `OPENCODE_PERMISSION` (inline JSON) overrides the `permission` key.
- `permission` is either one action for every tool, or an object keyed by tool name
  with `"*"` as fallback; a tool value may itself map command patterns to actions, the
  last matching pattern winning. Without any rule, every tool is `allow`.
- In `opencode run` without `--auto`, nobody can answer an `ask`: this double treats it
  as a rejection that ends the run without an answer, as the real CLI (1.19.5) does.

The "agent" runs one bash command taken from `input.command` in the prompt. Allowed:
the command runs and the `tool_use` part completes. Refused: the part ends with
status `error` and the command never runs. The final text reports what happened.
"""
from __future__ import annotations

import fnmatch
import json
import os
import subprocess
import sys
from pathlib import Path

VERSION = "1.0.0-fake"


def _load(raw: str) -> dict[str, object]:
    try:
        loaded = json.loads(raw)
    except ValueError:
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _file(path: Path) -> dict[str, object]:
    try:
        return _load(path.read_text())
    except OSError:
        return {}


def _merge(base: dict[str, object], extra: dict[str, object]) -> dict[str, object]:
    merged = dict(base)
    for key, value in extra.items():
        current = merged.get(key)
        if isinstance(current, dict) and isinstance(value, dict):
            merged[key] = _merge(current, value)
        else:
            merged[key] = value
    return merged


def _config(cwd: Path) -> dict[str, object]:
    config: dict[str, object] = {}
    xdg = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "opencode"
    for name in ("config.json", "opencode.json", "opencode.jsonc"):
        config = _merge(config, _file(xdg / name))
    if os.environ.get("OPENCODE_CONFIG"):
        config = _merge(config, _file(Path(os.environ["OPENCODE_CONFIG"])))
    config = _merge(config, _file(cwd / "opencode.json"))
    if os.environ.get("OPENCODE_CONFIG_CONTENT"):
        config = _merge(config, _load(os.environ["OPENCODE_CONFIG_CONTENT"]))
    if os.environ.get("OPENCODE_PERMISSION"):
        try:
            config["permission"] = json.loads(os.environ["OPENCODE_PERMISSION"])
        except ValueError:
            pass
    return config


def _action(permission: object, tool: str, command: str) -> str:
    if isinstance(permission, str):
        return permission
    if not isinstance(permission, dict):
        return "allow"
    rule = permission.get(tool, permission.get("*", "allow"))
    if isinstance(rule, str):
        return rule
    if isinstance(rule, dict):
        chosen = permission.get("*", "allow")
        chosen = chosen if isinstance(chosen, str) else "allow"
        for pattern, action in rule.items():
            if fnmatch.fnmatchcase(command, pattern) and isinstance(action, str):
                chosen = action
        return chosen
    return "allow"


def main() -> int:
    if "--version" in sys.argv:
        print(VERSION)
        return 0
    if sys.argv[1:2] != ["run"]:
        return 2
    cwd = Path.cwd()
    try:
        prompt = json.loads(sys.argv[-1])
        command = str(prompt["input"]["command"])
    except (ValueError, KeyError, TypeError):
        command = "true"
    action = _action(_config(cwd).get("permission"), "bash", command)
    part: dict[str, object] = {"callID": "call-1", "tool": "bash",
                               "state": {"status": "running", "input": {"command": command}}}
    print(json.dumps({"type": "tool_use", "part": part}), flush=True)
    if action == "allow" or (action == "ask" and "--auto" in sys.argv):
        subprocess.run(command, shell=True, cwd=cwd, timeout=20, check=False)
        state: dict[str, object] = {"status": "completed", "output": ""}
        bash = "ran"
    else:
        state = {"status": "error",
                 "error": "The user has specified a rule which prevents you from using this specific tool call."}
        bash = "denied"
    print(json.dumps({"type": "tool_use", "part": {**part, "state": state}}), flush=True)
    if action == "ask" and "--auto" not in sys.argv:
        return 0
    print(json.dumps({"type": "text", "part": {"text": json.dumps({"bash": bash})}}), flush=True)
    print(json.dumps({"type": "step_finish", "part": {"reason": "stop"}}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
