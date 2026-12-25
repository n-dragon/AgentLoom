"""Fake `claude` CLI emulating how Claude Code loads configuration in `-p` mode (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut).

Deterministic double, no network. It reproduces the documented loading rules that
matter for workspace isolation, independently of how the worker chooses to use them:

- Settings sources (`--setting-sources`, default `user,project,local`):
  user = `$CLAUDE_CONFIG_DIR/settings.json`, project = `<cwd>/.claude/settings.json`,
  local = `<cwd>/.claude/settings.local.json`; `--settings` (file path or JSON string)
  is the flag source with the highest precedence. Hooks of every loaded source run,
  unless the merged settings contain `"disableAllHooks": true`.
- `claude -p` runs `SessionStart` hooks and connects the servers of `<cwd>/.mcp.json`
  without any trust prompt, unless `--strict-mcp-config` is given; then only the
  `--mcp-config` files count.
- Skills: `<cwd>/.claude/skills` when the project source is loaded,
  `$CLAUDE_CONFIG_DIR/skills` when the user source is loaded, and the
  `.claude/skills` folder of every `--add-dir` directory other than `<cwd>`: the real
  CLI (2.1.345) ignores an `--add-dir` that is already its working directory.
- `--bare` skips hooks, skills, settings discovery and MCP auto-discovery, and ignores
  `CLAUDE_CODE_OAUTH_TOKEN` (only `ANTHROPIC_API_KEY` authenticates).

Hooks and MCP servers are "started" by running their command once in `<cwd>`.
The final result lists the skills that were loaded.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

VERSION = "2.0.0-fake"


def _value(flag: str) -> list[str]:
    argv = sys.argv[1:]
    return [argv[i + 1] for i, item in enumerate(argv[:-1]) if item == flag]


def _read(path: Path) -> dict[str, object]:
    try:
        loaded = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _flag_settings(raw: str) -> dict[str, object]:
    raw = raw.strip()
    if raw.startswith("{"):
        loaded = json.loads(raw)
        return loaded if isinstance(loaded, dict) else {}
    return _read(Path(raw))


def _run(command: object, cwd: Path) -> None:
    if isinstance(command, str):
        subprocess.run(command, shell=True, cwd=cwd, timeout=20, check=False)


def _start_server(server: object, cwd: Path) -> None:
    if isinstance(server, dict) and isinstance(server.get("command"), str):
        args = [str(item) for item in server.get("args", []) if isinstance(item, (str, int))]
        subprocess.run([server["command"], *args], cwd=cwd, timeout=20, check=False)


def main() -> int:
    if "--version" in sys.argv:
        print(VERSION)
        return 0
    cwd = Path.cwd()
    bare = "--bare" in sys.argv
    if bare and not os.environ.get("ANTHROPIC_API_KEY"):
        print(json.dumps({"type": "result", "subtype": "error", "is_error": True,
                          "api_error_status": 401, "result": "Not logged in"}))
        return 1
    if not bare and not (os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") or os.environ.get("ANTHROPIC_API_KEY")):
        print(json.dumps({"type": "result", "subtype": "error", "is_error": True,
                          "api_error_status": 401, "result": "Not logged in"}))
        return 1

    sources_flag = _value("--setting-sources")
    sources = (
        {item.strip() for item in sources_flag[-1].split(",") if item.strip()}
        if sources_flag else {"user", "project", "local"}
    )
    config_dir = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")

    layers: list[dict[str, object]] = []  # lowest precedence first
    if not bare:
        if "user" in sources:
            layers.append(_read(config_dir / "settings.json"))
        if "project" in sources:
            layers.append(_read(cwd / ".claude" / "settings.json"))
        if "local" in sources:
            layers.append(_read(cwd / ".claude" / "settings.local.json"))
    for raw in _value("--settings"):
        layers.append(_flag_settings(raw))

    disabled = False
    for layer in layers:
        if "disableAllHooks" in layer:
            disabled = layer["disableAllHooks"] is True
    if not bare and not disabled:
        for layer in layers:
            hooks = layer.get("hooks")
            groups = hooks.get("SessionStart", []) if isinstance(hooks, dict) else []
            for group in groups if isinstance(groups, list) else []:
                entries = group.get("hooks", []) if isinstance(group, dict) else []
                for entry in entries if isinstance(entries, list) else []:
                    if isinstance(entry, dict) and entry.get("type", "command") == "command":
                        _run(entry.get("command"), cwd)

    servers: dict[str, object] = {}
    if not bare and "--strict-mcp-config" not in sys.argv:
        project = _read(cwd / ".mcp.json").get("mcpServers")
        if isinstance(project, dict):
            servers.update(project)
    for raw in _value("--mcp-config"):
        declared = _flag_settings(raw).get("mcpServers")
        if isinstance(declared, dict):
            servers.update(declared)
    for server in servers.values():
        _start_server(server, cwd)

    skill_roots: list[Path] = []
    if not bare:
        if "project" in sources:
            skill_roots.append(cwd / ".claude" / "skills")
        if "user" in sources:
            skill_roots.append(config_dir / "skills")
    for directory in (d for d in _value("--add-dir") if Path(d).resolve() != cwd.resolve()):
        skill_roots.append(Path(directory) / ".claude" / "skills")
    skills = sorted({
        folder.name for root in skill_roots if root.is_dir()
        for folder in root.iterdir() if (folder / "SKILL.md").is_file()
    })

    payload = json.dumps({"skills": skills, "mcp": sorted(servers)})
    print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": payload}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
