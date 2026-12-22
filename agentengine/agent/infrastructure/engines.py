"""Typed provider engine configurations; prepare commands, never launch on host.

The worker is run *inside* a Podman container or Kubernetes Pod. Every provider
uses allowlisted configuration options with no shell interpolation. Raw provider
output is never typed until the Pydantic boundary validates it.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Literal, Protocol, Mapping, cast

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ...kernel.models import StrictModel
# Re-exported as before the move (old path `agent.engines`, ARCHITECTURE rule 7).
from ..application.ports import EngineContext as EngineContext
from ..application.ports import EngineError as EngineError
from ..application.ports import ExecutionEngine as ExecutionEngine
from ..domain.contracts import AgentDefinition, ModelDefinition
from ..domain.environment import EnvironmentFile
from ..domain.mcp import MCP_SERVER_NAME, ResolvedMcpServer

_PROVIDER = frozenset(("cursor", "opencode", "claude-code", "codex", "acp"))
_ENV = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@/\[\]-]{0,127}$")
_TOOL = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,127}(?:\([^(),\0\r\n]{1,256}\))?$")
# Cursor CLI permission entry, e.g. ``Shell(git)``, ``Write(**)``, ``Read(src/**)``.
_CURSOR_PERMISSION = re.compile(r"^[A-Z][A-Za-z]{0,31}\([^()\0\r\n]{1,256}\)$")
_ENV_RESERVED = re.compile(r"^(?:HOME|PATH|XDG_.*|OTEL_.*|CODEX_HOME|CLAUDE_CONFIG_DIR|OPENCODE_CONFIG)$")


class CursorPermissions(StrictModel):
    """Content of ``work/.cursor/cli.json`` ``permissions`` (Moteur Cursor inutilisable en écriture quand « Run Everything » est désactivé par l'équipe (--force refusé) : besoin de --trust + permissions)."""

    allow: tuple[str, ...] = ()
    deny: tuple[str, ...] = ()

    @model_validator(mode="after")
    def valid_entries(self) -> CursorPermissions:
        for entries in (self.allow, self.deny):
            if len(entries) > 64 or len(set(entries)) != len(entries) or any(
                _CURSOR_PERMISSION.fullmatch(entry) is None for entry in entries
            ):
                raise EngineError("engine_config_invalid")
        return self


class WorkerRequest(StrictModel):
    """Serialized as JSON argv; contains no secret VALUES."""

    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    provider: Literal["cursor", "opencode", "claude-code", "codex", "acp"]
    executable: str = Field(min_length=1)
    expected_version: str = Field(min_length=1)
    model: str = Field(min_length=1)
    secret_env: tuple[str, ...] = ()
    instructions: tuple[str, ...] = ()
    input_payload: dict[str, object]
    output_json_schema: dict[str, object]
    mode: str | None = None
    agent_name: str | None = None
    allow_writes: bool = False
    permission_mode: str = "default"
    allowed_tools: tuple[str, ...] = ()
    sandbox: str = "read-only"
    config_path: str | None = None
    validation_errors: tuple[str, ...] = ()
    # Opt-in operator (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)) : transcript masqué et borné dans le journal d'observations.
    transcript: bool = False
    trust: bool = False
    cursor_permissions: CursorPermissions | None = None
    # ACP (Moteur ACP (Agent Client Protocol) : le worker devient client ACP): arguments of the agent executable and answer to its permission requests.
    args: tuple[str, ...] = ()
    permission_policy: Literal["reject", "allow"] = "reject"
    # ACP session config options set before the prompt, e.g. {"mode": "default"}.
    session_config: dict[str, str] = Field(default_factory=dict)
    # stdio MCP servers started by the engine; their secrets are in `secret_env`.
    mcp_servers: dict[str, ResolvedMcpServer] = Field(default_factory=dict)

    @model_validator(mode="after")
    def valid_for_provider(self) -> WorkerRequest:
        if self.provider != "acp" and (self.args or self.permission_policy != "reject" or self.session_config):
            raise EngineError("engine_config_invalid")
        if not _valid_session_config(self.session_config):
            raise EngineError("engine_config_invalid")
        if self.mcp_servers and (
            self.provider not in ("claude-code", "acp") or len(self.mcp_servers) > 16
            or any(re.fullmatch(MCP_SERVER_NAME, name) is None for name in self.mcp_servers)
            or any(not set(server.secrets) <= set(self.secret_env) for server in self.mcp_servers.values())
        ):
            raise EngineError("engine_config_invalid")
        if self.provider == "acp" and self.transcript:
            raise EngineError("engine_config_invalid")
        if any("\0" in item for item in self.args) or len(self.args) > 32:
            raise EngineError("engine_command_invalid")
        if self.provider not in _PROVIDER or _MODEL.fullmatch(self.model) is None:
            raise EngineError("engine_model_invalid")
        if "\0" in self.executable or "\0" in self.expected_version:
            raise EngineError("engine_command_invalid")
        if len(self.secret_env) != len(set(self.secret_env)):
            raise EngineError("engine_secret_names_invalid")
        if any(not _ENV.fullmatch(name) or _ENV_RESERVED.fullmatch(name) for name in self.secret_env):
            raise EngineError("engine_secret_names_invalid")
        if self.provider == "codex":
            if not self.secret_env or any(
                name not in ("CODEX_API_KEY", "CODEX_AUTH_JSON") for name in self.secret_env
            ) or self.sandbox not in ("read-only", "workspace-write"):
                raise EngineError("engine_config_invalid")
        if self.provider == "cursor" and (
            self.mode not in ("ask", "plan", "agent") or
            (self.allow_writes and self.mode != "agent") or
            (self.cursor_permissions is not None and self.mode != "agent")
        ):
            raise EngineError("engine_config_invalid")
        if self.provider != "cursor" and (self.trust or self.cursor_permissions is not None):
            raise EngineError("engine_config_invalid")
        if self.provider == "claude-code" and (
            self.permission_mode not in ("default", "acceptEdits", "plan") or
            len(self.allowed_tools) > 64 or len(set(self.allowed_tools)) != len(self.allowed_tools)
            or any(_TOOL.fullmatch(tool) is None for tool in self.allowed_tools)
        ):
            raise EngineError("engine_config_invalid")
        if self.provider == "opencode" and self.config_path is not None and (
            not self.config_path.startswith("/") or "/../" in self.config_path
        ):
            raise EngineError("engine_config_invalid")
        return self


@dataclass(frozen=True, slots=True)
class EngineConfig:
    id: str
    provider: Literal["cursor", "opencode", "claude-code", "codex"]
    expected_version: str
    executable: str | None = None
    instructions: str | None = None
    secret_env: tuple[str, ...] = ()
    config_path: str | None = None
    # Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné) : publier un transcript masqué et borné des tentatives (désactivé par défaut).
    transcript: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.transcript, bool):
            raise EngineError("engine_config_invalid")
        if not self.id.strip() or not self.expected_version.strip():
            raise EngineError("engine_config_invalid")
        if self.provider not in _PROVIDER - {"acp"}:  # ACP agents: AcpEngineConfig
            raise EngineError("engine_config_invalid")
        if self.executable is not None and not self.executable.strip():
            raise EngineError("engine_config_invalid")
        if self.provider == "codex" and not self.secret_env:
            raise EngineError("engine_config_invalid")


def _nonempty(value: object) -> str:
    if not isinstance(value, str) or not value or value.startswith("-") or "\0" in value:
        raise EngineError("engine_options_invalid")
    return value


class CLIEngine:
    """Provider adapter for Python worker; configuration must be explicit."""

    @property
    def provider(self) -> str:
        return self._config.provider

    def __init__(self, config: EngineConfig):
        self._config = config
        self.id = config.id

    @property
    def skills_dir(self) -> str | None:
        """Claude Code loads the project skills of its working directory.
        shortcut: other CLIs not checked yet, refused until their location is verified."""
        return ".claude/skills" if self._config.provider == "claude-code" else None

    @property
    def mcp_transports(self) -> frozenset[str]:
        """Claude Code starts stdio servers given by `--mcp-config`.
        shortcut: other CLIs refused until their MCP configuration is wired."""
        return frozenset({"stdio"}) if self._config.provider == "claude-code" else frozenset()

    @property
    def secret_env(self) -> tuple[str, ...]:
        if self._config.provider != "cursor":
            return self._config.secret_env
        names = self._config.secret_env
        if not names:
            return ("CURSOR_API_KEY",)
        if "CURSOR_API_KEY" in names:
            return names
        return ("CURSOR_API_KEY", *names)

    def command(self, context: EngineContext) -> tuple[str, ...]:
        cfg = self._config
        if context.model.provider != cfg.provider:
            raise EngineError("engine_model_provider_invalid")
        model = context.model.options
        if not isinstance(model, dict) or set(model) != {"model"}:
            raise EngineError("engine_model_invalid")
        model_name = _nonempty(model["model"])
        opts = dict(context.options)
        allow: dict[str, frozenset[str]] = {
            "codex": frozenset(("sandbox", "instructions")),
            "cursor": frozenset(("mode", "allowWrites", "instructions", "trust", "permissions")),
            "opencode": frozenset(("agent", "instructions")),
            "claude-code": frozenset(("permissionMode", "allowedTools", "instructions")),
        }
        if not set(opts).issubset(allow[cfg.provider]):
            raise EngineError("engine_options_invalid")
        legacy_instructions = opts.get("instructions")
        if cfg.provider in ("cursor", "opencode") and context.agent_prompt is not None:
            legacy_instructions = None
        instructions = [
            x for x in (cfg.instructions, context.agent_prompt, legacy_instructions)
            if isinstance(x, str) and x
        ]
        if opts.get("instructions") is not None and not isinstance(opts["instructions"], str):
            raise EngineError("engine_options_invalid")
        mode = opts.get("mode", "ask") if cfg.provider == "cursor" else None
        if mode is not None and not isinstance(mode, str):
            raise EngineError("engine_options_invalid")
        raw_tools = opts.get("allowedTools", ())
        if not isinstance(raw_tools, (list, tuple)) or any(not isinstance(t, str) for t in raw_tools):
            raise EngineError("engine_options_invalid")
        if cfg.provider == "opencode" and opts.get("agent") is not None:
            if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", _nonempty(opts["agent"])) is None:
                raise EngineError("engine_options_invalid")
        if cfg.provider == "codex" and opts.get("sandbox", "read-only") not in ("read-only", "workspace-write"):
            raise EngineError("engine_options_invalid")
        if cfg.provider == "cursor" and not isinstance(opts.get("allowWrites", False), bool):
            raise EngineError("engine_options_invalid")
        if not isinstance(opts.get("trust", False), bool):
            raise EngineError("engine_options_invalid")
        permissions: CursorPermissions | None = None
        if opts.get("permissions") is not None:
            raw = opts["permissions"]
            if not isinstance(raw, Mapping) or not set(raw).issubset({"allow", "deny"}) or any(
                not isinstance(v, (list, tuple)) or any(not isinstance(e, str) for e in v)
                for v in raw.values()
            ):
                raise EngineError("engine_options_invalid")
            try:
                permissions = CursorPermissions(
                    allow=tuple(raw.get("allow", ())), deny=tuple(raw.get("deny", ())),
                )
            except (EngineError, ValueError):
                raise EngineError("engine_options_invalid") from None
        request = WorkerRequest(
            run_id=context.run_id,
            attempt_id=context.attempt_id,
            provider=cfg.provider,
            executable=cfg.executable or {
                "codex": "codex", "cursor": "agent",
                "opencode": "opencode", "claude-code": "claude",
            }[cfg.provider],
            expected_version=cfg.expected_version,
            model=model_name,
            secret_env=_with_mcp_secrets(self.secret_env, context),
            instructions=tuple(instructions),
            input_payload=context.input_payload,
            output_json_schema=context.output_json_schema,
            mode=mode,
            agent_name=cast(str | None, opts.get("agent")),
            allow_writes=cast(bool, opts.get("allowWrites", False)) if cfg.provider == "cursor" else False,
            permission_mode=cast(str, opts.get("permissionMode", "default")),
            allowed_tools=tuple(raw_tools),
            sandbox=cast(str, opts.get("sandbox", "read-only")),
            config_path=cfg.config_path,
            validation_errors=context.validation_errors,
            transcript=cfg.transcript,
            trust=cast(bool, opts.get("trust", False)),
            cursor_permissions=permissions,
            mcp_servers=dict(context.mcp_servers),
        )
        # Omitted when empty: a worker image older than Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement (or Moteur Cursor inutilisable en écriture quand « Run Everything » est désactivé par l'équipe (--force refusé) : besoin de --trust + permissions, Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)) still
        # accepts requests that do not use the newer fields (strict model,
        # unknown fields refused).
        omitted = {
            name for name, empty in (
                ("validation_errors", not request.validation_errors),
                ("transcript", not request.transcript),
                ("trust", not request.trust),
                ("cursor_permissions", request.cursor_permissions is None),
                ("args", not request.args),
                ("permission_policy", request.permission_policy == "reject"),
                ("mcp_servers", not request.mcp_servers),
            ) if empty
        }
        encoded = request.model_dump_json(exclude=omitted or None)
        if len(encoded.encode("utf-8")) > 65_536:
            raise EngineError("engine_input_oversized")
        return ("python", "-m", "agentengine.agent.infrastructure.worker", encoded)


def _with_mcp_secrets(names: tuple[str, ...], context: EngineContext) -> tuple[str, ...]:
    """The engine's secrets, then those of its MCP servers, each once."""
    return tuple(dict.fromkeys(
        (*names, *(name for server in context.mcp_servers.values() for name in server.secrets)),
    ))


def _valid_session_config(config: Mapping[str, str]) -> bool:
    return len(config) <= 16 and all(
        isinstance(key, str) and isinstance(value, str) and key.strip() and value.strip()
        and "\0" not in key + value and len(key) <= 128 and len(value) <= 256
        for key, value in config.items()
    )


@dataclass(frozen=True, slots=True)
class AcpEngineConfig:
    """An agent reached through the Agent Client Protocol (Moteur ACP (Agent Client Protocol) : le worker devient client ACP).

    `executable` and `args` start an agent that speaks ACP v1 on stdio, e.g.
    `opencode acp` or an adapter such as `claude-agent-acp`. `expected_version`
    is the `agentInfo.version` announced by the agent in the ACP handshake.
    `session_config` sets session config options before the prompt and fails the
    attempt if one is not applied, e.g. `{"mode": "default"}` for `claude-agent-acp`,
    whose default `auto` mode acts without asking the client (Moteur ACP (Agent Client Protocol) : le worker devient client ACP).
    """

    id: str
    executable: str
    expected_version: str
    args: tuple[str, ...] = ()
    instructions: str | None = None
    secret_env: tuple[str, ...] = ()
    session_config: Mapping[str, str] = field(default_factory=dict)
    # Where this ACP agent loads skills, relative to the workspace; None: it cannot.
    skills_dir: str | None = None

    def __post_init__(self) -> None:
        if not self.id.strip() or not self.expected_version.strip() or not self.executable.strip():
            raise EngineError("engine_config_invalid")
        if self.skills_dir is not None:
            try:
                EnvironmentFile(source="-", destination=self.skills_dir)
            except ValueError:
                raise EngineError("engine_config_invalid") from None
        if not isinstance(self.session_config, Mapping) or not _valid_session_config(self.session_config):
            raise EngineError("engine_config_invalid")
        if not isinstance(self.args, tuple) or any(not isinstance(item, str) for item in self.args):
            raise EngineError("engine_config_invalid")


class AcpEngine:
    """Engine whose worker is an ACP client: one protocol for every ACP agent.

    Agent option `permissionPolicy`: `"reject"` (default) refuses every
    permission request of the agent, `"allow"` grants each one once.
    A model `{"model": "default"}` keeps the agent's own model; another name is
    selected through the session's `model` configuration option.
    """

    provider = "acp"

    def __init__(self, config: AcpEngineConfig):
        self._config = config
        self.id = config.id

    @property
    def skills_dir(self) -> str | None:
        return self._config.skills_dir

    @property
    def mcp_transports(self) -> frozenset[str]:
        """ACP clients must support stdio servers in `session/new`."""
        return frozenset({"stdio"})

    @property
    def secret_env(self) -> tuple[str, ...]:
        return self._config.secret_env

    def command(self, context: EngineContext) -> tuple[str, ...]:
        cfg = self._config
        if context.model.provider != self.provider:
            raise EngineError("engine_model_provider_invalid")
        model = context.model.options
        if not isinstance(model, dict) or set(model) != {"model"}:
            raise EngineError("engine_model_invalid")
        opts = dict(context.options)
        if not set(opts).issubset({"permissionPolicy", "instructions"}):
            raise EngineError("engine_options_invalid")
        policy = opts.get("permissionPolicy", "reject")
        if policy not in ("reject", "allow"):
            raise EngineError("engine_options_invalid")
        if opts.get("instructions") is not None and not isinstance(opts["instructions"], str):
            raise EngineError("engine_options_invalid")
        instructions = [
            x for x in (cfg.instructions, context.agent_prompt, opts.get("instructions"))
            if isinstance(x, str) and x
        ]
        request = WorkerRequest(
            run_id=context.run_id, attempt_id=context.attempt_id, provider="acp",
            executable=cfg.executable, args=cfg.args, expected_version=cfg.expected_version,
            model=_nonempty(model["model"]), secret_env=_with_mcp_secrets(cfg.secret_env, context),
            instructions=tuple(instructions), input_payload=context.input_payload,
            output_json_schema=context.output_json_schema,
            validation_errors=context.validation_errors,
            permission_policy=policy, session_config=dict(cfg.session_config),
            mcp_servers=dict(context.mcp_servers),
        )
        omitted = {
            name for name, empty in (
                ("validation_errors", not request.validation_errors),
                ("args", not request.args),
                ("session_config", not request.session_config),
                ("mcp_servers", not request.mcp_servers),
            ) if empty
        }
        encoded = request.model_dump_json(exclude=omitted or None)
        if len(encoded.encode("utf-8")) > 65_536:
            raise EngineError("engine_input_oversized")
        return ("python", "-m", "agentengine.agent.infrastructure.worker", encoded)
