"""Ports of agent execution: what the application needs, implemented by the infrastructure.

- `ExecutionEngine`: how to tell one harness to run the agent (CLI, ACP…).
- `ExecutionBackend`: where and under which conditions the attempt runs (Podman, Kubernetes…).
- `SecretResolver`, `EnvironmentResolver`, `SkillResolver`, `McpResolver`: what the host resolves for an attempt.
- `SkillCapable`, `McpCapable`: optional capabilities of an engine.
- `SteerCapable`, `SteerableBackend`: optional steering of a running attempt (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal, Mapping, Protocol, runtime_checkable

from ..domain.contracts import ModelDefinition, SecretRef
from ..domain.environment import AgentEnvironment, EnvironmentRef
from ..domain.mcp import McpServerRef, ResolvedMcpServer
from ..domain.observations import PriorAttemptOutcomes
from ..domain.skills import ResolvedSkill, SkillRef

ResultStatus = Literal["pending", "running", "completed", "failed"]


class EngineError(ValueError):
    """Stable public code; raw model/provider settings never placed in diagnostics."""


@dataclass(frozen=True, slots=True)
class EngineContext:
    run_id: str
    attempt_id: str
    input_payload: dict[str, object]
    output_json_schema: dict[str, object]
    model: ModelDefinition
    options: Mapping[str, object] = field(default_factory=dict)
    agent_prompt: str | None = None
    validation_errors: tuple[str, ...] = ()
    # MCP servers of the agent, by name, as resolved by the host.
    mcp_servers: Mapping[str, ResolvedMcpServer] = field(default_factory=dict)
    # Names of the secrets injected in this attempt (Inject worker secrets from agent allowed_secrets (engine secret_env as pool)): the agent's `allowed_secrets`
    # taken from the engine's pool. `None`: the engine's whole `secret_env`, as before.
    secret_env: tuple[str, ...] | None = None
    # Tool calls of the previous attempt of the step (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise); None on a first attempt.
    prior_attempt_outcomes: PriorAttemptOutcomes | None = None


class ExecutionEngine(Protocol):
    id: str

    def command(self, context: EngineContext) -> tuple[str, ...]: ...

    @property
    def secret_env(self) -> tuple[str, ...]:
        """Pool of the secret names this engine may receive (Inject worker secrets from agent allowed_secrets (engine secret_env as pool)); an attempt gets only
        those its agent allows in `allowed_secrets`, given in `EngineContext.secret_env`."""
        ...


class BackendError(RuntimeError):
    """Sanitized errors only. Never include process output or credentials."""


class EnvironmentPrepareError(BackendError):
    """Inputs or preparation failed and the instance is stopped: the engine never started."""


class AttemptNotStartedError(BackendError):
    """The backend refused to create the instance and confirmed it does not exist (Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain).

    For example a Kubernetes quota or admission refusal. Nothing ran: a certain,
    retryable failure, never an ambiguous start.
    """


@dataclass(frozen=True, slots=True)
class StartAttempt:
    run_id: str
    attempt_id: str
    agent_id: str
    argv: tuple[str, ...]
    environment: Mapping[str, str] = field(default_factory=dict)
    agent_environment: AgentEnvironment | None = None


@dataclass(frozen=True, slots=True)
class ExecutionInstance:
    id: str
    attempt_id: str


@dataclass(frozen=True, slots=True)
class AttemptStatus:
    attempt_id: str
    status: ResultStatus


@dataclass(frozen=True, slots=True)
class BackendResult:
    run_id: str
    attempt_id: str
    payload: object
    technical_exit_code: int | None
    output_format_error: str | None = None


class ExecutionBackend(Protocol):
    async def start(self, request: StartAttempt) -> ExecutionInstance: ...
    async def get_status(self, attempt_id: str) -> AttemptStatus: ...
    async def get_result(self, attempt_id: str) -> BackendResult | None: ...
    async def get_observations(self, attempt_id: str) -> str | None: ...
    async def stop(self, attempt_id: str, mode: Literal["graceful", "force"]) -> None: ...
    async def cleanup(self, attempt_id: str) -> None: ...


SteerRefusalReason = Literal["not_active", "stale_attempt", "unsupported"]


class SteerRefused(Exception):
    """A steering message was not delivered, certainly (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)); nothing was handed to the engine.

    `reason`: `not_active` (no running session for this step), `stale_attempt`
    (the expected attempt is not, or no longer, the running one) or `unsupported`
    (the engine, the backend or the store cannot steer).
    """

    def __init__(self, reason: SteerRefusalReason):
        self.reason: SteerRefusalReason = reason
        super().__init__(reason)


@runtime_checkable
class SteerCapable(Protocol):
    """An engine that accepts a user message in its running turn (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)): Codex
    `turn/steer`, Claude Code `stream-json` input in the running turn, an ACP queue to the next turn.
    An engine without this attribute, or with `False`, refuses `unsupported`."""

    @property
    def supports_steer(self) -> bool: ...


@runtime_checkable
class SteerableBackend(Protocol):
    """A backend that hands a steering message to the session of a running attempt (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).

    `steer` returns once the worker accepted the message for the engine. It raises
    `SteerRefused` when the message was certainly not delivered; any other
    exception leaves the delivery unknown. It never changes the model, rights,
    environment or output schema of the attempt: it only carries text.
    """

    async def steer(self, attempt_id: str, message: str) -> None: ...


class SecretResolver(Protocol):
    async def resolve(self, ref: SecretRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> str: ...


class EnvironmentResolver(Protocol):
    """Host port: the concrete environment of an agent in this deployment (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).

    Called once per attempt for an agent that declares an `EnvironmentRef`.
    """

    async def resolve(self, ref: EnvironmentRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> AgentEnvironment: ...


class SkillResolver(Protocol):
    """Host port: the files of a skill named by an agent, in this deployment.

    Called once per attempt and per skill, before anything starts.
    """

    async def resolve(self, ref: SkillRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> ResolvedSkill: ...


@runtime_checkable
class SkillCapable(Protocol):
    """An engine that loads skills: `skills_dir`, relative to the workspace, holds one
    folder per skill. Under `PRIVATE_PREFIX` (Claude Code), it is delivered outside the
    workspace instead (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut). `None`: this engine cannot."""

    @property
    def skills_dir(self) -> str | None: ...


class McpResolver(Protocol):
    """Host port: how to start an MCP server named by an agent, in this deployment.

    Called once per attempt and per server, before anything starts.
    """

    async def resolve(self, ref: McpServerRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> ResolvedMcpServer: ...


@runtime_checkable
class UsageCapable(Protocol):
    """An engine whose attempts report what they consumed: `tokens`, `cost`
    (in USD). An engine without it, or a measure missing here, is never budgeted."""

    @property
    def usage_measures(self) -> frozenset[str]: ...


@runtime_checkable
class McpCapable(Protocol):
    """An engine that starts the agent's MCP servers itself. v0: `stdio` only."""

    @property
    def mcp_transports(self) -> frozenset[str]: ...
