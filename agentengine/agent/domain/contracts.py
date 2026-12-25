"""Contrats typés côté agent : définition, requête et transport d'une tentative.

Everything crossing an agent/worker boundary is untrusted until validated.
The transport is an abstraction over an isolated runner, never a host executor.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable, Generic, Protocol, TypeVar

from pydantic import BaseModel, Field

from ...kernel.models import StrictModel
from .environment import EnvironmentRef
from .mcp import McpServerRef
from .skills import SkillRef


InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)
AgentInputT = TypeVar("AgentInputT", bound=BaseModel)
AgentOutputT = TypeVar("AgentOutputT", bound=BaseModel)


class SecretRef(StrictModel):
    id: str = Field(min_length=1)


class AgentQuota(StrictModel):
    """What one agent step may consume: time per attempt, number of attempts."""

    timeout_ms: int = Field(ge=1)  # per attempt; the instance is stopped beyond it
    max_attempts: int = Field(default=1, ge=1)  # attempts of one step, first included


class ModelDefinition(StrictModel):
    id: str = Field(min_length=1)
    provider: str = Field(min_length=1)
    options: dict[str, object] | None = None


@dataclass(frozen=True, slots=True)
class AgentDefinition(Generic[InputT, OutputT]):
    id: str
    engine: str
    input_model: type[InputT]
    output_model: type[OutputT]
    quota: AgentQuota
    model: str | None = None
    prompt: str | None = None
    engine_options: dict[str, object] | None = None
    allowed_secrets: tuple[SecretRef, ...] = ()
    # What the agent needs, by name only: the host's EnvironmentResolver
    # turns it into image, resources, mounts, input files and preparation.
    environment: EnvironmentRef | None = None
    # Skills by name only: the host's SkillResolver gives their files.
    skills: tuple[SkillRef, ...] = ()
    # MCP servers by name only: the host's McpResolver says how to start them.
    mcp_servers: tuple[McpServerRef, ...] = ()

    def __post_init__(self) -> None:
        if not self.id.strip() or not self.engine.strip():
            raise ValueError("agent id and engine must be nonempty")
        if not isinstance(self.quota, AgentQuota):
            raise TypeError("quota must be an AgentQuota")
        if not issubclass(self.input_model, BaseModel):
            raise TypeError("input_model must be a Pydantic model")
        if not issubclass(self.output_model, BaseModel):
            raise TypeError("output_model must be a Pydantic model")
        if self.environment is not None and not isinstance(self.environment, EnvironmentRef):
            # An inline AgentEnvironment is host configuration: give it to the host.
            raise TypeError("environment must be an EnvironmentRef")
        if not isinstance(self.skills, tuple) or not all(isinstance(s, SkillRef) for s in self.skills):
            raise TypeError("skills must be a tuple of SkillRef")
        if len({skill.id for skill in self.skills}) != len(self.skills):
            raise ValueError("skills must be unique")
        if not isinstance(self.mcp_servers, tuple) or not all(isinstance(m, McpServerRef) for m in self.mcp_servers):
            raise TypeError("mcp_servers must be a tuple of McpServerRef")
        if len({server.id for server in self.mcp_servers}) != len(self.mcp_servers):
            raise ValueError("mcp_servers must be unique")


@dataclass(frozen=True, slots=True)
class AttemptDiagnostic:
    model_id: str | None
    model_fallback: bool | None
    technical_exit_code: int | None
    # Reason of this attempt when more precise than the step's (definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…)), e.g.
    # `engine_input_oversized` under the step reason `definition_unavailable`.
    failure_reason: str | None = None


class AgentRequest(StrictModel):
    run_id: str = Field(min_length=1)
    attempt_id: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    engine: str = Field(min_length=1)
    input_payload: dict[str, object]
    output_json_schema: dict[str, object]
    # Schema-derived diagnostics of the previous attempt of this step (Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement).
    validation_errors: tuple[str, ...] = ()
    # No secret values may be included; secret resolution stays per attempt.


class AgentTransport(Protocol):
    """Runs the agent in an isolated backend (Podman/Kubernetes in production)."""

    async def execute(self, request: AgentRequest) -> object:
        """Return raw, untrusted worker data; never pre-coerce the output."""
        ...
