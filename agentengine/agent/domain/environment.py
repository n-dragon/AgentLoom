"""Agent execution environment (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).

The agent only names its environment (`EnvironmentRef`). The host describes what
the name stands for in its deployment (`AgentEnvironment`: image, resources,
mounts, input files, preparation) and resolves it per attempt. The archive of the
inputs is built by the infrastructure (`environment_archive`).
"""
from __future__ import annotations

import re
from typing import Self

from pydantic import Field, field_validator, model_validator

from ...kernel.models import StrictModel
from .mounts import AgentBindMount

WORKSPACE = "/workspace"
GATE_FILE = "/tmp/agentengine-gate"
# Files whose destination starts with this folder are delivered in PRIVATE_INPUTS, outside
# the workspace: neither a repository nor the preparation checking it out replaces them (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut).
PRIVATE_PREFIX = ".agentengine"
PRIVATE_INPUTS = "/tmp/agentengine-inputs"
INPUT_ARCHIVE_MAX = 64 * 1024 * 1024
INPUT_ENTRIES_MAX = 20_000
_CPU = re.compile(r"^[1-9][0-9]{0,5}m?$")
_MEMORY = re.compile(r"^[1-9][0-9]{0,5}(Mi|Gi)$")
_IMAGE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}$")


class EnvironmentInputError(ValueError):
    """A declared input cannot be read or is refused; nothing was started."""


class AgentResources(StrictModel):
    """Limits of the agent container, as Kubernetes quantities (`500m`, `2`, `512Mi`, `4Gi`)."""

    cpu: str
    memory: str
    cpu_request: str | None = None
    memory_request: str | None = None

    @model_validator(mode="after")
    def check_quantities(self) -> Self:
        for value in (self.cpu, self.cpu_request):
            if value is not None and not _CPU.fullmatch(value):
                raise ValueError("cpu must look like 500m or 2")
        for value in (self.memory, self.memory_request):
            if value is not None and not _MEMORY.fullmatch(value):
                raise ValueError("memory must look like 512Mi or 4Gi")
        return self


class EnvironmentFile(StrictModel):
    """A file or directory of the orchestrator, copied under the workspace before the engine."""

    source: str
    destination: str

    @field_validator("destination")
    @classmethod
    def check_destination(cls, value: str) -> str:
        parts = value.split("/")
        if (not value or value.startswith("/") or any(part in ("", ".", "..") for part in parts)
                or any(ord(char) < 32 or ord(char) == 127 for char in value)):
            raise ValueError("destination must be a canonical path relative to the workspace")
        return value


class PrepareCommand(StrictModel):
    """Deterministic command run in the workspace, with the attempt secrets, before the engine."""

    argv: tuple[str, ...] = Field(min_length=1)
    timeout_s: int = Field(default=300, ge=1, le=3600)

    @field_validator("argv")
    @classmethod
    def check_argv(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value[0] or value[0].startswith("-") or any("\0" in item for item in value):
            raise ValueError("argv must start with an executable")
        return value


class EnvironmentRef(StrictModel):
    """Environment named by the agent, the only form the agent contract accepts.

    The agent definition stays free of images, quantities and host paths:
    the host's `EnvironmentResolver` turns the reference into an `AgentEnvironment`.
    """

    id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")


class AgentEnvironment(StrictModel):
    """Host configuration of a named environment, whatever the backend.

    Never part of an agent definition: the host returns it from its `EnvironmentResolver`.
    `mounts` are host bind mounts, accepted by Podman only, never under the workspace.
    """

    image: str | None = None
    resources: AgentResources | None = None
    workspace_size: str = "2Gi"
    files: tuple[EnvironmentFile, ...] = ()
    prepare: tuple[PrepareCommand, ...] = ()
    mounts: tuple[AgentBindMount, ...] = ()

    @model_validator(mode="after")
    def check_environment(self) -> Self:
        if self.image is not None and not _IMAGE.fullmatch(self.image):
            raise ValueError("image reference is invalid")
        if not _MEMORY.fullmatch(self.workspace_size):
            raise ValueError("workspace_size must look like 512Mi or 4Gi")
        seen: list[str] = []
        for item in self.files:
            if any(_overlaps(item.destination, other) for other in seen):
                raise ValueError("overlapping input destinations")
            seen.append(item.destination)
        return self

    @property
    def gate_deadline_s(self) -> int:
        """How long the instance waits for its inputs before giving up without starting the engine."""
        return 600 + sum(command.timeout_s for command in self.prepare)


def _overlaps(first: str, second: str) -> bool:
    return first == second or first.startswith(second + "/") or second.startswith(first + "/")
