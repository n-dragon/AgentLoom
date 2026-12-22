"""Python port of Montages hôte déclarés pour les agents V1/V2 (backend Podman des workflows): explicit, restricted bind mounts for local Podman.

Registration only checks shape/policy. Realpath verification is repeated immediately
before the backend starts the container; SSH/Kubernetes fail closed.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal, Self

from pydantic import Field, model_validator

from ...kernel.models import StrictModel
from ..domain.mounts import AgentBindMount as AgentBindMount
from ..domain.mounts import MountDenied as MountDenied

RESERVED_DESTINATIONS = ("/tmp", "/run", "/env", "/worktree", "/opt/agentengine")


class PodmanConnection(StrictModel):
    mode: Literal["local", "ssh"]
    uri: str | None = None

    @model_validator(mode="after")
    def check_uri(self) -> Self:
        if self.mode == "ssh" and not self.uri:
            raise ValueError("SSH connection requires a URI")
        if self.mode == "local" and self.uri is not None:
            raise ValueError("local connection must not set a URI")
        return self


class PodmanBackendConfig(StrictModel):
    kind: Literal["podman"] = "podman"
    connection: PodmanConnection
    image: str = Field(min_length=1)
    allowed_mount_roots: tuple[str, ...] = ()
    # Orchestrator directories an agent environment may copy inputs from (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).
    allowed_input_roots: tuple[str, ...] = ()


class KubernetesBackendConfig(StrictModel):
    kind: Literal["kubernetes"] = "kubernetes"
    namespace: str = Field(min_length=1)
    image: str = Field(min_length=1)
    # Remote cluster: explicit kubeconfig file and context instead of the ambient ones.
    kubeconfig: str | None = None
    context: str | None = None
    allowed_input_roots: tuple[str, ...] = ()

    @model_validator(mode="after")
    def check_target(self) -> Self:
        if self.kubeconfig is not None and not self.kubeconfig.startswith("/"):
            raise ValueError("kubeconfig must be an absolute path")
        if self.context is not None and (not self.context or self.context.startswith("-")):
            raise ValueError("context is invalid")
        return self


class ResolvedMount(StrictModel):
    source: str
    destination: str
    read_only: bool


def _canonical_path(path: str) -> str:
    if (
        not path.startswith("/") or path == "/" or "//" in path
        or any(part in (".", "..") for part in path.split("/"))
        or os.path.normpath(path) != path
        or any(ord(char) < 32 or ord(char) == 127 or char in ":," for char in path)
    ):
        raise MountDenied("mount path must be canonical, absolute, without traversal")
    return path


def _inside(parent: str, child: str) -> bool:
    return os.path.commonpath((parent, child)) == parent


def _overlaps(first: str, second: str) -> bool:
    return _inside(first, second) or _inside(second, first)


def validate_agent_mounts(
    mounts: tuple[AgentBindMount, ...],
    config: PodmanBackendConfig | KubernetesBackendConfig,
) -> None:
    if not mounts:
        return
    if isinstance(config, KubernetesBackendConfig):
        raise MountDenied("host mounts are only supported by Podman")
    roots = config.allowed_mount_roots
    if not roots:
        raise MountDenied("allowed mount roots are required")
    for root in roots:
        _canonical_path(root)
    seen: list[str] = []
    for mount in mounts:
        host = _canonical_path(mount.host)
        dest = _canonical_path(mount.container)
        if not any(_inside(root, host) for root in roots):
            raise MountDenied("host is outside allowed roots")
        if any(_overlaps(dest, reserved) for reserved in RESERVED_DESTINATIONS):
            raise MountDenied("container destination is reserved")
        if any(_overlaps(dest, previous) for previous in seen):
            raise MountDenied("overlapping container destinations")
        seen.append(dest)


def resolved_agent_mounts(
    mounts: tuple[AgentBindMount, ...], config: PodmanBackendConfig,
) -> tuple[ResolvedMount, ...]:
    validate_agent_mounts(mounts, config)
    if not mounts:
        return ()
    if config.connection.mode != "local":
        raise MountDenied("remote bind paths cannot be verified safely")
    roots: list[str] = []
    for root in config.allowed_mount_roots:
        try:
            real_root = Path(root).resolve(strict=True)
            if str(real_root) != root or not real_root.is_dir():
                raise MountDenied("allowed root is not a real directory")
        except (OSError, RuntimeError):
            raise MountDenied("allowed root missing or invalid") from None
        roots.append(str(real_root))
    resolved: list[ResolvedMount] = []
    for mount in mounts:
        try:
            source = Path(mount.host).resolve(strict=True)
            if str(source) != mount.host or not (source.is_dir() or source.is_file()):
                raise MountDenied("host path is symlinked or not a file/directory")
            if not any(_inside(root, str(source)) for root in roots):
                raise MountDenied("resolved host is outside allowed roots")
        except (OSError, RuntimeError):
            raise MountDenied("host path missing, symlinked or invalid") from None
        resolved.append(ResolvedMount(
            source=str(source), destination=mount.container, read_only=mount.read_only,
        ))
    return tuple(resolved)
