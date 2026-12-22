from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from agentengine.agent.infrastructure.mounts import (
    AgentBindMount, KubernetesBackendConfig, MountDenied, PodmanBackendConfig,
    PodmanConnection, resolved_agent_mounts, validate_agent_mounts,
)


def _config(root: Path) -> PodmanBackendConfig:
    return PodmanBackendConfig(
        image="agent:1", connection=PodmanConnection(mode="local"),
        allowed_mount_roots=(str(root),),
    )


def _mount(host: Path, destination: str = "/workspace/source") -> AgentBindMount:
    return AgentBindMount(
        type="agentengine.mount.bind", version=1,
        host=str(host), container=destination, read_only=True,
    )


def test_valid_local_mount(tmp_path: Path) -> None:
    source = tmp_path / "file.txt"
    source.write_text("test")
    mounts = (_mount(source),)
    validate_agent_mounts(mounts, _config(tmp_path))
    resolved = resolved_agent_mounts(mounts, _config(tmp_path))
    assert resolved[0].source == str(source)
    assert resolved[0].destination == "/workspace/source"


def test_symlink_mount_denied_at_resolution(tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.write_text("x")
    linked = tmp_path / "linked"
    linked.symlink_to(target)
    validate_agent_mounts((_mount(linked),), _config(tmp_path))
    with pytest.raises(MountDenied):
        resolved_agent_mounts((_mount(linked),), _config(tmp_path))


def test_symlink_allowed_root_denied_at_resolution(tmp_path: Path) -> None:
    real = tmp_path / "real"
    real.mkdir()
    linked = tmp_path / "linked"
    linked.symlink_to(real, target_is_directory=True)
    file = linked / "file.txt"
    (real / "file.txt").write_text("x")
    with pytest.raises(MountDenied):
        resolved_agent_mounts((_mount(file),), _config(linked))


@pytest.mark.parametrize("destination", ["/tmp/data", "/worktree", "/opt/agentengine/worker", "/", "/workspace/../tmp", "/workspace//etc", "/workspace/a:b"])
def test_reserved_or_noncanonical_destination_denied(tmp_path: Path, destination: str) -> None:
    with pytest.raises(MountDenied):
        validate_agent_mounts((_mount(tmp_path, destination),), _config(tmp_path))


def test_overlap_denied(tmp_path: Path) -> None:
    with pytest.raises(MountDenied):
        validate_agent_mounts(
            (_mount(tmp_path, "/workspace/src"), _mount(tmp_path, "/workspace/src/sub")),
            _config(tmp_path),
        )


def test_outside_root_denied(tmp_path: Path) -> None:
    root = tmp_path / "root"
    root.mkdir()
    with pytest.raises(MountDenied):
        validate_agent_mounts((_mount(tmp_path / "other"),), _config(root))


def test_ssh_denied(tmp_path: Path) -> None:
    config = PodmanBackendConfig(
        connection=PodmanConnection(mode="ssh", uri="ssh://host"), image="agent:1",
        allowed_mount_roots=(str(tmp_path),),
    )
    with pytest.raises(MountDenied):
        resolved_agent_mounts((_mount(tmp_path),), config)


def test_kubernetes_denied(tmp_path: Path) -> None:
    with pytest.raises(MountDenied):
        validate_agent_mounts(
            (_mount(tmp_path),), KubernetesBackendConfig(namespace="agents", image="agent:1"),
        )


def test_mount_model_is_strict() -> None:
    with pytest.raises(ValidationError):
        AgentBindMount.model_validate({
            "host": "/tmp/x", "container": "/foo", "read_only": "true",
        })
