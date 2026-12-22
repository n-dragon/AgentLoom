"""Bind mounts declared by an agent (Montages hôte déclarés pour les agents V1/V2 (backend Podman des workflows)): the contract only.

The policy that checks them against a backend lives in `agent.infrastructure.mounts`.
"""
from __future__ import annotations

from typing import Literal

from ...kernel.models import StrictModel


class MountDenied(ValueError):
    pass


class AgentBindMount(StrictModel):
    type: Literal["agentengine.mount.bind"]
    version: Literal[1]
    host: str
    container: str
    read_only: bool
