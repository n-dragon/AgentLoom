"""Host catalog: what the names of the agent contract stand for on this host.

The simplest `EnvironmentResolver`, `SkillResolver` and `McpResolver`: dictionaries written by the
operator, for local development, tests and single-host deployments. A host with
another source (a file, a registry) implements the ports itself.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import overload

from ..domain.environment import AgentEnvironment, EnvironmentRef
from ..domain.mcp import McpServerRef, ResolvedMcpServer
from ..domain.skills import ResolvedSkill, SkillRef


@dataclass(frozen=True, slots=True)
class HostCatalog:
    environments: Mapping[str, AgentEnvironment] = field(default_factory=dict)
    # Skill name -> folder of the skill on the orchestrator (under `allowed_input_roots`).
    skills: Mapping[str, str] = field(default_factory=dict)
    mcp_servers: Mapping[str, ResolvedMcpServer] = field(default_factory=dict)

    @overload
    async def resolve(self, ref: EnvironmentRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> AgentEnvironment: ...

    @overload
    async def resolve(self, ref: SkillRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> ResolvedSkill: ...

    @overload
    async def resolve(self, ref: McpServerRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> ResolvedMcpServer: ...

    async def resolve(self, ref: EnvironmentRef | SkillRef | McpServerRef, *, agent_id: str,
                      run_id: str, attempt_id: str) -> AgentEnvironment | ResolvedSkill | ResolvedMcpServer:
        """What the name stands for; an unknown name fails the attempt before anything starts."""
        if isinstance(ref, McpServerRef):
            return self.mcp_servers[ref.id]
        if isinstance(ref, SkillRef):
            return ResolvedSkill(id=ref.id, source=self.skills[ref.id])
        return self.environments[ref.id]
