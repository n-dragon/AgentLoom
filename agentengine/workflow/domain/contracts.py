"""Contrats typés côté workflow : définition, contexte et étapes durables.

Dépend des contrats d'agent (une étape peut appeler un agent), jamais l'inverse.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable, Generic, Protocol

from ...agent.domain.contracts import AgentDefinition, AgentInputT, AgentOutputT, InputT, OutputT


@dataclass(frozen=True, slots=True)
class WorkflowContext(Generic[InputT]):
    input: InputT
    workflow_id: str
    version: str
    workflow_run_id: str
    submission_id: str
    step: StepPort


class StepPort(Protocol):
    """Typed durable-step API; implementation/replay will be ported separately."""

    async def agent(
        self,
        key: str,
        definition: AgentDefinition[AgentInputT, AgentOutputT],
        payload: AgentInputT,
        *,
        idempotent: bool = False,
        max_attempts: int | None = None,
    ) -> AgentOutputT: ...

    async def code(
        self,
        key: str,
        payload: AgentInputT,
        execute: Callable[[AgentInputT], Awaitable[AgentOutputT]],
        *,
        output_model: type[AgentOutputT],
        idempotent: bool = True,
        max_attempts: int = 3,
    ) -> AgentOutputT: ...

    async def now(self, key: str) -> int: ...

    async def sleep(self, key: str, ms: int) -> None: ...

    async def workflow(
        self,
        key: str,
        definition: WorkflowDefinition[AgentInputT, AgentOutputT],
        payload: AgentInputT,
        *,
        digest: str | None = None,
    ) -> AgentOutputT:
        """Durable awaited sub-workflow; definition supplied ad hoc (Composition de workflows — contrats input/output et sous-workflows durables)."""
        ...


@dataclass(frozen=True, slots=True)
class WorkflowDefinition(Generic[InputT, OutputT]):
    id: str
    version: str
    run_timeout_ms: int
    input_model: type[InputT]
    output_model: type[OutputT]
    handler: Callable[[WorkflowContext[InputT]], Awaitable[OutputT]]
    retired: bool = False

    def __post_init__(self) -> None:
        if not self.id.strip() or not self.version.strip():
            raise ValueError("workflow id and version must be nonempty")
        if self.run_timeout_ms < 1:
            raise ValueError("run_timeout_ms must be positive")
