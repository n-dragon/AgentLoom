"""Contrats typés côté workflow : définition, contexte et étapes durables.

Dépend des contrats d'agent (une étape peut appeler un agent), jamais l'inverse.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Awaitable, Callable, Generic, Protocol, TypeVar

from pydantic import BaseModel, Field

from ...agent.domain.contracts import AgentDefinition, AgentInputT, AgentOutputT, InputT, OutputT
from ...kernel.models import StrictModel


EventT = TypeVar("EventT", bound=BaseModel)


@dataclass(frozen=True, slots=True)
class Received(Generic[EventT]):
    """The event accepted by a `wait_for_event`, revalidated by its model."""

    value: EventT


@dataclass(frozen=True, slots=True)
class TimedOut:
    """The recorded deadline was reached without an accepted event."""


class WorkflowQuota(StrictModel):
    """What one run may consume, sub-workflows included.

    `timeout_ms` bounds the whole run. The budget sums what the run's agent attempts
    reported (`AttemptUsage`); once reached, no new agent attempt starts. `None`: no cap.
    """

    timeout_ms: int = Field(ge=1)
    max_tokens: int | None = Field(default=None, ge=1)  # input + output, all attempts
    max_cost_usd: float | None = Field(default=None, gt=0, allow_inf_nan=False)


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

    async def wait_for_event(
        self,
        key: str,
        *,
        event_model: type[EventT],
        timeout_ms: int,
        request: BaseModel | None = None,
    ) -> Received[EventT] | TimedOut:
        """Durable wait for an event the host delivers (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable), e.g. a human answer.

        `request` is what the host shows to whoever answers. When a run only waits
        for events, it releases its slot and resumes by replay.
        """
        ...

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
    quota: WorkflowQuota
    input_model: type[InputT]
    output_model: type[OutputT]
    handler: Callable[[WorkflowContext[InputT]], Awaitable[OutputT]]
    retired: bool = False

    def __post_init__(self) -> None:
        if not self.id.strip() or not self.version.strip():
            raise ValueError("workflow id and version must be nonempty")
        if not isinstance(self.quota, WorkflowQuota):
            raise TypeError("quota must be a WorkflowQuota")
