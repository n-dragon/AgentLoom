"""Event waits of the started engine (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable): what the host lists and answers.

Only the handler knows the exact model of the event it waits for, so the runtime
registers it here. The registry survives the suspension of a run, not the
process: after a restart the engine replays each suspended run once. The journal
alone decides who resolved a wait; losing this registry is safe.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ValidationError

from ..domain.canonical import canonical_json
from .ports import ValidatedSignal, WorkflowStore

MAX_EVENT_BYTES = 64 * 1024
_OPEN = ("running", "waiting")
SignalStatus = Literal[
    "accepted", "duplicate", "conflict", "not_waiting", "stale", "unavailable",
    "expired", "terminal", "invalid_payload",
]


@dataclass(frozen=True, slots=True)
class PendingEventWait:
    """A wait the host may answer; `request` is the JSON the workflow wants shown."""

    run_id: str
    step_key: str
    wait_id: str
    deadline_ms: int
    request: object = None


@dataclass(frozen=True, slots=True)
class _Registration:
    pending: PendingEventWait
    model: type[BaseModel]
    wake: asyncio.Event


class EventWaits:
    """Host API, on the event loop of the engine. The caller authenticates and authorizes."""

    def __init__(self, store: WorkflowStore, *, notify: Callable[[], None] | None = None) -> None:
        self.store = store
        self._notify = notify
        self._registered: dict[tuple[str, str], _Registration] = {}

    def register(self, pending: PendingEventWait, model: type[BaseModel], wake: asyncio.Event) -> None:
        """Runtime only: the handler (re)played up to this wait."""
        self._registered[(pending.run_id, pending.step_key)] = _Registration(pending, model, wake)

    def prune(self) -> None:
        """Forget the waits that can no longer be answered."""
        self._registered = {
            key: item for key, item in self._registered.items() if self._answerable(item.pending)
        }

    def _answerable(self, pending: PendingEventWait) -> bool:
        run = self.store.get_run(pending.run_id)
        if run is None or run.status not in _OPEN:
            return False
        if min(pending.deadline_ms / 1000, datetime.fromisoformat(run.deadline_at).timestamp()) <= time.time():
            return False
        wait = self.store.journal(pending.run_id).event_wait(pending.step_key)
        return wait is not None and not wait.resolved

    def pending(self) -> tuple[PendingEventWait, ...]:
        """The waits that can be answered now, of running and suspended runs."""
        return tuple(item.pending for item in self._registered.values() if self._answerable(item.pending))

    def signal(
        self, run_id: str, step_key: str, *, wait_id: str, actor: str, payload: object,
    ) -> SignalStatus:
        """Deliver an event once the host has authorized this actor for this wait.

        `unavailable`: the handler has not been replayed up to this wait since the
        engine started, or the recorded answer was purged; nothing is consumed.
        """
        journal = self.store.journal(run_id)
        wait = journal.event_wait(step_key)
        if wait is None:
            return "not_waiting"
        if wait.wait_id != wait_id:
            return "stale"
        entry = self._registered.get((run_id, step_key))
        if not wait.resolved:
            run = self.store.get_run(run_id)
            if run is None or run.status not in _OPEN:
                return "terminal"
            if entry is None:
                return "unavailable"
        try:
            if not isinstance(actor, str) or not actor.strip() or len(actor) > 256:
                return "invalid_payload"
            raw = canonical_json(payload)[0]
            if len(raw.encode("utf-8")) > MAX_EVENT_BYTES:
                return "invalid_payload"
            # Resolved: no model, so that the answer is the same after a prune or a restart.
            if entry is not None and not wait.resolved:
                entry.model.model_validate_json(raw, strict=True, extra="forbid")
        except (ValidationError, TypeError, ValueError):
            return "invalid_payload"

        # A resolved wait never accepts: the journal only compares with what it recorded.
        status = journal.settle_event_wait(step_key, wait_id, ValidatedSignal(actor, payload))
        if status == "pending" or status == "received" or status == "timed_out":
            return "unavailable"  # Answers to a read, never to a signal.
        if status in ("accepted", "expired"):  # Always after the commit.
            if entry is not None:
                entry.wake.set()
            if self._notify is not None:
                self._notify()
        return status
