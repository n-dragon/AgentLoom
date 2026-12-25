"""Ports of durable workflow storage, implemented by the infrastructure.

- `WorkflowStore`: the storage the host gives the engine (SQLite by default):
  submissions and admission, the run queue, reconciliation, retention, the
  observation outbox, and the journal of each run.
- `SteeringJournal`: optional journal of the steering messages of a run (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).
- `RunJournal`: the durable journal of one run. Each method is one atomic
  transition; the runtime decides, the journal records. A method that must
  re-check the run inside its transaction raises `JournalRefused` with a stable
  reason instead of writing.

Every writing method is one atomic transition: it is fully visible or not at
all, after a crash too. The store reads its own clock for deadlines.
"""
from __future__ import annotations

from dataclasses import dataclass
from contextlib import AbstractContextManager
from typing import Literal, Protocol, runtime_checkable

from ...agent.domain.observations import AttemptUsage
from ..domain.records import (
    AdmissionCandidate, AdmissionSnapshot, AdmittableWorkflow, PurgeCounts, SubmissionReceipt,
    SubmissionSnapshot, WorkflowObservation, WorkflowRunRecord,
)

StepKind = Literal["code", "agent", "now", "sleep", "workflow", "wait_for_event"]


class JournalRefused(Exception):
    """A transition was refused inside its transaction; nothing was written.

    `reason` is one of `workflow_run_interrupted`, `workflow_deadline_exceeded`
    or `step_outcome_unknown`.
    """

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True, slots=True)
class StepRecord:
    key: str
    seq: int
    kind: str
    status: str
    input_digest: str
    idempotent: bool
    max_attempts: int
    agent_id: str | None = None
    output_json: str | None = None
    failure_reason: str | None = None
    wake_at_ms: int | None = None
    model_plan: str | None = None


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    id: str
    step_key: str
    status: str
    model_id: str | None = None
    model_fallback: bool | None = None
    technical_exit_code: int | None = None
    failure_reason: str | None = None
    cleaned_at: str | None = None
    observations_json: str | None = None
    environment_json: str | None = None
    ended_at: str | None = None


@dataclass(frozen=True, slots=True)
class EventWait:
    """Identity and deadline of a `wait_for_event` step; `resolved` once received or timed out."""

    wait_id: str
    deadline_ms: int
    resolved: bool = False


@dataclass(frozen=True, slots=True)
class ValidatedSignal:
    """An event already validated by the exact model the handler waits with."""

    actor: str
    payload: object


WaitResolution = Literal[
    "accepted", "duplicate", "conflict", "not_waiting", "stale", "unavailable",
    "expired", "terminal", "pending", "timed_out", "received",
]


SteerStatus = Literal["requested", "delivered", "confirmed", "refused", "unknown"]


@dataclass(frozen=True, slots=True)
class SteerRecord:
    """One steering message sent to a running agent attempt (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).

    `requested`: journaled before the delivery, never delivered again (a crash leaves
    it so: delivery at most once). `delivered`: the backend accepted it for the
    engine, which does not prove it is in the transcript. `confirmed`: the worker
    reported it handed to the engine's session (its observations, read when the attempt
    ends). `refused`: certainly not delivered (`reason`). `unknown`: the delivery failed
    without certainty.
    `message` is None once purged by retention.
    """

    seq: int
    step_key: str
    attempt_id: str
    status: SteerStatus
    requested_at: str
    message: str | None = None
    settled_at: str | None = None
    reason: str | None = None


@runtime_checkable
class SteeringJournal(Protocol):
    """Optional capability of a `RunJournal` (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)); without it the engine refuses to steer."""

    def request_steer(self, step_key: str, attempt_id: str, message: str) -> int | None:
        """Journal a `requested` message, atomically, only if the run is running and
        `attempt_id` is the running attempt of `step_key`; its seq, or None (nothing written)."""
        ...

    def settle_steer(self, seq: int, status: Literal["delivered", "refused", "unknown"], reason: str | None = None) -> None:
        """Close a `requested` message; an already settled one is left unchanged."""
        ...

    def steers(self, attempt_id: str) -> tuple[SteerRecord, ...]:
        """Steering messages of one attempt, oldest first."""
        ...

    def confirm_steers(self, attempt_id: str, applied: int) -> None:
        """The worker handed its first `applied` inbox messages to the engine: confirm the
        `delivered` messages they are, oldest first. A `requested` or `unknown` message may
        or may not be in the inbox, so confirmation stops at the first one."""
        ...


class RunJournal(Protocol):
    """Durable journal of one workflow run."""

    # Run
    def pinned_version(self) -> tuple[str, str | None] | None:
        """(pinned version, result JSON) of the run, None before it starts."""
        ...

    def start(self, version: str) -> None:
        """Pin the version and move the queued run to running."""
        ...

    def finish(self, status: str, result_json: str | None, reason: str | None) -> None:
        """Close the running run; refused when it is no longer running or past its deadline."""
        ...

    def suspend(self) -> None:
        """The running run only waits for events: it becomes `waiting`;
        refused when it is no longer running or past its deadline."""
        ...

    def cancel(self) -> Literal["cancelled", "already_terminal", "not_found"]:
        """Cancel a queued, running or waiting run: local code attempts become unknown and
        open steps close (`workflow_run_interrupted`); remote attempts stay running."""
        ...

    def expire(self) -> None:
        """Deadline of a queued, running or waiting run: `indeterminate` (`step_outcome_unknown`)
        when an agent or non-idempotent attempt is running or unknown, else
        `timed_out`; open steps close (`workflow_deadline_exceeded`)."""
        ...

    def fail(self, reason: str) -> None:
        """A queued, running or waiting run fails outside the handler; open steps close with `reason`."""
        ...

    def has_model_plan(self) -> bool:
        """True when a step was journaled with a quota fallback plan (removed in v7, Supprimer le repli sur quota (fallback_models, fallbacks, AgentFallback))."""
        ...

    # Steps
    def step_keys(self) -> tuple[str, ...]: ...

    def step(self, key: str) -> StepRecord | None: ...

    def steps(self) -> tuple[StepRecord, ...]: ...

    def insert_step(
        self, key: str, seq: int, kind: StepKind, digest: str, *, status: str,
        idempotent: bool, max_attempts: int, output_json: str | None = None,
        wake_at_ms: int | None = None, agent_id: str | None = None,
    ) -> None:
        """Record a new step if the run is still running and within its deadline."""
        ...

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        """Publish a step outcome; the attempt, if any, must still be running."""
        ...

    def fail_step(self, key: str, reason: str, attempt_id: str | None) -> None: ...

    # Event waits (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable)
    def begin_event_wait(self, key: str, *, seq: int, digest: str, timeout_ms: int) -> EventWait:
        """Record a `waiting` step with a fresh wait id and its deadline (`wake_at_ms`),
        if the run is still running and within its deadline."""
        ...

    def event_wait(self, key: str) -> EventWait | None: ...

    def settle_event_wait(
        self, key: str, wait_id: str, signal: ValidatedSignal | None = None,
    ) -> WaitResolution:
        """Resolve the wait once, with `signal` or, without it, by its deadline.

        The step completes (output: the payload, or null) and a `waiting` run goes
        back to `running` in the same transition, so that no wake-up can be lost.
        At the deadline the timeout wins; a run that ended, or past its own
        deadline, is `terminal`. A resolved wait answers `duplicate` to the same
        actor and payload, else `conflict` or `expired`."""
        ...

    def mark_indeterminate(self, key: str, attempt_id: str) -> None:
        """The attempt outcome is unknown: the attempt becomes unknown and the step indeterminate."""
        ...

    # Attempts
    def attempts(self, key: str) -> tuple[AttemptRecord, ...]: ...

    def usage(self) -> tuple[AttemptUsage, ...]:
        """What the run's agent attempts reported, sub-workflows included;
        an attempt that reported nothing is left out."""
        ...

    def attempt(self, attempt_id: str) -> AttemptRecord | None:
        """One attempt of this run, whatever its step."""
        ...

    def attempt_count(self, key: str) -> int: ...

    def start_attempt(self, key: str, *, model_id: str | None = None, model_fallback: bool = False) -> str:
        """Create a running attempt if the run is active; returns its id."""
        ...

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        """After a restart: running attempts become unknown; the step becomes
        indeterminate when it cannot be retried."""
        ...

    def fail_code_attempt(self, key: str, attempt_id: str, *, max_attempts: int) -> None:
        """A code attempt raised: fail it, and the step once the budget is spent."""
        ...

    def fail_agent_attempt(
        self, key: str, attempt_id: str, *, attempt_reason: str,
        technical_exit_code: int | None, step_reason: str | None,
    ) -> None:
        """Fail an agent attempt; `step_reason` also fails the step (last attempt)."""
        ...

    def record_environment(self, attempt_id: str, encoded: str) -> None: ...

    def record_observations(self, attempt_id: str, encoded: str, *, outcome: Literal["committed", "failed"]) -> None: ...

    def mark_cleaned(self, attempt_id: str, *, outcome: Literal["committed", "failed"]) -> None: ...

    def discard_attempt(self, attempt_id: str) -> None:
        """A running remote attempt was stopped and cleaned: it becomes `discarded`."""
        ...


class WorkflowStore(Protocol):
    """Durable storage of the engine; the host provides it and owns its lifecycle."""

    # Submissions and admission
    def record_submission(
        self, workflow_id: str, payload: object, *, submission_id: str | None = None,
    ) -> SubmissionReceipt:
        """A new submission, pending admission.

        Idempotent on a caller-chosen `submission_id` (Soumission idempotente : même id et même entrée rendent la soumission existante): the same id with
        the same input returns the existing submission with its current
        admission and creates nothing; the same id with another input raises
        `LedgerError("submission_conflict")` and leaves the first one intact.
        The rule holds after the payload was purged by retention.
        """
        ...

    def get_submission(self, workflow_id: str, submission_id: str) -> SubmissionSnapshot | None: ...

    def due(self, now_iso: str | None = None) -> tuple[AdmissionCandidate, ...]:
        """Admissions to resolve now, oldest submission first."""
        ...

    def resolve(self, candidate: AdmissionCandidate, definition: AdmittableWorkflow | None) -> AdmissionSnapshot:
        """Admit (one queued run per submission, deadline from `run_timeout_ms`) or skip
        when no definition; a terminal admission is returned unchanged."""
        ...

    # Runs
    def get_run(self, run_id: str) -> WorkflowRunRecord | None: ...

    def journal(self, run_id: str) -> RunJournal: ...

    def runs(self, limit: int, status: str | None = None) -> tuple[WorkflowRunRecord, ...]:
        """Runs, newest first, optionally of one status."""
        ...

    def read_snapshot(self) -> AbstractContextManager[WorkflowStore]:
        """A read-only view where every read sees the same committed state, whatever
        is written meanwhile; for consumers that combine several reads (reports)."""
        ...

    def active_runs(self, limit: int) -> tuple[WorkflowRunRecord, ...]:
        """Queued or running runs, oldest first."""
        ...

    def expire_queued(self) -> None:
        """Queued or waiting runs past their deadline become `timed_out`; open steps close."""
        ...

    def wake_waiting(self, *, every: bool = False) -> None:
        """Waiting runs with a wait past its deadline go back to `running`; with
        `every`, all of them (engine start: their handlers must be replayed)."""
        ...

    def open_agent_attempts(self) -> tuple[tuple[str, AttemptRecord], ...]:
        """(run id, attempt) of the agent attempts that may still hold an instance:
        running, or committed and not yet cleaned."""
        ...

    # Retention
    def purge_payloads(self, now_iso: str, cutoff_iso: str) -> PurgeCounts:
        """Watermark submissions whose runs and attempts are all settled at `now_iso`,
        then drop the payloads, outputs and results watermarked at or before
        `cutoff_iso`; identities and digests stay."""
        ...

    # Observation outbox: at least once, in order
    def observe(self, enabled: bool) -> None:
        """Record a `WorkflowObservation` in the same transition as every status change
        of an admission, run, step or attempt; disabling drops the backlog."""
        ...

    def observations(self, limit: int) -> tuple[tuple[int, WorkflowObservation | None], ...]:
        """Oldest recorded observations as (seq, event); None for an event that cannot
        be decoded any more (to acknowledge, never deliver)."""
        ...

    def acknowledge(self, seq: int) -> None: ...
