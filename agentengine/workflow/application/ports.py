"""Ports of durable workflow execution, implemented by the infrastructure.

- `WorkflowStore`: the runs and submissions the runtime reads, and the journal of one run.
- `RunJournal`: the durable journal of one run. Each method is one atomic
  transition; the runtime decides, the journal records. A method that must
  re-check the run inside its transaction raises `JournalRefused` with a stable
  reason instead of writing.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Protocol

from ..domain.records import SubmissionSnapshot, WorkflowRunRecord

StepKind = Literal["code", "agent", "now", "sleep", "workflow"]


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
    status: str
    model_id: str | None = None
    model_fallback: bool | None = None
    technical_exit_code: int | None = None
    failure_reason: str | None = None
    cleaned_at: str | None = None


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

    def mark_indeterminate(self, key: str, attempt_id: str) -> None:
        """The attempt outcome is unknown: the attempt becomes unknown and the step indeterminate."""
        ...

    # Attempts
    def attempts(self, key: str) -> tuple[AttemptRecord, ...]: ...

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


class WorkflowStore(Protocol):
    """What the durable runtime reads about runs and submissions."""

    def get_run(self, run_id: str) -> WorkflowRunRecord | None: ...

    def get_submission(self, workflow_id: str, submission_id: str) -> SubmissionSnapshot | None: ...

    def journal(self, run_id: str) -> RunJournal: ...
