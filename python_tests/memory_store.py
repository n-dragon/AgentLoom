"""In-memory `WorkflowStore`: the second implementation that keeps the port honest.

Each method validates first, then mutates, in one synchronous call: every
transition is atomic for the single-threaded engine. Nothing is durable, so
this is a test double and a reference for adapter authors, never a production store.
"""
from __future__ import annotations

import copy
import json
import time
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import timedelta
from typing import Iterator, Literal
from uuid import uuid4

from agentengine.agent.domain.observations import AttemptUsage, stored_observations
from agentengine.workflow.application.ports import (
    AttemptRecord, EventWait, JournalRefused, RunJournal, StepKind, StepRecord, ValidatedSignal, WaitResolution,
)
from agentengine.workflow.domain.canonical import canonical_json
from agentengine.workflow.domain.records import (
    AdmissionCandidate, AdmissionSnapshot, AdmittableWorkflow, ObservationType, PurgeCounts,
    SubmissionReceipt, SubmissionSnapshot, WorkflowObservation, WorkflowRunRecord,
)
from agentengine.workflow.infrastructure.persistence import LedgerError
from agentengine.workflow.infrastructure.timestamps import parse_timestamp, timestamp

_TERMINAL_ADMISSION = ("admitted", "failed", "skipped")


@dataclass
class _Submission:
    workflow_id: str
    submission_id: str
    payload: str | None
    digest: str
    created_at: str
    admission: AdmissionSnapshot
    terminal_at: str | None = None


@dataclass
class _Wait:
    wait_id: str
    resolution: str | None = None
    actor: str | None = None


@dataclass
class _Run:
    record: WorkflowRunRecord
    version: str | None = None
    result_json: str | None = None
    failure_reason: str | None = None
    steps: dict[str, StepRecord] = field(default_factory=dict)
    attempts: list[AttemptRecord] = field(default_factory=list)
    waits: dict[str, _Wait] = field(default_factory=dict)
    started: dict[str, str] = field(default_factory=dict)  # attempt id -> started_at


class MemoryStore:
    def __init__(self) -> None:
        self._submissions: dict[tuple[str, str], _Submission] = {}
        self._runs: dict[str, _Run] = {}
        self._observing = False
        self._events: dict[int, WorkflowObservation] = {}
        self._seq = 0
        self.read_only = False

    def writable(self) -> None:
        if self.read_only:
            raise LedgerError("workflow_store_read_only")

    # Observation outbox ------------------------------------------------------

    def emit(self, kind: ObservationType, status: str, run: _Run | None = None, *,
             submission: _Submission | None = None, step_key: str | None = None,
             attempt_id: str | None = None, reason: str | None = None) -> None:
        if not self._observing:
            return
        self._seq += 1
        step = run.steps.get(step_key) if run is not None and step_key is not None else None
        workflow_id = run.record.workflow_id if run is not None else submission.workflow_id  # type: ignore[union-attr]
        submission_id = run.record.submission_id if run is not None else submission.submission_id  # type: ignore[union-attr]
        self._events[self._seq] = WorkflowObservation(
            seq=self._seq, at=timestamp(), type=kind, workflow_id=workflow_id,
            submission_id=submission_id, status=status,
            workflow_run_id=run.record.id if run is not None else None,
            version=run.version if run is not None else None, step_key=step_key,
            kind=step.kind if step is not None else None,
            agent_id=step.agent_id if step is not None else None,
            attempt_id=attempt_id, failure_reason=reason,
        )

    def observe(self, enabled: bool) -> None:
        self.writable()
        self._observing = enabled
        if not enabled:
            self._events.clear()

    def observations(self, limit: int) -> tuple[tuple[int, WorkflowObservation | None], ...]:
        return tuple((seq, event) for seq, event in sorted(self._events.items())[:limit])

    def acknowledge(self, seq: int) -> None:
        self.writable()
        self._events.pop(seq, None)

    # Mutations that emit -----------------------------------------------------

    def set_run(self, run: _Run, status: str) -> None:
        self.writable()
        if run.record.status != status:
            run.record = replace(run.record, status=status)  # type: ignore[arg-type]
            self.emit("run", status, run)

    def set_step(self, run: _Run, key: str, **changes: object) -> None:
        self.writable()
        before = run.steps[key]
        run.steps[key] = replace(before, **changes)  # type: ignore[arg-type]
        if run.steps[key].status != before.status:
            self.emit("step", run.steps[key].status, run, step_key=key, reason=run.steps[key].failure_reason)

    def set_attempt(self, run: _Run, attempt_id: str, **changes: object) -> None:
        self.writable()
        index = next(i for i, a in enumerate(run.attempts) if a.id == attempt_id)
        before = run.attempts[index]
        run.attempts[index] = after = replace(before, **changes)  # type: ignore[arg-type]
        if after.status != before.status:
            if before.status == "running" and after.ended_at is None:
                run.attempts[index] = after = replace(after, ended_at=timestamp())
            self.emit("attempt", after.status, run, step_key=after.step_key, attempt_id=attempt_id,
                      reason=after.failure_reason)

    def set_admission(self, submission: _Submission, admission: AdmissionSnapshot) -> None:
        self.writable()
        before, submission.admission = submission.admission, admission
        if (before.status, before.attempts) != (admission.status, admission.attempts):
            run = self._runs.get(admission.workflow_run_id) if admission.workflow_run_id else None
            self.emit("admission", admission.status, run, submission=submission, reason=admission.failure_reason)

    # Submissions and admission ----------------------------------------------

    def record_submission(
        self, workflow_id: str, payload: object, *, submission_id: str | None = None,
    ) -> SubmissionReceipt:
        self.writable()
        if not isinstance(workflow_id, str) or not workflow_id.strip():
            raise ValueError("workflow_identity_invalid")
        identifier = submission_id if submission_id is not None else str(uuid4())
        text, digest = canonical_json(payload)
        existing = self._submissions.get((workflow_id, identifier))
        if existing is not None:
            if existing.digest != digest:
                raise LedgerError("submission_conflict")
            return SubmissionReceipt(workflow_id, identifier, existing.admission)
        admission = AdmissionSnapshot(workflow_id, "pending", 0)
        self._submissions[(workflow_id, identifier)] = _Submission(
            workflow_id, identifier, text, digest, timestamp(), admission,
        )
        return SubmissionReceipt(workflow_id, identifier, admission)

    def get_submission(self, workflow_id: str, submission_id: str) -> SubmissionSnapshot | None:
        found = self._submissions.get((workflow_id, submission_id))
        if found is None:
            return None
        return SubmissionSnapshot(
            workflow_id, submission_id, found.admission, found.created_at,
            "purged" if found.payload is None else "available",
            None if found.payload is None else json.loads(found.payload),
        )

    def due(self, now_iso: str | None = None) -> tuple[AdmissionCandidate, ...]:
        now = now_iso if now_iso is not None else timestamp()
        ready = [
            item for item in self._submissions.values()
            if item.admission.status == "pending" or (
                item.admission.status == "retrying" and (item.admission.next_retry_at or "") <= now)
        ]
        return tuple(
            AdmissionCandidate(item.workflow_id, item.submission_id,
                               "retrying" if item.admission.status == "retrying" else "pending",
                               item.admission.attempts, item.admission.next_retry_at)
            for item in sorted(ready, key=lambda item: item.created_at)
        )

    def resolve(self, candidate: AdmissionCandidate, definition: AdmittableWorkflow | None) -> AdmissionSnapshot:
        self.writable()
        item = self._submissions[(candidate.workflow_id, candidate.submission_id)]
        current = item.admission
        if current.status in _TERMINAL_ADMISSION:
            return current
        if definition is None or definition.id != candidate.workflow_id:
            self.set_admission(item, AdmissionSnapshot(candidate.workflow_id, "skipped", current.attempts))
            return item.admission
        if isinstance(definition.run_timeout_ms, bool) or definition.run_timeout_ms < 1:
            raise ValueError("workflow_run_timeout_invalid")
        created = timestamp()
        deadline = (parse_timestamp(created) + timedelta(milliseconds=definition.run_timeout_ms)).isoformat(
            timespec="milliseconds").replace("+00:00", "Z")
        run = _Run(WorkflowRunRecord(str(uuid4()), item.workflow_id, item.submission_id, "queued", created, deadline))
        self._runs[run.record.id] = run
        self.emit("run", "queued", run)
        self.set_admission(item, AdmissionSnapshot(
            candidate.workflow_id, "admitted", current.attempts + 1, run.record.id))
        return item.admission

    # Runs ------------------------------------------------------------------

    def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        run = self._runs.get(run_id)
        return None if run is None else replace(run.record, failure_reason=run.failure_reason)

    def runs(self, limit: int, status: str | None = None) -> tuple[WorkflowRunRecord, ...]:
        chosen = [run for run in self._runs.values() if status is None or run.record.status == status]
        chosen.sort(key=lambda run: (run.record.created_at, run.record.id), reverse=True)
        return tuple(replace(run.record, failure_reason=run.failure_reason) for run in chosen[:limit])

    @contextmanager
    def read_snapshot(self) -> Iterator[MemoryStore]:
        if self.read_only:
            yield self  # already a snapshot view
            return
        view = copy.deepcopy(self)  # later writes to self never reach the copy
        view.read_only = True
        yield view

    def journal(self, run_id: str) -> RunJournal:
        return MemoryJournal(self, run_id)

    def active_runs(self, limit: int) -> tuple[WorkflowRunRecord, ...]:
        active = [run.record for run in self._runs.values() if run.record.status in ("queued", "running")]
        return tuple(sorted(active, key=lambda record: record.created_at)[:limit])

    def expire_queued(self) -> None:
        self.writable()
        now = timestamp()
        for run in self._runs.values():
            if run.record.status in ("queued", "waiting") and run.record.deadline_at <= now:
                self.journal(run.record.id).expire()

    def wake_waiting(self, *, every: bool = False) -> None:
        now_ms = time.time() * 1000
        for run in self._runs.values():
            if run.record.status == "waiting" and (every or any(
                    step.kind == "wait_for_event" and step.status == "waiting" and (step.wake_at_ms or 0) <= now_ms
                    for step in run.steps.values())):
                self.set_run(run, "running")

    def open_agent_attempts(self) -> tuple[tuple[str, AttemptRecord], ...]:
        return tuple(
            (run.record.id, attempt) for run in self._runs.values() for attempt in run.attempts
            if run.steps[attempt.step_key].kind == "agent" and (
                attempt.status == "running" or (attempt.status == "committed" and attempt.cleaned_at is None))
        )

    def run(self, run_id: str) -> _Run | None:
        return self._runs.get(run_id)

    # Retention -------------------------------------------------------------

    def purge_payloads(self, now_iso: str, cutoff_iso: str) -> PurgeCounts:
        self.writable()
        for item in self._submissions.values():
            runs = [run for run in self._runs.values()
                    if (run.record.workflow_id, run.record.submission_id) == (item.workflow_id, item.submission_id)]
            if item.terminal_at is None and item.admission.status in _TERMINAL_ADMISSION and all(
                run.record.status not in ("queued", "running", "waiting")
                and all(attempt.status != "running" for attempt in run.attempts) for run in runs
            ):
                item.terminal_at = now_iso
        submissions = outputs = 0
        for item in self._submissions.values():
            if item.terminal_at is None or item.terminal_at > cutoff_iso:
                continue
            if item.payload is not None:
                item.payload, submissions = None, submissions + 1
            for run in self._runs.values():
                if (run.record.workflow_id, run.record.submission_id) != (item.workflow_id, item.submission_id):
                    continue
                for key, step in list(run.steps.items()):
                    if step.status == "completed" and step.output_json is not None:
                        run.steps[key], outputs = replace(step, output_json=None), outputs + 1
                if run.result_json is not None:
                    run.result_json, outputs = None, outputs + 1
        return PurgeCounts(submissions, outputs)


class MemoryJournal:
    def __init__(self, store: MemoryStore, run_id: str):
        self._store = store
        self._run_id = run_id

    @property
    def _run(self) -> _Run:
        run = self._store.run(self._run_id)
        if run is None:
            raise JournalRefused("workflow_run_interrupted")
        return run

    def _require_active(self, interrupted: str = "workflow_run_interrupted") -> _Run:
        run = self._store.run(self._run_id)
        if run is None or run.record.status != "running":
            raise JournalRefused(interrupted)
        if run.record.deadline_at <= timestamp():
            raise JournalRefused("workflow_deadline_exceeded")
        return run

    def _uncertain(self, run: _Run, step: StepRecord) -> bool:
        return (step.kind == "agent" or not step.idempotent) and any(
            a.step_key == step.key and a.status in ("running", "unknown") for a in run.attempts)

    def _close_open_steps(self, run: _Run, reason: str) -> None:
        for workflow_steps in (False, True):
            for step in list(run.steps.values()):
                if (step.kind == "workflow") != workflow_steps or step.status not in ("running", "waiting"):
                    continue
                uncertain = any(
                    child.key.startswith(step.key + "/") and child.status == "indeterminate"
                    for child in run.steps.values()
                ) if workflow_steps else self._uncertain(run, step)
                if uncertain:
                    self._store.set_step(run, step.key, status="indeterminate", failure_reason="step_outcome_unknown")
                else:
                    self._store.set_step(run, step.key, status="failed", failure_reason=reason)

    def _abandon_local_code_attempts(self, run: _Run) -> None:
        for attempt in list(run.attempts):
            if attempt.status == "running" and run.steps[attempt.step_key].kind == "code":
                self._store.set_attempt(run, attempt.id, status="unknown", failure_reason="step_outcome_unknown")

    # Run -------------------------------------------------------------------

    def pinned_version(self) -> tuple[str, str | None] | None:
        run = self._store.run(self._run_id)
        return None if run is None or run.version is None else (run.version, run.result_json)

    def start(self, version: str) -> None:
        self._store.writable()
        run = self._run
        if run.version is not None:
            raise LedgerError("workflow_run_already_started")
        run.version = version
        if run.record.status == "queued":
            self._store.set_run(run, "running")

    def finish(self, status: str, result_json: str | None, reason: str | None) -> None:
        self._store.writable()
        run = self._require_active("step_outcome_unknown")
        run.result_json, run.failure_reason = result_json, reason
        self._store.set_run(run, status)
        self._close_open_steps(run, "workflow_run_interrupted")

    def suspend(self) -> None:
        self._store.set_run(self._require_active(), "waiting")

    def cancel(self) -> Literal["cancelled", "already_terminal", "not_found"]:
        run = self._store.run(self._run_id)
        if run is None:
            return "not_found"
        if run.record.status not in ("queued", "running", "waiting"):
            return "already_terminal"
        self._store.set_run(run, "cancelled")
        self._abandon_local_code_attempts(run)
        self._close_open_steps(run, "workflow_run_interrupted")
        return "cancelled"

    def expire(self) -> None:
        run = self._store.run(self._run_id)
        if run is None or run.record.status not in ("queued", "running", "waiting"):
            return
        self._store.writable()
        uncertain = any(self._uncertain(run, step) for step in run.steps.values())
        self._store.set_run(run, "indeterminate" if uncertain else "timed_out")
        self._abandon_local_code_attempts(run)
        self._close_open_steps(run, "workflow_deadline_exceeded")
        if uncertain:
            run.failure_reason = "step_outcome_unknown"

    def fail(self, reason: str) -> None:
        run = self._store.run(self._run_id)
        if run is not None and run.record.status in ("queued", "running", "waiting"):
            self._store.set_run(run, "failed")
            self._close_open_steps(run, reason)

    def has_model_plan(self) -> bool:
        return any(step.model_plan is not None for step in self._run.steps.values())

    # Steps -----------------------------------------------------------------

    def step_keys(self) -> tuple[str, ...]:
        return tuple(step.key for step in self.steps())

    def step(self, key: str) -> StepRecord | None:
        run = self._store.run(self._run_id)
        return None if run is None else run.steps.get(key)

    def steps(self) -> tuple[StepRecord, ...]:
        run = self._store.run(self._run_id)
        return () if run is None else tuple(sorted(run.steps.values(), key=lambda step: step.seq))

    def insert_step(
        self, key: str, seq: int, kind: StepKind, digest: str, *, status: str,
        idempotent: bool, max_attempts: int, output_json: str | None = None,
        wake_at_ms: int | None = None, agent_id: str | None = None,
    ) -> None:
        self._store.writable()
        run = self._require_active()
        if key in run.steps or any(step.seq == seq for step in run.steps.values()):
            raise LedgerError("workflow_step_duplicate")
        run.steps[key] = StepRecord(key, seq, kind, status, digest, idempotent, max_attempts,
                                    agent_id, output_json, None, wake_at_ms)
        self._store.emit("step", status, run, step_key=key)

    def begin_event_wait(self, key: str, *, seq: int, digest: str, timeout_ms: int) -> EventWait:
        deadline_ms = -(-time.time_ns() // 1_000_000) + timeout_ms
        self.insert_step(key, seq, "wait_for_event", digest, status="waiting", idempotent=True,
                         max_attempts=1, wake_at_ms=deadline_ms)
        wait = self._run.waits[key] = _Wait(str(uuid4()))
        return EventWait(wait.wait_id, deadline_ms)

    def event_wait(self, key: str) -> EventWait | None:
        run = self._store.run(self._run_id)
        if run is None or key not in run.waits:
            return None
        wait = run.waits[key]
        return EventWait(wait.wait_id, run.steps[key].wake_at_ms or 0, wait.resolution is not None)

    def settle_event_wait(
        self, key: str, wait_id: str, signal: ValidatedSignal | None = None,
    ) -> WaitResolution:
        run = self._store.run(self._run_id)
        if run is None or key not in run.waits:
            return "not_waiting"
        wait, step = run.waits[key], run.steps[key]
        if wait.wait_id != wait_id:
            return "stale"
        output = canonical_json(signal.payload)[0] if signal is not None else "null"
        if wait.resolution == "received":
            if step.output_json is None:
                return "unavailable"
            if signal is None:
                return "received"
            return "duplicate" if (output, signal.actor) == (step.output_json, wait.actor) else "conflict"
        if wait.resolution == "timed_out":
            return "expired" if signal is not None else "timed_out"
        if (run.record.status not in ("running", "waiting") or step.status != "waiting"
                or run.record.deadline_at <= timestamp()):
            return "terminal"
        expired = (step.wake_at_ms or 0) <= time.time() * 1000
        if not expired and signal is None:
            return "pending"
        wait.resolution = "timed_out" if expired else "received"
        wait.actor = signal.actor if signal is not None and not expired else None
        self._store.set_step(run, key, status="completed", output_json="null" if expired else output)
        if run.record.status == "waiting":
            self._store.set_run(run, "running")
        if expired:
            return "expired" if signal is not None else "timed_out"
        return "accepted"

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        run = self._require_active("step_outcome_unknown")
        attempt = next((a for a in run.attempts if a.id == attempt_id), None)
        if attempt_id is not None and (attempt is None or attempt.step_key != key or attempt.status != "running"):
            raise JournalRefused("step_outcome_unknown")
        if key not in run.steps or run.steps[key].status not in ("running", "waiting"):
            raise JournalRefused("step_outcome_unknown")
        if attempt_id is not None:
            self._store.set_attempt(run, attempt_id, status="committed")
        self._store.set_step(run, key, status="completed", output_json=encoded)

    def fail_step(self, key: str, reason: str, attempt_id: str | None) -> None:
        run = self._run
        self._end_attempt(run, attempt_id, status="failed", failure_reason=reason)
        if run.steps[key].status == "running":
            self._store.set_step(run, key, status="failed", failure_reason=reason)

    def mark_indeterminate(self, key: str, attempt_id: str) -> None:
        run = self._run
        self._end_attempt(run, attempt_id, status="unknown", failure_reason="step_outcome_unknown")
        self._store.set_step(run, key, status="indeterminate", failure_reason="step_outcome_unknown")

    def _end_attempt(self, run: _Run, attempt_id: str | None, **changes: object) -> None:
        attempt = next((a for a in run.attempts if a.id == attempt_id), None)
        if attempt is not None and attempt.status == "running":
            self._store.set_attempt(run, attempt.id, **changes)

    # Attempts --------------------------------------------------------------

    def attempts(self, key: str) -> tuple[AttemptRecord, ...]:
        run = self._store.run(self._run_id)
        return () if run is None else tuple(a for a in run.attempts if a.step_key == key)

    def attempt(self, attempt_id: str) -> AttemptRecord | None:
        run = self._store.run(self._run_id)
        return None if run is None else next((a for a in run.attempts if a.id == attempt_id), None)

    def usage(self) -> tuple[AttemptUsage, ...]:
        run = self._run
        ordered = sorted(run.attempts, key=lambda a: run.started[a.id])
        usages = (stored_observations(a.observations_json).usage for a in ordered if a.observations_json)
        return tuple(usage for usage in usages if usage is not None)

    def attempt_count(self, key: str) -> int:
        return len(self.attempts(key))

    def start_attempt(self, key: str, *, model_id: str | None = None, model_fallback: bool = False) -> str:
        self._store.writable()
        run = self._require_active()
        attempt = AttemptRecord(
            id=str(uuid4()), step_key=key, status="running", model_id=model_id,
            model_fallback=model_fallback if model_id is not None else None,
        )
        run.attempts.append(attempt)
        run.started[attempt.id] = timestamp()
        self._store.emit("attempt", "running", run, step_key=key, attempt_id=attempt.id)
        return attempt.id

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        run = self._run
        running = [a.id for a in run.attempts if a.step_key == key and a.status == "running"]
        for attempt_id in running:
            self._store.set_attempt(run, attempt_id, status="unknown", failure_reason="step_outcome_unknown")
        if running and (not idempotent or self.attempt_count(key) >= budget):
            self._store.set_step(run, key, status="indeterminate", failure_reason="step_outcome_unknown")

    def fail_code_attempt(self, key: str, attempt_id: str, *, max_attempts: int) -> None:
        run = self._run
        self._end_attempt(run, attempt_id, status="failed", failure_reason="step_failed")
        if self.attempt_count(key) >= max_attempts:
            self._store.set_step(run, key, status="failed", failure_reason="step_failed")

    def fail_agent_attempt(
        self, key: str, attempt_id: str, *, attempt_reason: str,
        technical_exit_code: int | None, step_reason: str | None,
    ) -> None:
        run = self._run
        self._end_attempt(run, attempt_id, status="failed", failure_reason=attempt_reason,
                          technical_exit_code=technical_exit_code)
        if step_reason is not None:
            self._store.set_step(run, key, status="failed", failure_reason=step_reason)

    def record_environment(self, attempt_id: str, encoded: str) -> None:
        self._end_attempt(self._run, attempt_id, environment_json=encoded)

    def record_observations(
        self, attempt_id: str, encoded: str, *, outcome: Literal["committed", "failed"],
    ) -> None:
        run = self._run
        attempt = self.attempt(attempt_id)
        if attempt is not None and attempt.status == outcome and (
                outcome == "committed" or attempt.observations_json is None):
            self._store.set_attempt(run, attempt_id, observations_json=encoded)

    def mark_cleaned(self, attempt_id: str, *, outcome: Literal["committed", "failed"]) -> None:
        attempt = self.attempt(attempt_id)
        if attempt is not None and (outcome == "committed" or attempt.status == "failed"):
            self._store.set_attempt(self._run, attempt_id, cleaned_at=timestamp())

    def discard_attempt(self, attempt_id: str) -> None:
        self._end_attempt(self._run, attempt_id, status="discarded", cleaned_at=timestamp())
