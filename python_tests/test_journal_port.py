"""The durable runtime depends only on its journal port (Architecture cible — Onion Architecture et inversion des dépendances).

An in-memory `RunJournal` runs, replays and refuses workflows without SQLite,
container or network: the replay rules live in the application layer.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Awaitable, Callable, Literal, cast

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition
from agentengine.workflow.application.ports import (
    AttemptRecord, JournalRefused, RunJournal, StepKind, StepRecord, WorkflowStore,
)
from agentengine.workflow.application.runtime import StepError, execute_workflow_run
from agentengine.workflow.domain.records import AdmissionSnapshot, SubmissionSnapshot, WorkflowRunRecord


class Input(StrictModel):
    n: int


class Output(StrictModel):
    value: int


@dataclass
class MemoryJournal:
    """Minimal in-memory journal; `refuse` simulates a cancelled or expired run."""

    run: dict[str, object] = field(default_factory=lambda: {"status": "queued"})
    rows: dict[str, StepRecord] = field(default_factory=dict)
    tries: dict[str, list[AttemptRecord]] = field(default_factory=dict)
    refuse: str | None = None
    pinned: tuple[str, str | None] | None = None

    def _active(self) -> None:
        if self.refuse is not None:
            raise JournalRefused(self.refuse)

    def pinned_version(self) -> tuple[str, str | None] | None:
        return self.pinned

    def start(self, version: str) -> None:
        self.pinned = (version, None)
        self.run["status"] = "running"

    def finish(self, status: str, result_json: str | None, reason: str | None) -> None:
        self._active()
        self.run.update(status=status, reason=reason)
        assert self.pinned is not None
        self.pinned = (self.pinned[0], result_json)

    def has_model_plan(self) -> bool:
        return False

    def step_keys(self) -> tuple[str, ...]:
        return tuple(row.key for row in sorted(self.rows.values(), key=lambda row: row.seq))

    def step(self, key: str) -> StepRecord | None:
        return self.rows.get(key)

    def steps(self) -> tuple[StepRecord, ...]:
        return tuple(sorted(self.rows.values(), key=lambda row: row.seq))

    def insert_step(
        self, key: str, seq: int, kind: StepKind, digest: str, *, status: str,
        idempotent: bool, max_attempts: int, output_json: str | None = None,
        wake_at_ms: int | None = None, agent_id: str | None = None,
    ) -> None:
        self._active()
        self.rows[key] = StepRecord(key, seq, kind, status, digest, idempotent, max_attempts,
                                    agent_id, output_json, None, wake_at_ms)

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        self._active()
        if attempt_id is not None:
            self._set_attempt(key, attempt_id, "committed")
        self.rows[key] = replace(self.rows[key], status="completed", output_json=encoded)

    def fail_step(self, key: str, reason: str, attempt_id: str | None) -> None:
        if attempt_id is not None:
            self._set_attempt(key, attempt_id, "failed")
        self.rows[key] = replace(self.rows[key], status="failed", failure_reason=reason)

    def mark_indeterminate(self, key: str, attempt_id: str) -> None:
        self._set_attempt(key, attempt_id, "unknown")
        self.rows[key] = replace(self.rows[key], status="indeterminate")

    def attempts(self, key: str) -> tuple[AttemptRecord, ...]:
        return tuple(self.tries.get(key, []))

    def attempt_count(self, key: str) -> int:
        return len(self.tries.get(key, []))

    def start_attempt(self, key: str, *, model_id: str | None = None, model_fallback: bool = False) -> str:
        self._active()
        attempt_id = f"{key}#{self.attempt_count(key) + 1}"
        self.tries.setdefault(key, []).append(AttemptRecord(attempt_id, "running", model_id))
        return attempt_id

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        for attempt in self.attempts(key):
            if attempt.status == "running":
                self._set_attempt(key, attempt.id, "unknown")

    def fail_code_attempt(self, key: str, attempt_id: str, *, max_attempts: int) -> None:
        self._set_attempt(key, attempt_id, "failed")
        if self.attempt_count(key) >= max_attempts:
            self.rows[key] = replace(self.rows[key], status="failed", failure_reason="step_failed")

    def fail_agent_attempt(self, key: str, attempt_id: str, *, attempt_reason: str,
                           technical_exit_code: int | None, step_reason: str | None) -> None:
        self._set_attempt(key, attempt_id, "failed")

    def record_environment(self, attempt_id: str, encoded: str) -> None:
        pass

    def record_observations(self, attempt_id: str, encoded: str, *, outcome: Literal["committed", "failed"]) -> None:
        pass

    def mark_cleaned(self, attempt_id: str, *, outcome: Literal["committed", "failed"]) -> None:
        pass

    def _set_attempt(self, key: str, attempt_id: str, status: str) -> None:
        self.tries[key] = [replace(a, status=status) if a.id == attempt_id else a for a in self.tries[key]]


@dataclass
class MemoryStore:
    journal_: MemoryJournal = field(default_factory=MemoryJournal)

    def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        status = cast(str, self.journal_.run["status"])
        return WorkflowRunRecord(run_id, "W", "s1", status, "2026-12-06T00:00:00.000Z",  # type: ignore[arg-type]
                                 "2099-01-01T00:00:00.000Z")

    def get_submission(self, workflow_id: str, submission_id: str) -> SubmissionSnapshot | None:
        admission = AdmissionSnapshot(workflow_id, "admitted", 1, "r1")
        return SubmissionSnapshot(workflow_id, submission_id, admission, "2026-12-06T00:00:00.000Z",
                                  "available", {"n": 4})

    def journal(self, run_id: str) -> RunJournal:
        return self.journal_


def _definition(handler: Callable[[WorkflowContext[Input]], Awaitable[Output]]) -> WorkflowDefinition[Input, Output]:
    return WorkflowDefinition(id="W", version="1", run_timeout_ms=90_000,
                              input_model=Input, output_model=Output, handler=handler)


def test_memory_journal_satisfies_the_ports() -> None:
    journal: RunJournal = MemoryJournal()
    store: WorkflowStore = MemoryStore()
    assert journal.step_keys() == () and store.get_run("r1") is not None


@pytest.mark.asyncio
async def test_workflow_runs_and_replays_on_a_memory_journal() -> None:
    calls: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def double(payload: Input) -> Output:
            calls.append(payload.n)
            return Output(value=payload.n * 2)
        first = await ctx.step.code("double", ctx.input, double, output_model=Output)
        clock = await ctx.step.now("clock")
        await ctx.step.sleep("pause", 0)
        return Output(value=first.value + (1 if clock > 0 else 0))

    store = MemoryStore()
    assert (await execute_workflow_run(store, "r1", _definition(handler))).value == 9
    assert calls == [4]
    assert store.journal_.run["status"] == "completed"
    assert [row.status for row in store.journal_.steps()] == ["completed", "completed", "completed"]

    # Replay of the journal: the completed code step is never executed again.
    store.journal_.run["status"] = "running"
    store.journal_.pinned = ("1", None)
    assert (await execute_workflow_run(store, "r1", _definition(handler))).value == 9
    assert calls == [4]


@pytest.mark.asyncio
async def test_refused_transition_becomes_the_runtime_error() -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            return Output(value=payload.n)
        return await ctx.step.code("work", ctx.input, work, output_model=Output)

    store = MemoryStore()
    store.journal_.pinned = ("1", None)
    store.journal_.run["status"] = "running"
    store.journal_.refuse = "workflow_deadline_exceeded"
    with pytest.raises(StepError, match="workflow_deadline_exceeded"):
        await execute_workflow_run(store, "r1", _definition(handler))
    assert store.journal_.rows == {}
