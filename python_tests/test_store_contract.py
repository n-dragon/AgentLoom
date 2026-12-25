"""Contract of the `WorkflowStore` port, played on every storage implementation.

An adapter is conforming when this whole module passes on it: add its factory
to `STORES`. Only the port is used here, never a table or a private attribute.
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Awaitable, Callable, Iterator

import pytest

from agentengine import (
    AdmittableWorkflow, JournalRefused, LedgerError, StrictModel, ValidatedSignal, WorkflowContext, WorkflowDefinition,
    WorkflowLedger,
    WorkflowQuota, WorkflowStore,
)
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.workflow.infrastructure.timestamps import timestamp

from memory_store import MemoryStore
from test_engine import FakeBackend

STORES: dict[str, Callable[[Path], WorkflowStore]] = {
    "sqlite": lambda tmp: WorkflowLedger(tmp / "store.sqlite"),
    "memory": lambda tmp: MemoryStore(),
}


@pytest.fixture(params=sorted(STORES))
def store(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[WorkflowStore]:
    made = STORES[request.param](tmp_path)
    yield made
    if isinstance(made, WorkflowLedger):
        made.close()


def _run(store: WorkflowStore, *, timeout_ms: int = 60_000, payload: object = None) -> str:
    receipt = store.record_submission("w", {"n": 1} if payload is None else payload)
    candidate = next(c for c in store.due() if c.submission_id == receipt.submission_id)
    run_id = store.resolve(candidate, AdmittableWorkflow("w", timeout_ms)).workflow_run_id
    assert run_id is not None
    return run_id


def _running(store: WorkflowStore, **kwargs: int) -> str:
    run_id = _run(store, **kwargs)
    store.journal(run_id).start("1")
    return run_id


def test_admission_creates_one_queued_run_per_submission(store: WorkflowStore) -> None:
    receipt = store.record_submission("w", {"n": 1}, submission_id="s1")
    assert receipt.admission.status == "pending"
    (candidate,) = store.due()
    admitted = store.resolve(candidate, AdmittableWorkflow("w", 60_000))
    assert admitted.status == "admitted" and admitted.attempts == 1 and admitted.workflow_run_id
    assert store.resolve(candidate, AdmittableWorkflow("w", 60_000)) == admitted
    assert store.due() == ()
    run = store.get_run(admitted.workflow_run_id)
    assert run is not None and (run.status, run.workflow_id, run.submission_id) == ("queued", "w", "s1")
    snapshot = store.get_submission("w", "s1")
    assert snapshot is not None and snapshot.input == {"n": 1} and snapshot.admission == admitted


def test_same_submission_id_and_input_returns_the_existing_submission(store: WorkflowStore) -> None:
    # Soumission idempotente : même id et même entrée rendent la soumission existante: a replayed submission finds the first one, at every admission stage.
    first = store.record_submission("w", {"b": 2, "a": 1}, submission_id="s1")
    again = store.record_submission("w", {"a": 1, "b": 2}, submission_id="s1")  # same canonical input
    assert again == first and len(store.due()) == 1
    admitted = store.resolve(store.due()[0], AdmittableWorkflow("w", 60_000))
    assert store.record_submission("w", {"a": 1, "b": 2}, submission_id="s1").admission == admitted
    assert store.due() == () and len(store.active_runs(10)) == 1


def test_same_submission_id_with_another_input_is_a_conflict(store: WorkflowStore) -> None:
    store.record_submission("w", {"n": 1}, submission_id="s1")
    with pytest.raises(LedgerError, match="submission_conflict"):
        store.record_submission("w", {"n": 2}, submission_id="s1")
    snapshot = store.get_submission("w", "s1")
    assert snapshot is not None and snapshot.input == {"n": 1} and len(store.due()) == 1


def test_submission_stays_idempotent_after_its_payload_is_purged(store: WorkflowStore) -> None:
    store.record_submission("w", {"n": 1}, submission_id="s1")
    skipped = store.resolve(store.due()[0], None)
    # The purge marks the submission terminal at `now`; a cutoff equal to `now`
    # then purges it in the same call, whatever the wall clock says.
    now = timestamp()
    assert store.purge_payloads(now, now).submissions_purged == 1
    snapshot = store.get_submission("w", "s1")
    assert snapshot is not None and snapshot.input_state == "purged"
    assert store.record_submission("w", {"n": 1}, submission_id="s1").admission == skipped
    with pytest.raises(LedgerError, match="submission_conflict"):
        store.record_submission("w", {"n": 2}, submission_id="s1")


def test_generated_submission_ids_never_collide(store: WorkflowStore) -> None:
    a, b = store.record_submission("w", {"n": 1}), store.record_submission("w", {"n": 1})
    assert a.submission_id != b.submission_id and len(store.due()) == 2


def test_admission_without_definition_is_skipped(store: WorkflowStore) -> None:
    store.record_submission("w", {}, submission_id="s1")
    (candidate,) = store.due()
    assert store.resolve(candidate, None).status == "skipped"
    assert store.active_runs(10) == ()


def test_active_runs_oldest_first_and_queued_runs_expire(store: WorkflowStore) -> None:
    first = _run(store, timeout_ms=1)
    time.sleep(0.002)
    second = _run(store)
    assert [run.id for run in store.active_runs(10)] == [first, second]
    assert [run.id for run in store.active_runs(1)] == [first]
    time.sleep(0.01)
    store.expire_queued()
    assert store.get_run(first).status == "timed_out"  # type: ignore[union-attr]
    assert [run.id for run in store.active_runs(10)] == [second]


def test_journal_records_and_replays_a_step(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    assert journal.pinned_version() == ("1", None)
    assert store.get_run(run_id).status == "running"  # type: ignore[union-attr]
    journal.insert_step("a", 1, "code", "d", status="running", idempotent=True, max_attempts=1)
    attempt = journal.start_attempt("a")
    journal.commit_step("a", '{"v":1}', attempt_id=attempt)
    again = store.journal(run_id)
    assert again.step("a").status == "completed" and again.step("a").output_json == '{"v":1}'  # type: ignore[union-attr]
    found = again.attempt(attempt)
    assert found is not None and (found.step_key, found.status) == ("a", "committed")
    assert again.attempt("unknown") is None
    journal.finish("completed", '{"r":1}', None)
    assert again.pinned_version() == ("1", '{"r":1}')


def test_stale_attempt_cannot_publish_and_nothing_is_written(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("a", 1, "agent", "d", status="running", idempotent=False, max_attempts=1, agent_id="x")
    attempt = journal.start_attempt("a")
    journal.mark_indeterminate("a", attempt)
    with pytest.raises(JournalRefused) as refused:
        journal.commit_step("a", "{}", attempt_id=attempt)
    assert refused.value.reason == "step_outcome_unknown"
    assert journal.step("a").output_json is None  # type: ignore[union-attr]
    assert journal.attempt(attempt).status == "unknown"  # type: ignore[union-attr]


def test_cancel_closes_the_run_and_refuses_new_writes(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("c", 1, "code", "d", status="running", idempotent=True, max_attempts=1)
    code = journal.start_attempt("c")
    journal.insert_step("g", 2, "agent", "d", status="running", idempotent=False, max_attempts=1, agent_id="x")
    agent = journal.start_attempt("g")
    assert journal.cancel() == "cancelled"
    assert journal.cancel() == "already_terminal"
    assert store.journal("missing").cancel() == "not_found"
    assert store.get_run(run_id).status == "cancelled"  # type: ignore[union-attr]
    assert journal.attempt(code).status == "unknown"  # type: ignore[union-attr]
    assert journal.attempt(agent).status == "running"  # type: ignore[union-attr]  # remote: until stop is confirmed
    assert [(s.status, s.failure_reason) for s in journal.steps()] == [
        ("failed", "workflow_run_interrupted"), ("indeterminate", "step_outcome_unknown"),
    ]
    with pytest.raises(JournalRefused) as refused:
        journal.insert_step("late", 3, "code", "d", status="running", idempotent=True, max_attempts=1)
    assert refused.value.reason == "workflow_run_interrupted"
    journal.discard_attempt(agent)
    assert journal.attempt(agent).status == "discarded"  # type: ignore[union-attr]


def test_deadline_is_indeterminate_only_with_an_uncertain_effect(store: WorkflowStore) -> None:
    certain = _running(store)
    store.journal(certain).expire()
    assert store.get_run(certain).status == "timed_out"  # type: ignore[union-attr]

    uncertain = _running(store)
    journal = store.journal(uncertain)
    journal.insert_step("g", 1, "agent", "d", status="running", idempotent=False, max_attempts=1, agent_id="x")
    journal.start_attempt("g")
    journal.expire()
    assert store.get_run(uncertain).status == "indeterminate"  # type: ignore[union-attr]
    assert journal.step("g").status == "indeterminate"  # type: ignore[union-attr]


def test_finish_and_writes_are_refused_past_the_deadline(store: WorkflowStore) -> None:
    run_id = _running(store, timeout_ms=1)
    time.sleep(0.01)
    journal = store.journal(run_id)
    for write in (lambda: journal.start_attempt("a"), lambda: journal.finish("completed", None, None)):
        with pytest.raises(JournalRefused) as refused:
            write()
        assert refused.value.reason == "workflow_deadline_exceeded"


def test_fail_closes_open_steps_with_the_reason_and_spares_terminal_runs(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("w", 1, "sleep", "d", status="waiting", idempotent=True, max_attempts=1, wake_at_ms=1)
    journal.fail("workflow_failed")
    assert store.get_run(run_id).status == "failed"  # type: ignore[union-attr]
    assert (journal.step("w").status, journal.step("w").failure_reason) == ("failed", "workflow_failed")  # type: ignore[union-attr]
    done = _running(store)
    store.journal(done).finish("completed", None, None)
    store.journal(done).fail("workflow_failed")
    assert store.get_run(done).status == "completed"  # type: ignore[union-attr]


def _waiting(store: WorkflowStore, *, timeout_ms: int = 60_000, run_ms: int = 60_000) -> tuple[str, str]:
    run_id = _running(store, timeout_ms=run_ms)
    journal = store.journal(run_id)
    wait = journal.begin_event_wait("ask", seq=0, digest="d", timeout_ms=timeout_ms)
    assert journal.event_wait("ask") == wait and not wait.resolved
    journal.suspend()
    assert store.get_run(run_id).status == "waiting"  # type: ignore[union-attr]
    assert store.active_runs(10) == ()  # no slot while it waits
    return run_id, wait.wait_id


def test_event_resolves_once_and_wakes_the_suspended_run(store: WorkflowStore) -> None:
    run_id, wait_id = _waiting(store)
    journal = store.journal(run_id)
    signal = ValidatedSignal("ann", {"ok": True})
    assert journal.settle_event_wait("other", wait_id, signal) == "not_waiting"
    assert journal.settle_event_wait("ask", "old", signal) == "stale"
    assert journal.settle_event_wait("ask", wait_id) == "pending"
    store.wake_waiting()  # nothing is due
    assert store.get_run(run_id).status == "waiting"  # type: ignore[union-attr]
    assert journal.settle_event_wait("ask", wait_id, signal) == "accepted"
    assert [run.id for run in store.active_runs(10)] == [run_id]
    assert journal.settle_event_wait("ask", wait_id, signal) == "duplicate"
    assert journal.settle_event_wait("ask", wait_id, ValidatedSignal("bob", {"ok": True})) == "conflict"
    assert journal.settle_event_wait("ask", wait_id) == "received"
    step, wait = journal.step("ask"), journal.event_wait("ask")
    assert step is not None and (step.kind, step.status, step.output_json) == (
        "wait_for_event", "completed", '{"ok":true}')
    assert wait is not None and wait.resolved


def test_wait_deadline_wakes_the_run_and_refuses_a_late_event(store: WorkflowStore) -> None:
    run_id, wait_id = _waiting(store, timeout_ms=1)
    time.sleep(0.01)
    store.wake_waiting()
    assert store.get_run(run_id).status == "running"  # type: ignore[union-attr]
    journal = store.journal(run_id)
    assert journal.settle_event_wait("ask", wait_id, ValidatedSignal("ann", 1)) == "expired"
    assert journal.settle_event_wait("ask", wait_id) == "timed_out"


def test_suspended_run_is_woken_on_demand_cancelled_or_expired(store: WorkflowStore) -> None:
    woken, _ = _waiting(store)
    store.wake_waiting(every=True)
    assert store.get_run(woken).status == "running"  # type: ignore[union-attr]
    cancelled, wait_id = _waiting_beside(store, woken)
    journal = store.journal(cancelled)
    assert journal.cancel() == "cancelled"
    assert journal.settle_event_wait("ask", wait_id, ValidatedSignal("ann", 1)) == "terminal"
    assert (journal.step("ask").status, journal.step("ask").failure_reason) == (  # type: ignore[union-attr]
        "failed", "workflow_run_interrupted")
    with pytest.raises(JournalRefused):
        journal.suspend()

    late = _running(store, timeout_ms=100)
    journal = store.journal(late)
    journal.begin_event_wait("ask", seq=0, digest="d", timeout_ms=60_000)
    journal.suspend()
    time.sleep(0.12)
    store.expire_queued()
    assert store.get_run(late).status == "timed_out"  # type: ignore[union-attr]
    assert (journal.step("ask").status, journal.step("ask").failure_reason) == (  # type: ignore[union-attr]
        "failed", "workflow_deadline_exceeded")


def _waiting_beside(store: WorkflowStore, done: str) -> tuple[str, str]:
    store.journal(done).finish("completed", None, None)
    return _waiting(store)


def test_a_suspended_run_keeps_its_payloads(store: WorkflowStore) -> None:
    run_id, _ = _waiting(store)
    now = timestamp()
    assert store.purge_payloads(now, now).submissions_purged == 0
    assert store.get_run(run_id).status == "waiting"  # type: ignore[union-attr]


def test_restart_makes_a_running_non_idempotent_step_indeterminate(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("c", 1, "code", "d", status="running", idempotent=False, max_attempts=3)
    attempt = journal.start_attempt("c")
    journal.resume_running("c", idempotent=False, budget=3)
    assert journal.attempt(attempt).status == "unknown"  # type: ignore[union-attr]
    assert journal.step("c").status == "indeterminate"  # type: ignore[union-attr]


def test_open_agent_attempts_until_cleaned(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("g", 1, "agent", "d", status="running", idempotent=False, max_attempts=1, agent_id="x")
    journal.insert_step("c", 2, "code", "d", status="running", idempotent=True, max_attempts=1)
    agent = journal.start_attempt("g")
    journal.start_attempt("c")
    assert [(r, a.id, a.status) for r, a in store.open_agent_attempts()] == [(run_id, agent, "running")]
    journal.record_environment(agent, '{"ref":null}')
    journal.commit_step("g", "{}", attempt_id=agent)
    journal.record_observations(agent, "{}", outcome="committed")
    found = journal.attempt(agent)
    assert found is not None and found.environment_json == '{"ref":null}' and found.observations_json == "{}"
    assert [a.status for _r, a in store.open_agent_attempts()] == ["committed"]
    journal.mark_cleaned(agent, outcome="committed")
    assert store.open_agent_attempts() == ()


def test_purge_drops_payloads_of_settled_submissions_and_keeps_identity(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("a", 1, "code", "d", status="running", idempotent=True, max_attempts=1)
    journal.commit_step("a", '{"secret":1}', attempt_id=journal.start_attempt("a"))
    live = _running(store)
    journal.finish("completed", '{"r":1}', None)
    now = timestamp()
    counts = store.purge_payloads(now, now)
    assert (counts.submissions_purged, counts.outputs_purged) == (1, 2)
    run = store.get_run(run_id)
    assert run is not None
    snapshot = store.get_submission("w", run.submission_id)
    assert snapshot is not None and snapshot.input_state == "purged" and snapshot.admission.workflow_run_id == run_id
    assert journal.step("a").output_json is None and journal.pinned_version() == ("1", None)  # type: ignore[union-attr]
    other = store.get_run(live)
    assert other is not None and store.get_submission("w", other.submission_id).input_state == "available"  # type: ignore[union-attr]


def test_observations_follow_status_changes_in_order_until_acknowledged(store: WorkflowStore) -> None:
    store.observe(True)
    run_id = _running(store)
    events = [event for _seq, event in store.observations(100)]
    assert all(event is not None for event in events)
    seqs = [seq for seq, _event in store.observations(100)]
    assert seqs == sorted(seqs)
    assert [(e.type, e.status) for e in events if e is not None] == [
        ("run", "queued"), ("admission", "admitted"), ("run", "running"),
    ] or [(e.type, e.status) for e in events if e is not None] == [
        ("admission", "admitted"), ("run", "queued"), ("run", "running"),
    ]
    assert all(e.workflow_run_id == run_id for e in events if e is not None)
    store.acknowledge(seqs[0])
    assert [seq for seq, _event in store.observations(100)] == seqs[1:]
    store.observe(False)
    store.observe(True)
    assert store.observations(100) == ()


class Input(StrictModel):
    n: int


class Output(StrictModel):
    n: int


@pytest.mark.asyncio
async def test_engine_runs_on_a_store_provided_by_the_host(store: WorkflowStore) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def inc(payload: Input) -> Output:
            return Output(n=payload.n + 1)
        return await ctx.step.code("inc", ctx.input, inc, output_model=Output)

    engine = WorkflowAgentEngine(EngineRuntimeConfig(store=store, poll_interval_s=0.01), FakeBackend())
    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=60_000), input_model=Input, output_model=Output,
        handler=handler,
    ))
    await engine.start()
    submission_id = await engine.submit_workflow("w", {"n": 1})
    async with asyncio.timeout(2):
        while True:
            snapshot = store.get_submission("w", submission_id)
            run_id = snapshot.admission.workflow_run_id if snapshot is not None else None
            run = store.get_run(run_id) if run_id else None
            if run is not None and run.status == "completed":
                break
            await asyncio.sleep(0.01)
    await engine.stop()
    # The host owns the store: still open after the engine stopped.
    assert store.journal(run.id).pinned_version() == ("1", '{"n":2}')


def test_config_takes_exactly_one_storage(tmp_path: Path) -> None:
    for kwargs in ({}, {"storage_path": tmp_path / "s.sqlite", "store": MemoryStore()}):
        with pytest.raises(ValueError, match="workflow_config_invalid"):
            EngineRuntimeConfig(**kwargs)  # type: ignore[arg-type]


class _EmptyStore(MemoryStore):
    def __len__(self) -> int:
        return 0  # falsy, still a store


@pytest.mark.asyncio
async def test_a_falsy_store_is_still_the_host_store() -> None:
    store = _EmptyStore()
    engine = WorkflowAgentEngine(EngineRuntimeConfig(store=store, poll_interval_s=0.01), FakeBackend())
    await engine.start()
    assert engine.ledger is store
    await engine.stop()


def test_runs_newest_first_with_status_and_failure_reason(store: WorkflowStore) -> None:
    older = _running(store)
    time.sleep(0.002)
    newer = _run(store)
    store.journal(older).finish("failed", None, "contract_invalid")
    assert [run.id for run in store.runs(10)] == [newer, older]
    assert [run.id for run in store.runs(1)] == [newer]
    (failed,) = store.runs(10, "failed")
    assert (failed.id, failed.failure_reason) == (older, "contract_invalid")
    assert store.get_run(older).failure_reason == "contract_invalid"  # type: ignore[union-attr]


def test_read_snapshot_ignores_later_writes(store: WorkflowStore) -> None:
    run_id = _running(store)
    with store.read_snapshot() as view:
        store.journal(run_id).insert_step("a", 1, "code", "d", status="running", idempotent=True, max_attempts=1)
        store.journal(run_id).finish("completed", None, None)
        _run(store)
        assert view.get_run(run_id).status == "running"  # type: ignore[union-attr]
        assert view.journal(run_id).steps() == ()
        assert len(view.runs(10)) == 1
    assert store.get_run(run_id).status == "completed"  # type: ignore[union-attr]


def test_attempt_end_time_is_recorded(store: WorkflowStore) -> None:
    run_id = _running(store)
    journal = store.journal(run_id)
    journal.insert_step("a", 1, "code", "d", status="running", idempotent=True, max_attempts=1)
    attempt = journal.start_attempt("a")
    assert journal.attempt(attempt).ended_at is None  # type: ignore[union-attr]
    journal.commit_step("a", "{}", attempt_id=attempt)
    assert journal.attempt(attempt).ended_at is not None  # type: ignore[union-attr]


def test_read_snapshot_refuses_writes(store: WorkflowStore) -> None:
    run_id = _running(store)
    with store.read_snapshot() as view:
        writes: tuple[Callable[[], object], ...] = (
            lambda: view.record_submission("w", {}),
            lambda: view.journal(run_id).cancel(),
            lambda: view.journal(run_id).insert_step("a", 1, "code", "d", status="running", idempotent=True, max_attempts=1),
            view.expire_queued,
        )
        for write in writes:
            with pytest.raises(Exception):
                write()
        assert view.get_run(run_id).status == "running"  # type: ignore[union-attr]
        assert view.journal(run_id).steps() == ()
    assert store.get_run(run_id).status == "running"  # type: ignore[union-attr]


def test_a_snapshot_of_a_snapshot_keeps_the_first_state(store: WorkflowStore) -> None:
    run_id = _running(store)
    with store.read_snapshot() as view:
        store.journal(run_id).finish("completed", None, None)
        with view.read_snapshot() as inner:
            assert inner.get_run(run_id).status == "running"  # type: ignore[union-attr]
        assert view.get_run(run_id).status == "running"  # type: ignore[union-attr]
