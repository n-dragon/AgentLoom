"""Reprise effective et contre-exemples ciblés pour les tests à états du runtime durable (Tests à états (Hypothesis) des invariants critiques du runtime durable).

Complète `test_durable_invariants_stateful.py` (tests d'acceptation, non modifiés).
Le runtime n'a pas de bail temporel : un worker possède la base par le verrou
`flock` exclusif de `WorkflowAgentEngine._take_lock`. Le noyau libère ce verrou
à la mort du processus, ce qui fait office d'« expiration du bail ». La reprise
passe par `resume_running`, qui clôt (fencing) la tentative restée `running`.
Cette machine fait donc passer chaque reprise par ces deux mécanismes réels :

- `start(worker)` acquiert d'abord le verrou réel ; s'il est refusé
  (`workflow_database_already_owned`), un autre worker vivant doit le détenir et
  rien n'est supplanté ;
- `crash(worker)` libère le verrou (mort du processus) ; l'avance d'horloge ne
  libère rien et ne touche que la deadline ;
- une exécution en vol n'est marquée supplantée qu'après une reprise effective :
  verrou acquis, puis tentative précédente close ou nouvelle tentative ouverte
  dans le journal.

Invariants ajoutés : au plus un worker vivant en vol (verrou exclusif), et la
tentative d'une exécution supplantée n'est plus `running` (fencing de reprise).
Chaque guard muté doit échouer sur le message de l'invariant visé, pas sur une
autre assertion.
"""
from __future__ import annotations

from pathlib import Path
from typing import ClassVar, cast

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import invariant, precondition, rule, run_state_machine_as_test
from test_durable_invariants_stateful import (
    SETTINGS, STEP, WORKERS, DurableRuntimeMachine, Execution, Input, Output,
)

from agentengine import WorkflowContext, WorkflowDefinition, WorkflowLedger, WorkflowQuota
from agentengine.agent.infrastructure.backends import ExecutionBackend
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
from agentengine.workflow.application.ports import RunJournal
from agentengine.workflow.application.runtime import execute_workflow_run
from agentengine.workflow.infrastructure.journal import SqliteRunJournal

ZOMBIE_SUCCEEDED = "un exécuteur zombie ne doit jamais réussir"
REPLAYED = "effet non idempotent rejoué"
UNFENCED = "tentative supplantée encore running"


class OwnedRuntimeMachine(DurableRuntimeMachine):
    """Two workers that must own the database lock to run; takeover only after a real resume."""

    last_trace: ClassVar[list[str]] = []

    def __init__(self) -> None:
        super().__init__()
        path = Path(self.directory) / "state.sqlite"
        backend = cast(ExecutionBackend, object())  # never called: only the ownership lock is used
        self.owners = {name: WorkflowAgentEngine(EngineRuntimeConfig(storage_path=path), backend)
                       for name in WORKERS}
        self.attempt_of: dict[int, str] = {}

    # -- harness -------------------------------------------------------------

    def _definition(self, execution_ref: list[Execution]) -> WorkflowDefinition[Input, Output]:
        idempotent = self.idempotent

        async def effect(payload: Input) -> Output:
            execution = execution_ref[0]
            running = [attempt for attempt in self._journal().attempts(STEP) if attempt.status == "running"]
            self.attempt_of[id(execution)] = running[-1].id
            token = len(self.effects) + 1
            self.effects.append((execution.worker, token))
            execution.token = token
            await execution.gate.wait()
            return Output(token=token)

        async def handler(ctx: WorkflowContext[Input]) -> Output:
            return await ctx.step.code(
                STEP, ctx.input, effect, output_model=Output,
                idempotent=idempotent, max_attempts=2,
            )

        return WorkflowDefinition(
            id="wf", version="1", quota=WorkflowQuota(timeout_ms=60_000),
            input_model=Input, output_model=Output, handler=handler,
        )

    def _holds(self, worker: str) -> bool:
        return self.owners[worker]._lock_fd is not None

    def _running_attempts(self) -> set[str]:
        return {attempt.id for attempt in self._journal().attempts(STEP) if attempt.status == "running"}

    def _settle(self, worker: str) -> None:
        """A worker whose run is over stops its engine and releases the lock."""
        execution = self.current[worker]
        if execution is not None and execution.task.done():
            self.owners[worker]._release_lock()

    # -- rules ---------------------------------------------------------------

    @precondition(lambda self: any(
        self.current[name] is None or self.current[name].task.done() for name in WORKERS
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def start(self, worker: str) -> None:
        current = self.current[worker]
        if current is not None and not current.task.done():
            return
        self._record(f"start({worker})")
        if not self._holds(worker):
            try:
                self.owners[worker]._take_lock()
            except RuntimeError as refused:
                assert str(refused) == "workflow_database_already_owned", refused
                assert any(self._holds(other) for other in WORKERS if other != worker), \
                    "verrou refusé sans autre propriétaire"
                return
        in_flight = self._in_flight()
        running_before = self._running_attempts()
        attempts_before = len(self._journal().attempts(STEP))
        ref: list[Execution] = []
        task = self.loop.create_task(execute_workflow_run(self.ledger, self.run_id, self._definition(ref)))
        execution = Execution(worker, task)
        ref.append(execution)
        self.executions.append(execution)
        self.current[worker] = execution
        self._pump()
        running_after = self._running_attempts()
        reopened = len(self._journal().attempts(STEP)) > attempts_before
        for other in in_flight:
            attempt = self.attempt_of.get(id(other))
            fenced = attempt in running_before and attempt not in running_after
            if fenced or reopened:
                other.superseded = True
        self._settle(worker)

    @precondition(lambda self: any(
        execution.in_effect and not execution.crashed for execution in self.executions
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def crash(self, worker: str) -> None:
        execution = self.current[worker]
        if execution is None or execution.crashed or not execution.in_effect:
            return
        self._record(f"crash({worker})")
        execution.crashed = True
        self.current[worker] = None
        self.owners[worker]._release_lock()  # the kernel drops the flock of a dead process

    @precondition(lambda self: any(
        execution.in_effect and not execution.crashed for execution in self.executions
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def commit(self, worker: str) -> None:
        execution = self.current[worker]
        if execution is None or execution.crashed or not execution.in_effect:
            return
        self._record(f"commit({worker})")
        self._release(execution)
        self._settle(worker)

    # -- invariants ----------------------------------------------------------

    @invariant()
    def single_live_owner(self) -> None:
        live = {execution.worker for execution in self.executions
                if execution.in_effect and not execution.crashed}
        assert len(live) <= 1, f"deux workers vivants en vol : {sorted(live)}"
        assert all(self._holds(worker) for worker in live), "worker en vol sans le verrou"

    @invariant()
    def superseded_attempt_fenced(self) -> None:
        running = self._running_attempts()
        for execution in self.executions:
            if execution.superseded and not execution.task.done():
                assert self.attempt_of.get(id(execution)) not in running, UNFENCED

    def teardown(self) -> None:
        try:
            for worker in WORKERS:
                self.owners[worker]._release_lock()
        finally:
            super().teardown()


TestOwnedRuntimeInvariants = OwnedRuntimeMachine.TestCase
TestOwnedRuntimeInvariants.settings = SETTINGS


# -- scripted scenarios ------------------------------------------------------


def _machine() -> OwnedRuntimeMachine:
    machine = OwnedRuntimeMachine()
    machine.choose_step(idempotent=True)
    return machine


def test_live_owner_blocks_takeover() -> None:
    machine = _machine()
    try:
        machine.start("A")
        machine.start("B")  # refused: A is alive and holds the lock
        assert machine.current["B"] is None
        assert not any(execution.superseded for execution in machine.executions)
        machine.commit("A")
        machine.single_commit()
        assert machine.published is not None
    finally:
        machine.teardown()


def test_takeover_after_crash_fences_the_zombie() -> None:
    machine = _machine()
    try:
        machine.start("A")
        zombie = machine.current["A"]
        assert zombie is not None
        machine.crash("A")
        machine.start("B")
        assert zombie.superseded
        statuses = [attempt.status for attempt in machine._journal().attempts(STEP)]
        assert statuses == ["unknown", "running"], statuses
        machine.zombie_wakes(0)
        assert zombie.task.exception() is not None
        machine.commit("B")
        machine.single_commit()
        machine.zombie_rejected()
    finally:
        machine.teardown()


# -- deliberately mutated guards, each tied to its own invariant -------------


class _NoFencingJournal(SqliteRunJournal):
    """Mutant: a commit no longer checks that its physical attempt is still running.

    The attempt is still recorded as committed, so only the zombie guard can
    catch it (unlike `attempt_id=None`, which the single-commit invariant flags
    on a plain `start, commit`)."""

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        if attempt_id is not None:
            self._db.execute(
                "UPDATE wf_imperative_attempts SET status='running',ended_at=NULL WHERE id=?", (attempt_id,),
            )
        super().commit_step(key, encoded, attempt_id=attempt_id)


class _BlindResumeJournal(SqliteRunJournal):
    """Mutant: an attempt of unknown outcome is retried as if the step were idempotent (same budget)."""

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        super().resume_running(key, idempotent=True, budget=budget)


class _UnfencedResumeJournal(SqliteRunJournal):
    """Mutant: a resume leaves the previous attempt `running` instead of closing it."""

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        return None


# The search stops at the first counterexample: a larger budget only costs when a mutant survives.
MUTANT_SETTINGS = settings(SETTINGS, max_examples=1_000)


def _ledger(journal: type[SqliteRunJournal]) -> type[WorkflowLedger]:
    def make(self: WorkflowLedger, run_id: str) -> RunJournal:
        return journal(self, run_id)
    return type(f"{journal.__name__}Ledger", (WorkflowLedger,), {"journal": make})


@pytest.mark.parametrize(("journal", "expected", "max_rules"), [
    # choose_step(True), start(A), crash(A), start(B), zombie_wakes(A)
    pytest.param(_NoFencingJournal, ZOMBIE_SUCCEEDED, 4, id="commit-fencing-removed"),
    # choose_step(False), start(A), crash(A), start(B)
    pytest.param(_BlindResumeJournal, REPLAYED, 3, id="blind-resume"),
    # choose_step(True), start(A), crash(A), start(B)
    pytest.param(_UnfencedResumeJournal, UNFENCED, 3, id="resume-fencing-removed"),
])
def test_mutated_guard_fails_on_its_own_invariant(
    journal: type[SqliteRunJournal], expected: str, max_rules: int,
) -> None:
    machine: type[OwnedRuntimeMachine] = type(f"Mutant{journal.__name__}", (OwnedRuntimeMachine,), {
        "ledger_type": _ledger(journal), "last_trace": [],
    })
    with pytest.raises(AssertionError) as failure:
        run_state_machine_as_test(machine, settings=MUTANT_SETTINGS)
    assert str(failure.value).startswith(expected), str(failure.value)
    rules = [step for step in machine.last_trace if not step.startswith("choose_step")]
    assert 1 <= len(rules) <= max_rules, f"contre-exemple non minimal : {machine.last_trace}"
    assert any(step.startswith("crash") for step in rules), machine.last_trace
