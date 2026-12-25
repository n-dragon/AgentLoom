"""Tests à états (Hypothesis) des invariants critiques du runtime durable (Tests à états (Hypothesis) des invariants critiques du runtime durable).

Une `RuleBasedStateMachine` pilote le vrai code : `execute_workflow_run` sur un
`WorkflowLedger` SQLite réel, sans modèle parallèle. Deux workers simulés (A, B)
exécutent le même run d'une seule étape `code`, idempotente ou non. L'effet de
l'étape est observé (compteur externe) puis suspendu : on peut donc intercaler
un crash, une reprise par l'autre worker (expiration de bail), le réveil de
l'exécuteur présumé mort (zombie), le commit et l'avance d'une horloge simulée.

Invariants vérifiés après chaque règle :
- un seul commit : au plus une tentative `committed`, l'étape est `completed`
  si et seulement si une tentative l'est, et sa sortie ne change jamais ;
- exécuteur zombie rejeté (Jeton de propriété par exécution de run, vérifié à chaque écriture du journal (anti-exécuteur zombie)) : la sortie d'une exécution supplantée par
  une reprise n'est jamais publiée, et cette exécution ne réussit jamais ;
- état incertain jamais rejoué aveuglément : l'effet d'une étape non
  idempotente s'exécute au plus une fois ;
- deadline non réinitialisée : `deadline_at` reste celle de l'admission, et
  rien n'est commité une fois l'horloge simulée au-delà de la deadline.

Un guard muté délibérément (dans le test, par sous-classe) doit produire un
contre-exemple minimal.
"""
from __future__ import annotations

import asyncio
import shutil
import tempfile
import tomllib
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any, ClassVar

import pytest
from freezegun import freeze_time
from hypothesis import HealthCheck, settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine, initialize, invariant, precondition, rule, run_state_machine_as_test,
)

from agentengine import (
    AdmittableWorkflow, StrictModel, WorkflowContext, WorkflowDefinition, WorkflowLedger, WorkflowQuota,
)
from agentengine.workflow.application.ports import RunJournal
from agentengine.workflow.application.runtime import StepError, execute_workflow_run
from agentengine.workflow.infrastructure.journal import SqliteRunJournal

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = "wf"
STEP = "effect"
RUN_TIMEOUT_MS = 60_000
MAX_ATTEMPTS = 2
WORKERS = ("A", "B")
START = "2026-12-20T10:00:00.000Z"


class Input(StrictModel):
    n: int


class Output(StrictModel):
    token: int


@dataclass
class Execution:
    """One invocation of `execute_workflow_run` by a worker."""

    worker: str
    task: asyncio.Task[Output]
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    token: int | None = None  # set when the effect has run
    superseded: bool = False  # another worker took over while it was in flight
    crashed: bool = False  # presumed dead; may wake up later as a zombie

    @property
    def in_effect(self) -> bool:
        return self.token is not None and not self.gate.is_set() and not self.task.done()


class DurableRuntimeMachine(RuleBasedStateMachine):
    """Two simulated workers, one step: crash / lease expiry / commit / resume."""

    ledger_type: ClassVar[type[WorkflowLedger]] = WorkflowLedger
    last_trace: ClassVar[list[str]] = []

    def __init__(self) -> None:
        super().__init__()
        self.freezer = freeze_time(START, real_asyncio=True)
        self.clock = self.freezer.start()
        self.loop = asyncio.new_event_loop()
        self.directory = tempfile.mkdtemp(prefix="agentengine-640-")
        self.ledger = self.ledger_type(Path(self.directory) / "state.sqlite")
        self.ledger.record_submission(WORKFLOW, {"n": 1}, submission_id="s1")
        run_id = self.ledger.resolve(
            self.ledger.due()[0], AdmittableWorkflow(WORKFLOW, RUN_TIMEOUT_MS),
        ).workflow_run_id
        assert run_id is not None
        self.run_id = run_id
        run = self.ledger.get_run(run_id)
        assert run is not None
        self.deadline = run.deadline_at
        self.elapsed_ms = 0
        self.idempotent = True
        self.executions: list[Execution] = []
        self.current: dict[str, Execution | None] = {name: None for name in WORKERS}
        self.effects: list[tuple[str, int]] = []
        self.published: str | None = None
        self.trace: list[str] = []
        type(self).last_trace = self.trace

    # -- harness -------------------------------------------------------------

    def _journal(self) -> RunJournal:
        return self.ledger.journal(self.run_id)

    def _pump(self) -> None:
        for _ in range(64):
            self.loop.run_until_complete(asyncio.sleep(0))

    def _past_deadline(self) -> bool:
        return self.elapsed_ms >= RUN_TIMEOUT_MS

    def _definition(self, execution_ref: list[Execution]) -> WorkflowDefinition[Input, Output]:
        idempotent = self.idempotent

        async def effect(payload: Input) -> Output:
            execution = execution_ref[0]
            token = len(self.effects) + 1
            self.effects.append((execution.worker, token))
            execution.token = token
            await execution.gate.wait()
            return Output(token=token)

        async def handler(ctx: WorkflowContext[Input]) -> Output:
            return await ctx.step.code(
                STEP, ctx.input, effect, output_model=Output,
                idempotent=idempotent, max_attempts=MAX_ATTEMPTS,
            )

        return WorkflowDefinition(
            id=WORKFLOW, version="1", quota=WorkflowQuota(timeout_ms=RUN_TIMEOUT_MS),
            input_model=Input, output_model=Output, handler=handler,
        )

    def _in_flight(self) -> list[Execution]:
        return [execution for execution in self.executions if execution.in_effect]

    def _record(self, step: str) -> None:
        self.trace.append(step)

    # -- rules ---------------------------------------------------------------

    @initialize(idempotent=st.booleans())
    def choose_step(self, idempotent: bool) -> None:
        self.idempotent = idempotent
        self._record(f"choose_step(idempotent={idempotent})")

    @precondition(lambda self: any(
        self.current[name] is None or self.current[name].task.done() for name in WORKERS
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def start(self, worker: str) -> None:
        """A worker takes the run: first start, restart after crash, or takeover after lease expiry."""
        current = self.current[worker]
        if current is not None and not current.task.done():
            return
        self._record(f"start({worker})")
        for other in self._in_flight():
            other.superseded = True
        ref: list[Execution] = []
        definition = self._definition(ref)
        task = self.loop.create_task(execute_workflow_run(self.ledger, self.run_id, definition))
        execution = Execution(worker, task)
        ref.append(execution)
        self.executions.append(execution)
        self.current[worker] = execution
        self._pump()

    @precondition(lambda self: any(
        execution.in_effect and not execution.crashed for execution in self.executions
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def crash(self, worker: str) -> None:
        """The worker dies between the effect and its commit; its lease will expire."""
        execution = self.current[worker]
        if execution is None or execution.crashed or not execution.in_effect:
            return
        self._record(f"crash({worker})")
        execution.crashed = True
        self.current[worker] = None

    @precondition(lambda self: any(
        execution.in_effect and not execution.crashed for execution in self.executions
    ))
    @rule(worker=st.sampled_from(WORKERS))
    def commit(self, worker: str) -> None:
        """A live worker finishes its effect and tries to commit it."""
        execution = self.current[worker]
        if execution is None or execution.crashed or not execution.in_effect:
            return
        self._record(f"commit({worker})")
        self._release(execution)

    @precondition(lambda self: any(
        execution.in_effect and execution.crashed for execution in self.executions
    ))
    @rule(index=st.integers(min_value=0, max_value=7))
    def zombie_wakes(self, index: int) -> None:
        """An executor presumed dead wakes up and tries to commit its effect."""
        zombies = [execution for execution in self.executions if execution.in_effect and execution.crashed]
        execution = zombies[index % len(zombies)]
        self._record(f"zombie_wakes({execution.worker})")
        self._release(execution)

    @rule(ms=st.integers(min_value=1, max_value=45_000))
    def advance_clock(self, ms: int) -> None:
        self._record(f"advance_clock({ms})")
        self.elapsed_ms += ms
        self.clock.tick(timedelta(milliseconds=ms))

    def _release(self, execution: Execution) -> None:
        before = self._journal().step(STEP)
        past_deadline = self._past_deadline()
        execution.gate.set()
        self._pump()
        assert execution.task.done(), "the released execution must finish"
        after = self._journal().step(STEP)
        succeeded = execution.task.exception() is None
        if execution.superseded:
            assert not succeeded, "un exécuteur zombie ne doit jamais réussir"
        if past_deadline:
            assert not succeeded, "aucun commit après la deadline"
            assert (after is None or after.status != "completed"
                    or (before is not None and before.status == "completed")), \
                "étape commitée après la deadline"
        if succeeded:
            assert execution.task.result() == Output(token=execution.token or 0)

    # -- invariants ----------------------------------------------------------

    @invariant()
    def single_commit(self) -> None:
        journal = self._journal()
        committed = [attempt for attempt in journal.attempts(STEP) if attempt.status == "committed"]
        assert len(committed) <= 1, "deux tentatives commitées pour une seule étape"
        row = journal.step(STEP)
        completed = row is not None and row.status == "completed"
        assert completed == (len(committed) == 1), "étape completed sans exactement une tentative commitée"
        if self.published is not None:
            assert row is not None and row.output_json == self.published, "sortie publiée réécrite"
        if completed:
            assert row is not None
            self.published = row.output_json

    @invariant()
    def zombie_rejected(self) -> None:
        if self.published is None:
            return
        token = Output.model_validate_json(self.published).token
        superseded = {execution.token for execution in self.executions if execution.superseded}
        assert token not in superseded, "la sortie d'un exécuteur zombie a été publiée"

    @invariant()
    def uncertain_never_blindly_replayed(self) -> None:
        if not self.idempotent:
            assert len(self.effects) <= 1, f"effet non idempotent rejoué : {self.effects}"
        assert len(self._journal().attempts(STEP)) <= MAX_ATTEMPTS

    @invariant()
    def deadline_never_reset(self) -> None:
        run = self.ledger.get_run(self.run_id)
        assert run is not None and run.deadline_at == self.deadline, "deadline réinitialisée"

    def teardown(self) -> None:
        try:
            pending = [execution.task for execution in self.executions if not execution.task.done()]
            for task in pending:
                task.cancel()
            if pending:
                self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            for execution in self.executions:
                if execution.task.done() and not execution.task.cancelled():
                    execution.task.exception()
            self.loop.close()
        finally:
            self.ledger.close()
            self.freezer.stop()
            shutil.rmtree(self.directory, ignore_errors=True)


SETTINGS = settings(
    max_examples=150, stateful_step_count=12, deadline=None, database=None, derandomize=True,
    report_multiple_bugs=False, suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much],
)

TestDurableRuntimeInvariants = DurableRuntimeMachine.TestCase
TestDurableRuntimeInvariants.settings = SETTINGS


# -- deliberately mutated guards ---------------------------------------------


class _NoFencingJournal(SqliteRunJournal):
    """Mutant: a commit no longer checks that its physical attempt is still running."""

    def commit_step(self, key: str, encoded: str, *, attempt_id: str | None) -> None:
        super().commit_step(key, encoded, attempt_id=None)


class _NoFencingLedger(WorkflowLedger):
    def journal(self, run_id: str) -> RunJournal:
        return _NoFencingJournal(self, run_id)


class _BlindResumeJournal(SqliteRunJournal):
    """Mutant: an attempt of unknown outcome is retried as if the step were idempotent."""

    def resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        super().resume_running(key, idempotent=True, budget=budget + 10)


class _BlindResumeLedger(WorkflowLedger):
    def journal(self, run_id: str) -> RunJournal:
        return _BlindResumeJournal(self, run_id)


def _mutant(ledger: type[WorkflowLedger]) -> type[DurableRuntimeMachine]:
    return type(f"Mutant{ledger.__name__}", (DurableRuntimeMachine,), {
        "ledger_type": ledger, "last_trace": [],
    })


@pytest.mark.parametrize(("ledger", "max_rules"), [
    # choose_step, start(A), crash(A), start(B), zombie_wakes(A)
    pytest.param(_NoFencingLedger, 4, id="fencing-removed"),
    # choose_step, start(A), crash(A), start(B)
    pytest.param(_BlindResumeLedger, 3, id="blind-resume"),
])
def test_mutated_guard_yields_minimal_counterexample(ledger: type[WorkflowLedger], max_rules: int) -> None:
    machine = _mutant(ledger)
    with pytest.raises(AssertionError):
        run_state_machine_as_test(machine, settings=SETTINGS)
    # Hypothesis replays the shrunk failing example last.
    trace = machine.last_trace
    rules = [step for step in trace if not step.startswith("choose_step")]
    assert 1 <= len(rules) <= max_rules, f"contre-exemple non minimal : {trace}"
    assert not any(step.startswith("advance_clock") for step in rules), trace


def test_stateful_test_dependencies_are_declared_for_ci() -> None:
    """The CI installs `.[dev]`: the stateful tests' libraries must be declared there."""
    project: dict[str, Any] = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dev = project["project"]["optional-dependencies"]["dev"]
    names = {requirement.split(">")[0].split("<")[0].split("=")[0].split("[")[0].strip().lower()
             for requirement in dev}
    assert {"hypothesis", "freezegun"} <= names, sorted(names)
