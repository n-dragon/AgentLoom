"""Incremental Python port of the durable imperative workflow journal (Workflow TypeScript impératif et étapes durables).

Supports code/agent/now/sleep steps, awaited sub-workflows (Composition de workflows — contrats input/output et sous-workflows durables), event waits
(Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable) that release the run's slot, pinned versions, fan-out, durable replay, and a global physical-attempt semaphore
supplied by the orchestrator.
There is NO exactly-once guarantee for effects preceding a journal commit.
The journal is a port (`RunJournal`): this module holds the replay rules,
the infrastructure holds the storage.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from functools import wraps
from typing import (
    Any, Awaitable, Callable, Concatenate, Coroutine, Iterator, ParamSpec, Protocol, Sequence, TypeVar,
)
from contextlib import contextmanager

from pydantic import BaseModel, PydanticUserError, ValidationError

from ...agent.domain.contracts import AgentDefinition, AttemptDiagnostic
from ...agent.domain.environment import AgentEnvironment
from ..domain.canonical import canonical_json
from ..domain.contracts import (
    EventT, Received, TimedOut, WorkflowContext, WorkflowDefinition, WorkflowQuota,
)
from .event_waits import MAX_EVENT_BYTES, EventWaits, PendingEventWait
from .ports import JournalRefused, RunJournal, SteeringJournal, StepRecord, WorkflowStore
from ...agent.application.boundary import ContractViolation
from ...agent.application.execution import NOT_STARTED_REASONS, AgentExecutionError, IsolatedAgentRunner
from ...agent.domain.observations import (
    DEFAULT_PRIOR_TOOL_CALLS, AttemptObservations, PriorAttemptOutcomes, stored_observations,
)

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)
CodeInputT = TypeVar("CodeInputT", bound=BaseModel)
CodeOutputT = TypeVar("CodeOutputT", bound=BaseModel)
P = ParamSpec("P")
T = TypeVar("T")

_FATAL = frozenset((
    "replay_divergence", "step_key_duplicate", "step_key_invalid",
    "step_outcome_unknown",
    "definition_version_unavailable", "agent_backend_unavailable",
))
_TERMINAL = frozenset(("completed", "failed", "cancelled", "timed_out", "indeterminate"))
# Sub-workflow nesting bound (Composition de workflows — contrats input/output et sous-workflows durables): a generated or recursive definition cannot
# grow the journal without limit. Child step keys are "<parent key>/<child key>".
MAX_WORKFLOW_DEPTH = 4
_SCOPE = "/"
# How long a handler may run between two steps, as in the replay frontier: past it, a run
# whose only open steps are event waits is suspended.
_STEP_GAP_S = 1.0
# `StepError` reason of a suspended run: not an outcome, the run resumes by replay.
RUN_WAITING = "workflow_run_waiting"
# Interruptions of the whole run, never journaled as a sub-workflow outcome.
_INTERRUPTED = frozenset(("workflow_run_interrupted", "workflow_deadline_exceeded"))


class _AttemptRow(Protocol):
    @property
    def id(self) -> str: ...
    @property
    def status(self) -> str: ...
    @property
    def observations_json(self) -> str | None: ...


def prior_attempt_outcomes(
    attempts: Sequence[_AttemptRow], attempt_id: str, *, max_calls: int = DEFAULT_PRIOR_TOOL_CALLS,
) -> PriorAttemptOutcomes | None:
    """What attempt `attempt_id` inherits from its step (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise): the tool calls of the last
    earlier attempt that started and failed, read from its journaled observations.

    Derived from the durable journal only, so a host restart or a replay reads the same
    value the attempt was started with (for the same `max_calls`). An attempt refused
    before any start journals no observations and is skipped; None when nothing was
    inherited (first attempt).
    """
    earlier: list[_AttemptRow] = []
    for attempt in attempts:
        if attempt.id == attempt_id:
            break
        earlier.append(attempt)
    else:
        return None
    for attempt in reversed(earlier):
        if attempt.status == "failed" and attempt.observations_json is not None:
            return PriorAttemptOutcomes.from_observations(
                attempt.id, stored_observations(attempt.observations_json), max_calls=max_calls,
            )
    return None


class StepError(RuntimeError):
    """Sanitized, machine-readable workflow failure; never includes raw payloads."""

    def __init__(self, reason: str, step_key: str | None = None):
        self.reason = reason
        self.step_key = step_key
        super().__init__(reason)


@dataclass(frozen=True, slots=True)
class StepSnapshot:
    key: str
    kind: str
    status: str
    sequence: int
    attempts: tuple[str, ...]
    failure_reason: str | None
    attempt_diagnostics: tuple[AttemptDiagnostic, ...] = ()


def _model_value(model: type[OutputT], value: object) -> OutputT:
    try:
        if isinstance(value, BaseModel):
            # Revalidate before converting native values such as date to JSON strings.
            value = value.model_dump(mode="python", warnings="error")
        return model.model_validate(value, strict=True, extra="forbid")
    except (ValidationError, ValueError, TypeError):
        raise StepError("contract_invalid") from None


def _decode_model(model: type[OutputT], raw: str | None) -> OutputT:
    if raw is None:
        raise StepError("replay_divergence")
    try:
        return model.model_validate_json(raw, strict=True, extra="forbid")
    except (ValidationError, ValueError, TypeError):
        raise StepError("replay_divergence") from None


@contextmanager
def _journaled(abort: Callable[[str, str | None], StepError], key: str | None) -> Iterator[None]:
    """Turn a refused journal transition into the runtime error of the same reason."""
    try:
        yield
    except JournalRefused as refused:
        raise abort(refused.reason, key) from None


def _encode_model(value: BaseModel) -> str:
    try:
        return canonical_json(value.model_dump(mode="json", warnings="error"))[0]
    except (TypeError, ValueError):
        raise StepError("contract_invalid") from None


def _busy(
    step: Callable[Concatenate[DurableSteps, P], Coroutine[Any, Any, T]],
) -> Callable[Concatenate[DurableSteps, P], Coroutine[Any, Any, T]]:
    """The step works, or holds a timer: its run is not suspended meanwhile."""
    @wraps(step)
    async def tracked(self: DurableSteps, /, *args: P.args, **kwargs: P.kwargs) -> T:
        with self._working():
            return await step(self, *args, **kwargs)
    return tracked


class DurableSteps:
    """A concurrent StepPort with a replay frontier, bound to one pinned run.

    All newly committed values are revalidated when they are replayed. The
    entire existing journal must be consumed in order before new work starts.
    """

    def __init__(self, ledger: WorkflowStore, run_id: str,
                 agent_runner: IsolatedAgentRunner | None = None,
                 capacity: asyncio.Semaphore | None = None, *, submission_id: str = "",
                 quota: WorkflowQuota | None = None, event_waits: EventWaits | None = None):
        self._journal: RunJournal = ledger.journal(run_id)
        self._quota = quota
        self._run_id = run_id
        self._agent_runner = agent_runner
        self._previous = self._journal.step_keys()
        self._position = 0
        self._seen: set[str] = set()
        self._capacity = capacity or asyncio.Semaphore(1_000_000)
        self._frontier = asyncio.Condition()
        self.fatal: str | None = None
        self.submission_id = submission_id
        self._event_waits = event_waits if event_waits is not None else EventWaits(ledger)
        # Suspension: steps at work, event waits blocked on their wake-up.
        self._working_steps = 0
        self._blocked: list[asyncio.Event] = []
        self._suspend_timer: asyncio.TimerHandle | None = None
        self._handler_task: asyncio.Task[object] | None = None
        self.suspended = False

    @contextmanager
    def _working(self) -> Iterator[None]:
        self._working_steps += 1
        self._rearm()
        try:
            yield
        finally:
            self._working_steps -= 1
            self._rearm()

    @contextmanager
    def _blocked_on(self, wake: asyncio.Event) -> Iterator[None]:
        """Inside `_working`: the step only waits for an event."""
        self._working_steps -= 1
        self._blocked.append(wake)
        self._rearm()
        try:
            yield
        finally:
            self._blocked.remove(wake)
            self._working_steps += 1
            self._rearm()

    def _rearm(self) -> None:
        if self._suspend_timer is not None:
            self._suspend_timer.cancel()
            self._suspend_timer = None
        if (self._handler_task is not None and self.fatal is None
                and self._working_steps == 0 and self._blocked):
            self._suspend_timer = asyncio.get_running_loop().call_later(_STEP_GAP_S, self._suspend)

    def _suspend(self) -> None:
        """Only event waits are left: the run becomes `waiting` and its handler stops."""
        if self._handler_task is None or any(wake.is_set() for wake in self._blocked):
            return  # A settled wait is about to resume the handler.
        try:
            self._journal.suspend()
        except JournalRefused:
            return  # Cancelled or past its deadline: the engine ends the run.
        except Exception:
            self._rearm()  # Transient storage error: the run keeps its slot meanwhile.
            return
        self.suspended = True
        self.fatal = RUN_WAITING  # A handler that ignores its cancellation starts nothing.
        self._handler_task.cancel()

    def _bind(self, task: asyncio.Task[object] | None) -> None:
        """The task to stop on suspension; without one the run is never suspended."""
        self._handler_task = task

    def _close(self) -> None:
        """The handler is over: release the waits of the branches it left behind."""
        self._handler_task = None
        if self.fatal is None:
            self.fatal = "workflow_run_interrupted"
        self._rearm()
        for wake in self._blocked:
            wake.set()

    def _abort(self, reason: str, key: str | None = None) -> StepError:
        if reason in _FATAL and self.fatal is None:
            self.fatal = reason
        return StepError(reason, key)

    @_busy
    async def _check(self, key: str, kind: str, digest: str) -> StepRecord | None:
        if not isinstance(key, str) or not key.strip() or len(key) > 256:
            raise self._abort("step_key_invalid", key)
        async with self._frontier:
            if self.fatal is not None:
                raise self._abort(self.fatal, key)
            if key in self._seen:
                raise self._abort("step_key_duplicate", key)
            self._seen.add(key)
            # A new side effect may not run before every previously recorded
            # step has replayed. Parallel branches can arrive in any order.
            while self._position < len(self._previous) and (
                key not in self._previous or
                key != self._previous[self._position]
            ):
                if key in self._previous[:self._position]:
                    raise self._abort("replay_divergence", key)
                try:
                    await asyncio.wait_for(self._frontier.wait(), timeout=1.0)
                except TimeoutError:
                    raise self._abort("replay_divergence", key) from None
                if self.fatal is not None:
                    raise self._abort(self.fatal, key)
            if self._position < len(self._previous):
                row = self._journal.step(key)
                if (row is None or row.seq != self._position or
                        row.kind != kind or row.input_digest != digest):
                    raise self._abort("replay_divergence", key)
            else:
                if key in self._previous:
                    raise self._abort("replay_divergence", key)
                row = None
            self._position += 1
            self._frontier.notify_all()
            return row

    def _insert(
        self, key: str, kind: str, digest: str,
        *, idempotent: bool, max_attempts: int, wake_at_ms: int | None = None,
        agent_id: str | None = None,
    ) -> None:
        # The journal re-checks the run inside its write transaction.
        with _journaled(self._abort, key):
            self._journal.insert_step(
                key, self._position - 1, kind, digest,  # type: ignore[arg-type]
                status="waiting" if kind == "sleep" else "running",
                idempotent=idempotent, max_attempts=max_attempts,
                wake_at_ms=wake_at_ms, agent_id=agent_id,
            )

    def _commit(self, key: str, encoded: str, *, attempt_id: str | None = None) -> None:
        if self.fatal is not None:
            raise self._abort(self.fatal, key)
        with _journaled(self._abort, key):
            self._journal.commit_step(key, encoded, attempt_id=attempt_id)

    def _fail_step(self, key: str, reason: str, attempt_id: str | None) -> None:
        self._journal.fail_step(key, reason, attempt_id)

    def _attempt(self, key: str, *, model_id: str | None = None, model_fallback: bool = False) -> str:
        with _journaled(self._abort, key):
            return self._journal.start_attempt(key, model_id=model_id, model_fallback=model_fallback)

    def _resume_running(self, key: str, *, idempotent: bool, budget: int) -> None:
        self._journal.resume_running(key, idempotent=idempotent, budget=budget)

    @_busy
    async def code(
        self,
        key: str,
        payload: CodeInputT,
        execute: Callable[[CodeInputT], Awaitable[CodeOutputT]],
        *,
        output_model: type[CodeOutputT],
        idempotent: bool = True,
        max_attempts: int = 3,
    ) -> CodeOutputT:
        if not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or max_attempts < 1:
            raise self._abort("contract_invalid", key)
        if not isinstance(idempotent, bool):
            raise self._abort("contract_invalid", key)
        if not isinstance(payload, BaseModel):
            raise self._abort("contract_invalid", key)
        # No model_construct bypass: serialize and strictly validate.
        checked = _model_value(type(payload), payload)
        digest = canonical_json(checked.model_dump(mode="json"))[1]
        row = await self._check(key, "code", digest)
        if row is None:
            self._insert(key, "code", digest, idempotent=idempotent, max_attempts=max_attempts)
        elif row.idempotent != idempotent or row.max_attempts != max_attempts:
            raise self._abort("replay_divergence", key)
        elif row.status == "completed":
            try:
                return _decode_model(output_model, row.output_json)
            except StepError:
                raise self._abort("replay_divergence", key) from None
        elif row.status == "failed":
            raise StepError(row.failure_reason or "step_failed", key)
        elif row.status == "indeterminate":
            raise self._abort("step_outcome_unknown", key)
        else:
            self._resume_running(key, idempotent=idempotent, budget=max_attempts)
        state = self._journal.step(key)
        if state is None or state.status == "indeterminate":
            raise self._abort("step_outcome_unknown", key)
        async with self._capacity:
            while True:
                previous = self._journal.attempt_count(key)
                if previous >= max_attempts:
                    self._fail_step(key, "step_failed", None)
                    raise StepError("step_failed", key)
                attempt = self._attempt(key)
                try:
                    output = await execute(checked)
                    validated = _model_value(output_model, output)
                    encoded = _encode_model(validated)
                except StepError:
                    self._fail_step(key, "contract_invalid", attempt)
                    raise StepError("contract_invalid", key) from None
                except Exception:
                    # Exceptions are never put in the journal (privacy).
                    self._journal.fail_code_attempt(key, attempt, max_attempts=max_attempts)
                    if previous + 1 >= max_attempts:
                        raise StepError("step_failed", key) from None
                    await asyncio.sleep(min(60, 2 ** min(6, previous)))
                    continue
                self._commit(key, encoded, attempt_id=attempt)
                return validated

    async def now(self, key: str) -> int:
        digest = canonical_json(None)[1]
        row = await self._check(key, "now", digest)
        if row is None:
            # Value and step are committed atomically; no replay clock drift.
            epoch_ms = int(time.time() * 1000)
            with _journaled(self._abort, key):
                self._journal.insert_step(
                    key, self._position - 1, "now", digest, status="completed",
                    idempotent=True, max_attempts=1, output_json=str(epoch_ms),
                )
            return epoch_ms
        if row.status != "completed" or row.output_json is None:
            raise self._abort("replay_divergence", key)
        try:
            value: object = json.loads(row.output_json)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                return value
        except (ValueError, TypeError):
            pass
        raise self._abort("replay_divergence", key)

    @_busy
    async def sleep(self, key: str, ms: int) -> None:
        if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0 or ms > 2_147_483_647:
            raise self._abort("contract_invalid", key)
        digest = canonical_json({"ms": ms})[1]
        row = await self._check(key, "sleep", digest)
        if row is None:
            wake = int(time.time() * 1000) + ms
            self._insert(key, "sleep", digest, idempotent=True, max_attempts=1, wake_at_ms=wake)
        elif row.status == "completed":
            return
        elif row.status != "waiting":
            raise self._abort("replay_divergence", key)
        row = self._journal.step(key)
        if row is None or not isinstance(row.wake_at_ms, int):
            raise self._abort("replay_divergence", key)
        seconds = max(0.0, (row.wake_at_ms - time.time() * 1000) / 1000)
        await asyncio.sleep(seconds)
        self._commit(key, "null")

    @_busy
    async def wait_for_event(
        self, key: str, *, event_model: type[EventT], timeout_ms: int,
        request: BaseModel | None = None,
    ) -> Received[EventT] | TimedOut:
        invalid = "replay_divergence" if key in self._previous else "contract_invalid"
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= 2_147_483_647:
            raise self._abort(invalid, key)
        if not isinstance(event_model, type) or not issubclass(event_model, BaseModel):
            raise self._abort(invalid, key)
        if request is not None and not isinstance(request, BaseModel):
            raise self._abort(invalid, key)
        try:
            shown = None if request is None else request.model_dump(mode="json", warnings="error")
            if len(canonical_json(shown)[0].encode("utf-8")) > MAX_EVENT_BYTES:
                raise ValueError("workflow_wait_request_oversized")
            digest = canonical_json({
                "timeout_ms": timeout_ms, "request": shown,
                "model": event_model.model_json_schema(mode="validation"),
            })[1]
        except (TypeError, ValueError, PydanticUserError):
            raise self._abort(invalid, key) from None

        row = await self._check(key, "wait_for_event", digest)
        if row is None:
            with _journaled(self._abort, key):
                wait = self._journal.begin_event_wait(
                    key, seq=self._position - 1, digest=digest, timeout_ms=timeout_ms,
                )
        else:
            saved = self._journal.event_wait(key)
            if saved is None or row.status not in ("waiting", "completed"):
                raise self._abort("replay_divergence", key)
            wait = saved
        wake = asyncio.Event()
        if not wait.resolved:
            self._event_waits.register(
                PendingEventWait(self._run_id, key, wait.wait_id, wait.deadline_ms, shown), event_model, wake,
            )
        while True:
            # Arm before reading the durable outcome: a lost notification is harmless.
            wake.clear()
            state = self._journal.settle_event_wait(key, wait.wait_id)
            if state == "received":
                stored = self._journal.step(key)
                try:
                    return Received(_decode_model(event_model, stored.output_json if stored else None))
                except StepError:
                    raise self._abort("replay_divergence", key) from None
            if state == "timed_out":
                return TimedOut()
            if state == "terminal":
                raise self._abort("workflow_run_interrupted", key)
            if state != "pending":
                raise self._abort("replay_divergence", key)
            seconds = max(0.0, wait.deadline_ms / 1000 - time.time())
            with self._blocked_on(wake):
                try:
                    await asyncio.wait_for(wake.wait(), seconds)
                except TimeoutError:
                    pass
            if self.fatal is not None:
                raise self._abort(self.fatal, key)

    @_busy
    async def agent(
        self,
        key: str,
        definition: AgentDefinition[CodeInputT, CodeOutputT],
        payload: CodeInputT,
        *,
        idempotent: bool = False,
        max_attempts: int | None = None,
    ) -> CodeOutputT:
        runner = self._agent_runner
        if runner is None:
            raise self._abort("agent_backend_unavailable", key)
        budget = max_attempts if max_attempts is not None else definition.quota.max_attempts
        if not isinstance(budget, int) or isinstance(budget, bool) or budget < 1:
            raise self._abort("contract_invalid", key)
        if not isinstance(payload, BaseModel) or not isinstance(idempotent, bool):
            raise self._abort("contract_invalid", key)
        checked = _model_value(definition.input_model, payload)
        digest = canonical_json(checked.model_dump(mode="json"))[1]
        row = await self._check(key, "agent", digest)
        if row is None:
            self._insert(
                key, "agent", digest, idempotent=idempotent, max_attempts=budget,
                agent_id=definition.id,
            )
        elif (row.agent_id != definition.id or row.idempotent != idempotent
              or row.max_attempts != budget or row.model_plan is not None):
            # A step journaled with a fallback plan (removed in v7, Supprimer le repli sur quota (fallback_models, fallbacks, AgentFallback)) cannot be resumed.
            raise self._abort("replay_divergence", key)
        elif row.status == "completed":
            try:
                return _decode_model(definition.output_model, row.output_json)
            except StepError:
                raise self._abort("replay_divergence", key) from None
        elif row.status == "failed":
            raise StepError(row.failure_reason or "step_failed", key)
        elif row.status == "indeterminate":
            raise self._abort("step_outcome_unknown", key)

        async with self._capacity:
            # Value-free diagnostics of the last contract_invalid attempt in this
            # process (Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement). Ephemeral: never journaled; lost on recovery.
            retry_hint: tuple[str, ...] = ()
            while True:
                attempts = self._journal.attempts(key)
                running = [item for item in attempts if item.status == "running"]
                if len(running) > 1:
                    raise self._abort("step_outcome_unknown", key)
                recover = bool(running)
                used = len(attempts)
                if recover:
                    attempt = running[0].id
                else:
                    if used >= budget:
                        self._fail_step(key, "step_failed", None)
                        raise StepError("step_failed", key)
                    refusal = self._run_budget_refusal(runner, definition.engine)
                    if refusal is not None:
                        self._fail_step(key, refusal, None)
                        raise StepError(refusal, key)
                    attempt = self._attempt(key, model_id=definition.model)
                    used += 1
                environment: AgentEnvironment | None = None
                try:
                    hint: dict[str, object] = {} if recover or not retry_hint else {"validation_errors": retry_hint}
                    inherited = None if recover else prior_attempt_outcomes(
                        self._journal.attempts(key), attempt,
                        max_calls=getattr(runner, "max_prior_tool_calls", DEFAULT_PRIOR_TOOL_CALLS),
                    )
                    if inherited is not None:  # Passed only when set, like `validation_errors`.
                        hint["prior_attempt_outcomes"] = inherited
                    if not recover and (definition.environment is not None or definition.skills):
                        # Journal what the attempt runs with before anything starts;
                        # a recovered attempt keeps the environment it was started with.
                        environment = await runner.resolve_environment(
                            definition, run_id=self._run_id, attempt_id=attempt,
                        )
                        self._journal_environment(attempt, definition, environment)
                    typed = await runner.invoke(
                        definition, checked, run_id=self._run_id,
                        attempt_id=attempt, recover=recover, environment=environment, **hint,  # type: ignore[arg-type]
                    )
                    encoded = _encode_model(typed)
                    self._commit(key, encoded, attempt_id=attempt)
                    # Observability is best-effort after the durable result
                    # commit. A telemetry/storage failure must never convert a
                    # committed business step into a failed workflow.
                    try:
                        telemetry: AttemptObservations = await runner.observations(attempt)
                        self._journal.record_observations(
                            attempt, telemetry.model_dump_json(), outcome="committed",
                        )
                        self._confirm_steers(attempt, telemetry)
                    except Exception:
                        pass
                    try:
                        await runner.cleanup(attempt)
                        self._journal.mark_cleaned(attempt, outcome="committed")
                    except Exception:
                        # Committed results are never undone by cleanup failure.
                        pass
                    return typed
                except (ContractViolation, AgentExecutionError) as failure:
                    reason = failure.reason
                    retry_hint = failure.diagnostics if isinstance(failure, ContractViolation) else ()
                    ambiguous = reason in (
                        "backend_failed", "backend_result_invalid", "result_unavailable",
                    )
                    if ambiguous:
                        # A remote process may have applied effects; NEVER start a new
                        # container just because reading status/results failed.
                        self._journal.mark_indeterminate(key, attempt)
                        raise self._abort("step_outcome_unknown", key) from None
                    technical_code = failure.technical_exit_code if isinstance(failure, AgentExecutionError) else None
                    # The attempt keeps the precise cause; the step keeps the contract reason (definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…)).
                    attempt_reason = (failure.detail if isinstance(failure, AgentExecutionError) else None) or reason
                    final = used >= budget
                    self._journal.fail_agent_attempt(
                        key, attempt, attempt_reason=attempt_reason,
                        technical_exit_code=technical_code, step_reason=reason if final else None,
                    )
                    if reason not in NOT_STARTED_REASONS:
                        await self._cleanup_failed_agent(runner, key, attempt)
                    if final:
                        raise StepError(reason, key) from None
                    continue

    def _run_budget_refusal(self, runner: IsolatedAgentRunner, engine: str) -> str | None:
        """Why no new agent attempt may start under the run's budget, or None.

        Checked before each new attempt against what the run's attempts reported.
        shortcut: an attempt already running is never cut, so parallel steps can
        overshoot by their running attempts; an attempt that reported nothing counts 0.
        """
        quota = self._quota
        if quota is None or (quota.max_tokens is None and quota.max_cost_usd is None):
            return None
        measures = runner.usage_measures(engine)
        if ((quota.max_tokens is not None and "tokens" not in measures)
                or (quota.max_cost_usd is not None and "cost" not in measures)):
            return "run_budget_unmeasurable"
        usages = self._journal.usage()
        tokens = sum((u.input_tokens or 0) + (u.output_tokens or 0) for u in usages)
        cost = sum(u.cost_usd or 0.0 for u in usages)
        if ((quota.max_tokens is not None and tokens >= quota.max_tokens)
                or (quota.max_cost_usd is not None and cost >= quota.max_cost_usd)):
            return "run_budget_exceeded"
        return None

    def _journal_environment(
        self, attempt: str, definition: AgentDefinition[InputT, OutputT], environment: AgentEnvironment | None,
    ) -> None:
        content = environment.model_dump(mode="json") if environment is not None else None
        encoded, _ = canonical_json({
            "ref": definition.environment.id if definition.environment is not None else None,
            "skills": [skill.id for skill in definition.skills],
            "mcp_servers": [server.id for server in definition.mcp_servers],
            "digest": canonical_json(content)[1],
            "environment": content,
        })
        self._journal.record_environment(attempt, encoded)

    def _confirm_steers(self, attempt: str, telemetry: AttemptObservations) -> None:
        """Steering messages the worker reported handed to its engine (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn))."""
        if telemetry.steers_applied and isinstance(self._journal, SteeringJournal):
            self._journal.confirm_steers(attempt, telemetry.steers_applied)

    async def _cleanup_failed_agent(self, runner: IsolatedAgentRunner, key: str, attempt: str) -> None:
        # Collect before cleanup, while the failed remote attempt still exists.
        # A telemetry failure must not change the failure or retry decision.
        try:
            telemetry = await runner.observations(attempt)
            self._journal.record_observations(attempt, telemetry.model_dump_json(), outcome="failed")
            self._confirm_steers(attempt, telemetry)
        except Exception:
            pass
        try:
            await runner.cleanup(attempt)
            self._journal.mark_cleaned(attempt, outcome="failed")
        except Exception:
            # Never overlap an unconfirmed old remote attempt.
            raise self._abort("step_outcome_unknown", key) from None

    async def workflow(
        self,
        key: str,
        definition: WorkflowDefinition[InputT, OutputT],
        payload: InputT,
        *,
        digest: str | None = None,
    ) -> OutputT:
        return await self._workflow(key, definition, payload, digest=digest, depth=1)

    async def _workflow(
        self,
        key: str,
        definition: WorkflowDefinition[InputT, OutputT],
        payload: InputT,
        *,
        digest: str | None,
        depth: int,
    ) -> OutputT:
        """Durable awaited sub-workflow (Composition de workflows — contrats input/output et sous-workflows durables), executed inside the parent run.

        The child definition is supplied ad hoc by the caller (no registry);
        its id, version, optional artifact digest and validated input form the
        step identity. Child steps are journaled in the parent run under
        ``<key>/``, so the child shares the parent's durability, deadline,
        cancellation and attempt capacity. Like a handler, the child is always
        re-executed on replay: its committed steps replay from the journal and
        a completed step returns the committed output. The child's own
        ``quota`` is not applied: the parent deadline and budget bound it.
        """
        if not isinstance(definition, WorkflowDefinition):
            raise self._abort("contract_invalid", key)
        if depth > MAX_WORKFLOW_DEPTH:
            raise self._abort("workflow_depth_exceeded", key)
        if digest is not None and (not isinstance(digest, str) or not 1 <= len(digest) <= 256):
            raise self._abort("contract_invalid", key)
        # A recorded key was journaled with an identity that passed these
        # checks: if the call now fails them, the identity changed. Report
        # the divergence, not a symptom of it.
        invalid = "replay_divergence" if key in self._previous else "contract_invalid"
        if not isinstance(payload, BaseModel):
            raise self._abort(invalid, key)
        # Same boundary as a submitted workflow input: JSON-mode strict validation.
        try:
            typed = definition.input_model.model_validate_json(
                json.dumps(payload.model_dump(mode="json")), strict=True,
            )
        except (ValidationError, ValueError, TypeError):
            raise self._abort(invalid, key) from None
        identity = canonical_json({
            "workflow": definition.id, "version": definition.version, "digest": digest,
            "input": typed.model_dump(mode="json"),
        })[1]
        # Identity first: another (retired) version under a recorded key is a
        # divergence; the recorded version since retired is unavailable.
        row = await self._check(key, "workflow", identity)
        if definition.retired:
            raise self._abort("definition_version_unavailable", key)
        if row is None:
            self._insert(key, "workflow", identity, idempotent=True, max_attempts=1)
        elif row.status == "indeterminate":
            raise self._abort("step_outcome_unknown", key)
        context = WorkflowContext(
            input=typed, workflow_id=definition.id, version=definition.version,
            workflow_run_id=self._run_id, submission_id=self.submission_id,
            step=ScopedSteps(self, key + _SCOPE, depth),
        )
        try:
            result = await definition.handler(context)
            validated = _model_value(definition.output_model, result)
        except StepError as error:
            if self.fatal is not None:
                raise self._abort(self.fatal, key) from None
            if error.reason in _INTERRUPTED:
                # Run cancelled or past its deadline: not an outcome of the child.
                raise StepError(error.reason, key) from None
            self._record_child_failure(key, row, error.reason)
            raise StepError(error.reason, key) from None
        except Exception:
            if self.fatal is not None:
                raise self._abort(self.fatal, key) from None
            self._record_child_failure(key, row, "workflow_failed")
            raise StepError("workflow_failed", key) from None
        if self.fatal is not None:
            # The child swallowed a fatal error (e.g. an inner replay_divergence)
            # and returned: never journal an outcome for a doomed run.
            raise self._abort(self.fatal, key)
        if row is not None and row.status == "completed":
            stored = _decode_model(definition.output_model, row.output_json)
            if _encode_model(stored) != _encode_model(validated):
                raise self._abort("replay_divergence", key)
            return stored
        if row is not None and row.status == "failed":
            # A recorded failure that now succeeds means a nondeterministic child.
            raise self._abort("replay_divergence", key)
        self._commit(key, _encode_model(validated))
        return validated

    def _record_child_failure(self, key: str, row: StepRecord | None, reason: str) -> None:
        """Journal a child failure once; a committed outcome is never rewritten.

        On replay the child re-executes like a handler. A failure after a
        recorded success, or with another reason than the recorded failure,
        means a nondeterministic child: fatal ``replay_divergence``.
        """
        if row is not None and row.status == "completed":
            raise self._abort("replay_divergence", key)
        if row is not None and row.status == "failed":
            if row.failure_reason != reason:
                raise self._abort("replay_divergence", key)
            return
        self._fail_step(key, reason, None)

    def consumed(self) -> bool:
        return self._position >= len(self._previous) and self.fatal is None

    def snapshots(self) -> tuple[StepSnapshot, ...]:
        result: list[StepSnapshot] = []
        for row in self._journal.steps():
            attempts = self._journal.attempts(row.key)
            result.append(StepSnapshot(
                row.key, row.kind, row.status, row.seq,
                tuple(attempt.status for attempt in attempts),
                row.failure_reason,
                tuple(AttemptDiagnostic(
                    attempt.model_id, attempt.model_fallback,
                    attempt.technical_exit_code, attempt.failure_reason,
                ) for attempt in attempts),
            ))
        return tuple(result)


class ScopedSteps:
    """StepPort of a sub-workflow: every key is prefixed by the parent step key."""

    def __init__(self, parent: DurableSteps, prefix: str, depth: int):
        self._parent = parent
        self._prefix = prefix
        self._depth = depth

    @property
    def fatal(self) -> str | None:
        return self._parent.fatal

    def _key(self, key: str) -> str:
        if not isinstance(key, str) or not key.strip():
            raise self._parent._abort("step_key_invalid", key)
        return self._prefix + key

    async def agent(
        self, key: str, definition: AgentDefinition[CodeInputT, CodeOutputT], payload: CodeInputT,
        *, idempotent: bool = False, max_attempts: int | None = None,
    ) -> CodeOutputT:
        return await self._parent.agent(self._key(key), definition, payload,
                                        idempotent=idempotent, max_attempts=max_attempts)

    async def code(
        self, key: str, payload: CodeInputT, execute: Callable[[CodeInputT], Awaitable[CodeOutputT]],
        *, output_model: type[CodeOutputT], idempotent: bool = True, max_attempts: int = 3,
    ) -> CodeOutputT:
        return await self._parent.code(self._key(key), payload, execute, output_model=output_model,
                                       idempotent=idempotent, max_attempts=max_attempts)

    async def now(self, key: str) -> int:
        return await self._parent.now(self._key(key))

    async def sleep(self, key: str, ms: int) -> None:
        await self._parent.sleep(self._key(key), ms)

    async def wait_for_event(
        self, key: str, *, event_model: type[EventT], timeout_ms: int,
        request: BaseModel | None = None,
    ) -> Received[EventT] | TimedOut:
        return await self._parent.wait_for_event(
            self._key(key), event_model=event_model, timeout_ms=timeout_ms, request=request,
        )

    async def workflow(
        self, key: str, definition: WorkflowDefinition[InputT, OutputT], payload: InputT,
        *, digest: str | None = None,
    ) -> OutputT:
        return await self._parent._workflow(self._key(key), definition, payload,
                                            digest=digest, depth=self._depth + 1)


def _finish(journal: RunJournal, status: str, result_json: str | None, reason: str | None) -> None:
    try:
        journal.finish(status, result_json, reason)
    except JournalRefused as refused:
        raise StepError(refused.reason) from None


async def execute_workflow_run(
    store: WorkflowStore,
    run_id: str,
    definition: WorkflowDefinition[InputT, OutputT],
    agent_runner: IsolatedAgentRunner | None = None,
    capacity: asyncio.Semaphore | None = None,
    *, event_waits: EventWaits | None = None,
) -> OutputT:
    """Execute one admitted workflow by replaying previously committed steps.

    One orchestrator owns the journal. A hard crash leaves in-flight code
    attempts unknown; idempotent steps can retry, non-idempotent steps become
    indeterminate.

    A run that only waits for events is suspended: it raises `StepError`
    `workflow_run_waiting`, with nothing left running. Call again once an event
    or `WorkflowStore.wake_waiting` has moved the run back to `running`.
    """
    if event_waits is not None and event_waits.store is not store:
        raise ValueError("workflow_event_wait_store_mismatch")
    run = store.get_run(run_id)
    if run is None or definition.id != run.workflow_id:
        raise StepError("definition_unavailable")
    if run.status in _TERMINAL and run.status != "completed":
        raise StepError("workflow_not_active")
    if run.status == "waiting":
        raise StepError(RUN_WAITING)
    snap = store.get_submission(run.workflow_id, run.submission_id)
    if snap is None or snap.input_state != "available":
        raise StepError("workflow_payload_unavailable")
    journal = store.journal(run_id)
    existing = journal.pinned_version()
    if existing is None:
        if run.status != "queued" or definition.retired:
            raise StepError("definition_version_unavailable")
        journal.start(definition.version)
    elif existing[0] != definition.version:
        if run.status == "running":
            _finish(journal, "failed", None, "definition_version_unavailable")
        raise StepError("definition_version_unavailable")
    elif run.status == "completed":
        return _decode_model(definition.output_model, existing[1])

    # Validate after pinning the workflow version, but before executing any step.
    # Invalid JSON shape must become durable terminal failure, not a queued loop.
    # The submission is JSON: validate it in JSON strict mode (Entrée de workflow validée en mode Python strict : un tableau JSON est refusé pour un champ tuple), so that an
    # array fills a tuple field and an ISO string fills a date field.
    try:
        typed_input = definition.input_model.model_validate_json(
            canonical_json(snap.input)[0], strict=True, extra="forbid",
        )
    except (ValidationError, ValueError, TypeError):
        _finish(journal, "failed", None, "contract_invalid")
        raise StepError("contract_invalid") from None

    # A run journaled with a quota fallback plan (removed in v7, Supprimer le repli sur quota (fallback_models, fallbacks, AgentFallback)) is refused as
    # a whole before the handler runs, so that no parallel branch resumes (supprimer le repli sur quota).
    if journal.has_model_plan():
        _finish(journal, "failed", None, "replay_divergence")
        raise StepError("replay_divergence")

    steps = DurableSteps(store, run_id, agent_runner, capacity,
                         submission_id=run.submission_id, quota=definition.quota, event_waits=event_waits)
    context = WorkflowContext(
        input=typed_input, workflow_id=definition.id, version=definition.version,
        workflow_run_id=run_id, submission_id=run.submission_id, step=steps,
    )
    task = asyncio.current_task()
    steps._bind(task)
    try:
        try:
            result = await definition.handler(context)
        except (Exception, asyncio.CancelledError):
            if not steps.suspended:
                raise
        if steps.suspended:
            if task is not None:
                task.uncancel()
            raise StepError(RUN_WAITING)
        if not steps.consumed():
            raise StepError(steps.fatal or "replay_divergence")
        validated = _model_value(definition.output_model, result)
        _finish(journal, "completed", _encode_model(validated), None)
        return validated
    except StepError as error:
        if steps.suspended:
            raise  # Not an outcome: the run is `waiting`.
        reason = steps.fatal or error.reason
        status = "indeterminate" if reason == "step_outcome_unknown" else "failed"
        _finish(journal, status, None, reason)
        raise StepError(reason, error.step_key) from None
    except Exception:
        reason = steps.fatal or "workflow_failed"
        _finish(journal, "failed", None, reason)
        raise StepError(reason) from None
    finally:
        steps._close()
    # BaseException/actual process death intentionally leaves a running run.
