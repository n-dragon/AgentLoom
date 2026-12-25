"""Python orchestrator for durable *imperative* workflows, no triggers or DAGs.

The host provides the storage (`WorkflowStore` port) or a SQLite path,
which the engine then opens and owns via an OS advisory lock. Workflow versions,
agents, models and execution engines are registered before start. The admission
ledger is durable; individual code/agent steps replay from their committed
journal; remote attempts are never silently restarted.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import fcntl
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Generic, Iterator, TypeVar, cast

from pydantic import BaseModel

from .agent.application.ports import (
    BackendError, EnvironmentResolver, ExecutionBackend, ExecutionEngine, McpResolver, SecretResolver, SkillResolver,
    SteerRefused,
)
from .agent.domain.contracts import AgentDefinition, ModelDefinition
from .workflow.domain.contracts import WorkflowDefinition
from .agent.application.execution import IsolatedAgentRunner
from .workflow.application.event_waits import EventWaits
from .workflow.application.ports import SteeringJournal, SteerRecord, WorkflowStore
from .workflow.application.runtime import StepError, execute_workflow_run, prior_attempt_outcomes
from .workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from .workflow.infrastructure.retention import DEFAULT_TTL_MS, WorkflowRetentionStore
from .workflow.infrastructure.timestamps import parse_timestamp
from .agent.domain.observations import (
    DEFAULT_PRIOR_TOOL_CALLS, MAX_PRIOR_TOOL_CALLS, AttemptSessionSnapshot, now_iso, stored_observations,
)
from .workflow.infrastructure.outbox import WorkflowObserver, configure_observation_outbox, deliver_observations

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)

MAX_STEER_MESSAGE_BYTES = 64 * 1024


def _steer_text(message: object) -> str:
    """A steering message is a non-empty text or a Pydantic model sent as JSON (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).

    Strict UTF-8: a lone surrogate, which SQLite could not store as text, is refused."""
    if isinstance(message, BaseModel):
        text = message.model_dump_json()
    elif isinstance(message, str):
        text = message
    else:
        raise TypeError("steer_message_invalid")
    try:
        size = len(text.encode("utf-8"))
    except UnicodeEncodeError:
        raise ValueError("steer_message_invalid") from None
    if not text.strip() or size > MAX_STEER_MESSAGE_BYTES:
        raise ValueError("steer_message_invalid")
    return text


@contextlib.contextmanager
def _steer_span(run_id: str, step_key: str, attempt_id: str, size: int) -> Iterator[Any]:
    """OpenTelemetry span of one steering request (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)), when `opentelemetry-api`
    is installed; the host configures the provider and exporter. Never the message text."""
    try:
        from opentelemetry import trace
    except ImportError:
        yield None
        return
    with trace.get_tracer("agentengine").start_as_current_span("agentengine.steer_agent_attempt", attributes={
        "agentengine.workflow_run_id": run_id, "agentengine.step_key": step_key,
        "agentengine.attempt_id": attempt_id, "agentengine.steer.message_bytes": size,
    }, record_exception=False, set_status_on_exception=False) as span:
        yield span


def _steer_outcome(span: Any, status: str, reason: str | None = None) -> None:
    if span is None:
        return
    span.set_attribute("agentengine.steer.status", status)
    if reason is not None:
        span.set_attribute("agentengine.steer.reason", reason)
    if status == "unknown":
        from opentelemetry.trace import Status, StatusCode
        span.set_status(Status(StatusCode.ERROR, reason))


@dataclass(frozen=True, slots=True)
class EngineRuntimeConfig:
    """`storage_path` (SQLite, opened and owned by the engine) or `store` (owned by the host)."""

    storage_path: Path | None = None
    max_active_attempts: int = 4
    poll_interval_s: float = 0.5
    stop_grace_s: float = 10.0
    retention_ms: int = DEFAULT_TTL_MS
    store: WorkflowStore | None = None
    # Tool calls a new agent attempt inherits from the previous one of its step (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise).
    max_prior_tool_calls: int = DEFAULT_PRIOR_TOOL_CALLS

    def __post_init__(self) -> None:
        if (self.storage_path is None) == (self.store is None):
            raise ValueError("workflow_config_invalid")
        if self.max_active_attempts < 1 or not 0.01 <= self.poll_interval_s <= 60:
            raise ValueError("workflow_config_invalid")
        if not 0.0 <= self.stop_grace_s <= 600 or self.retention_ms < 0:
            raise ValueError("workflow_config_invalid")
        if type(self.max_prior_tool_calls) is not int or not 0 <= self.max_prior_tool_calls <= MAX_PRIOR_TOOL_CALLS:
            raise ValueError("workflow_config_invalid")


class WorkflowAgentEngine:
    def __init__(
        self, config: EngineRuntimeConfig, backend: ExecutionBackend,
        secret_resolver: SecretResolver | None = None,
        observer: WorkflowObserver | None = None,
        environment_resolver: EnvironmentResolver | None = None,
        skill_resolver: SkillResolver | None = None,
        mcp_resolver: McpResolver | None = None,
    ):
        self.config = config
        self.backend = backend
        self.secret_resolver = secret_resolver
        self.observer = observer
        self._agents: dict[str, AgentDefinition[BaseModel, BaseModel]] = {}
        self._engines: dict[str, ExecutionEngine] = {}
        self._models: dict[str, ModelDefinition] = {}
        self._workflows: dict[str, dict[str, WorkflowDefinition[BaseModel, BaseModel]]] = {}
        self._ledger: WorkflowStore | None = None
        self._event_waits: EventWaits | None = None
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._poll_task: asyncio.Task[None] | None = None
        self._lock_fd: int | None = None
        self._stopping = False
        self._ever_started = False
        self._wake = asyncio.Event()
        self._capacity = asyncio.Semaphore(config.max_active_attempts)
        self._last_retention_sweep = 0.0
        self._steering = asyncio.Lock()
        self._runner = IsolatedAgentRunner(
            backend, self._engines, self._models, secret_resolver,
            poll_interval_s=config.poll_interval_s,
            environment_resolver=environment_resolver, skill_resolver=skill_resolver,
            mcp_resolver=mcp_resolver, max_prior_tool_calls=config.max_prior_tool_calls,
        )

    def _mutable(self) -> None:
        if self._ever_started:
            raise RuntimeError("workflow_registration_frozen")

    def register_model(self, model: ModelDefinition) -> WorkflowAgentEngine:
        self._mutable()
        if model.id in self._models:
            raise ValueError("model_duplicate")
        self._models[model.id] = model
        return self

    def register_engine(self, engine: ExecutionEngine) -> WorkflowAgentEngine:
        self._mutable()
        if engine.id in self._engines:
            raise ValueError("engine_duplicate")
        self._engines[engine.id] = engine
        return self

    def register_agent(
        self, agent: AgentDefinition[InputT, OutputT],
    ) -> WorkflowAgentEngine:
        self._mutable()
        if agent.id in self._agents:
            raise ValueError("agent_duplicate")
        self._agents[agent.id] = cast(AgentDefinition[BaseModel, BaseModel], agent)
        return self

    def register_workflow(
        self, workflow: WorkflowDefinition[InputT, OutputT],
    ) -> WorkflowAgentEngine:
        self._mutable()
        versions = self._workflows.setdefault(workflow.id, {})
        if workflow.version in versions:
            raise ValueError("workflow_version_duplicate")
        versions[workflow.version] = cast(WorkflowDefinition[BaseModel, BaseModel], workflow)
        return self

    def _active(self, workflow_id: str) -> WorkflowDefinition[BaseModel, BaseModel] | None:
        options = [
            version for version in self._workflows.get(workflow_id, {}).values()
            if not version.retired
        ]
        if len(options) > 1:
            raise ValueError("workflow_active_version_ambiguous")
        return options[0] if options else None

    def _require_ledger(self) -> WorkflowStore:
        if self._ledger is None or self._stopping:
            raise RuntimeError("workflow_runtime_not_started")
        return self._ledger

    def _agent_runner(self) -> IsolatedAgentRunner:
        return self._runner

    def _take_lock(self) -> None:
        """Own the SQLite file of `storage_path`; a host store has no engine lock."""
        path = self.config.storage_path
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(path) + ".owner.lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise RuntimeError("workflow_database_already_owned") from None
        self._lock_fd = fd

    def _release_lock(self) -> None:
        if self._lock_fd is not None:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            os.close(self._lock_fd)
            self._lock_fd = None

    async def start(self) -> None:
        if self._ever_started:
            raise RuntimeError("workflow_runtime_cannot_restart")
        self._ever_started = True
        for workflow_id in self._workflows:
            self._active(workflow_id)  # check ambiguous active versions
        for agent in self._agents.values():
            if agent.engine not in self._engines or (
                agent.model is not None and agent.model not in self._models
            ) or (agent.skills and self._runner.skills_dir(agent.engine) is None) or (
                agent.mcp_servers and not self._runner.accepts_mcp_servers(agent.engine)
            ):
                raise ValueError("workflow_definition_unavailable")
        self._take_lock()
        try:
            self._ledger = (
                self.config.store if self.config.store is not None
                else WorkflowLedger(cast(Path, self.config.storage_path))
            )
            self._event_waits = EventWaits(self._ledger, notify=self._wake.set)
            configure_observation_outbox(self._ledger, enabled=self.observer is not None)
            # Only a replayed handler knows the model of its events: replay every suspended
            # run once, then it is suspended again.
            self._ledger.wake_waiting(every=True)
            self._poll_task = asyncio.create_task(self._loop())
            await self.tick()
        except BaseException:
            if self._poll_task is not None:
                self._poll_task.cancel()
                await asyncio.gather(self._poll_task, return_exceptions=True)
                self._poll_task = None
            self._close_owned_store()
            raise

    async def stop(self) -> None:
        if self._stopping and self._ledger is None:
            return
        self._stopping = True  # Reject new submissions before the grace period.
        if self._poll_task is not None:
            self._poll_task.cancel()
            await asyncio.gather(self._poll_task, return_exceptions=True)
            self._poll_task = None
        # Let active workflows commit normally before requesting cancellation.
        # Cancelling eagerly violated stop_grace_s and could discard safe work.
        pending = set(self._tasks.values())
        if pending:
            _done, pending = await asyncio.wait(
                pending, timeout=self.config.stop_grace_s,
            )
        for task in pending:
            task.cancel()  # Leave any uncommitted attempt replayable.
        if pending:
            _done, pending = await asyncio.wait(pending, timeout=5.0)
            if pending:
                # Do not close the store/unlock while a task still uses it.
                # A second stop() invocation may retry once the task settles.
                raise RuntimeError("workflow_shutdown_incomplete")
        self._close_owned_store()

    def _close_owned_store(self) -> None:
        """Close and unlock the SQLite store opened from `storage_path`; a host store stays open."""
        if isinstance(self._ledger, WorkflowLedger) and self.config.store is None:
            self._ledger.close()
        self._ledger = None
        self._event_waits = None
        self._release_lock()

    async def submit_workflow(self, workflow_id: str, payload: object) -> str:
        ledger = self._require_ledger()
        if self._active(workflow_id) is None:
            raise ValueError("workflow_definition_unavailable")
        receipt = ledger.record_submission(workflow_id, payload)
        self._wake.set()
        return receipt.submission_id

    @property
    def ledger(self) -> WorkflowStore:
        """The store of the started engine: submissions, runs, and steps via `ledger.journal(run_id)`."""
        return self._require_ledger()

    @property
    def event_waits(self) -> EventWaits:
        """Where the host lists the pending waits and delivers events it has authorized (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable)."""
        self._require_ledger()
        assert self._event_waits is not None
        return self._event_waits

    async def get_attempt_session(
        self, workflow_run_id: str, attempt_id: str,
    ) -> AttemptSessionSnapshot | None:
        """Read only metadata. Active attempts are probed; completed are journaled.

        `observations` holds the attempt's own tool calls; `prior_attempt_outcomes` those it
        inherited from the previous attempt of its step (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise), kept apart."""
        journal = self._require_ledger().journal(workflow_run_id)
        attempt = journal.attempt(attempt_id)
        step = journal.step(attempt.step_key) if attempt is not None else None
        if attempt is None or step is None or step.kind != "agent":
            return None
        live = attempt.status == "running"
        if live:
            observations = await self._agent_runner().observations(attempt_id)
        else:
            observations = stored_observations(attempt.observations_json)
        current = next(
            (call for call in reversed(observations.tool_calls)
             if call.status == "unfinished"), None,
        ) if live else None
        return AttemptSessionSnapshot(
            workflow_run_id=workflow_run_id, step_key=attempt.step_key,
            attempt_id=attempt_id, status=attempt.status, live=live,
            read_at=now_iso(), observations=observations, current_tool=current,
            prior_attempt_outcomes=prior_attempt_outcomes(
                journal.attempts(attempt.step_key), attempt_id, max_calls=self.config.max_prior_tool_calls,
            ),
        )

    def get_attempt_environment(self, workflow_run_id: str, attempt_id: str) -> dict[str, object] | None:
        """Environment journaled for an agent attempt before its start (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).

        `{"ref": id or None, "skills": [names], "mcp_servers": [names], "digest": sha256, "environment": AgentEnvironment as JSON}`;
        None for an unknown attempt or an agent without environment.
        """
        attempt = self._require_ledger().journal(workflow_run_id).attempt(attempt_id)
        if attempt is None or attempt.environment_json is None:
            return None
        return cast(dict[str, object], json.loads(attempt.environment_json))

    async def steer_agent_attempt(
        self, run_id: str, step_id: str, expected_attempt: str, message: str | BaseModel, /,
    ) -> SteerRecord:
        """Send a message to the running agent attempt `expected_attempt` of step `step_id` (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).

        The message is journaled (`requested`) before its delivery, then settled
        `delivered`, `refused` or `unknown` (also when the call is cancelled during the
        delivery); `confirmed` once the worker reported it handed to the engine. It is
        never delivered twice, even after a crash, and never on replay. It carries text only: no model, rights,
        environment or output schema. Raises `SteerRefused` (no effect) when the
        step has no running attempt (`not_active`), when `expected_attempt` is not
        the running one (`stale_attempt`), or when the engine, backend or store
        cannot steer (`unsupported`); `BackendError("steer_delivery_unknown")` when
        the backend failed without certainty. The caller is authorized by the host.
        With `opentelemetry-api` installed, one span per call records the outcome.
        """
        text = _steer_text(message)
        with _steer_span(run_id, step_id, expected_attempt, len(text.encode("utf-8"))) as span:
            try:
                record = await self._steer(run_id, step_id, expected_attempt, text)
            except SteerRefused as refusal:
                _steer_outcome(span, "refused", refusal.reason)
                raise
            except BaseException:
                _steer_outcome(span, "unknown", "steer_delivery_unknown")
                raise
            _steer_outcome(span, record.status)
            return record

    async def _steer(self, run_id: str, step_id: str, expected_attempt: str, text: str) -> SteerRecord:
        ledger = self._require_ledger()
        journal = ledger.journal(run_id)
        step = journal.step(step_id)
        if step is None or step.kind != "agent":
            raise SteerRefused("not_active")
        attempts = journal.attempts(step_id)
        target = next((attempt for attempt in attempts if attempt.id == expected_attempt), None)
        if target is None or target.status != "running":
            running = any(attempt.status == "running" for attempt in attempts)
            raise SteerRefused("stale_attempt" if target is not None or running else "not_active")
        run = ledger.get_run(run_id)
        if run is None or run.status != "running":
            raise SteerRefused("not_active")
        agent = self._agents.get(step.agent_id or "")
        if agent is None or not self._runner.accepts_steer(agent.engine) or not isinstance(journal, SteeringJournal):
            raise SteerRefused("unsupported")
        async with self._steering:  # one delivery at a time keeps the journal order
            seq = journal.request_steer(step_id, expected_attempt, text)
            if seq is None:  # the attempt ended meanwhile
                raise SteerRefused("stale_attempt")
            try:
                await self._runner.steer(expected_attempt, text)
            except SteerRefused as refusal:
                journal.settle_steer(seq, "refused", refusal.reason)
                raise
            except asyncio.CancelledError:
                # The caller gave up while the backend was delivering: maybe delivered.
                journal.settle_steer(seq, "unknown", "steer_delivery_unknown")
                raise
            except Exception:
                journal.settle_steer(seq, "unknown", "steer_delivery_unknown")
                raise BackendError("steer_delivery_unknown") from None
            journal.settle_steer(seq, "delivered")
        return next(record for record in journal.steers(expected_attempt) if record.seq == seq)

    async def cancel_run(self, run_id: str) -> str:
        outcome = self._require_ledger().journal(run_id).cancel()
        if outcome != "cancelled":
            return outcome
        task = self._tasks.get(run_id)
        if task:
            task.cancel()
        await self._stop_remote_attempts(run_id)
        self._wake.set()
        return "cancelled"

    async def _stop_remote_attempts(self, run_id: str) -> None:
        ledger = self._require_ledger() if not self._stopping else self._ledger
        if ledger is None:
            return
        journal = ledger.journal(run_id)
        running = [
            attempt.id for step in journal.steps() if step.kind == "agent"
            for attempt in journal.attempts(step.key) if attempt.status == "running"
        ]
        for attempt in running:
            await self._runner.await_start_settled(attempt)
            try:
                await self.backend.stop(attempt, "force")
                await self.backend.cleanup(attempt)
                self._runner.forget(attempt)
            except Exception:
                # No false claim of successful remote cancellation; a later
                # sweep will retry and the run cannot commit an output.
                continue
            journal.discard_attempt(attempt)

    async def _reap_committed_attempts(self) -> None:
        """Finish cleanup of agent results already committed before a crash.

        SQLite can durably commit a validated result just before the process
        dies. No future handler replay is guaranteed for a terminal run; the
        reconciler must clean such instances without re-running the agent.
        """
        ledger = self._require_ledger()
        for run_id, attempt in ledger.open_agent_attempts():
            if attempt.status != "committed" or run_id in self._tasks:
                # The live workflow owns cleanup, avoiding concurrent cleanup.
                continue
            try:
                await self._runner.cleanup(attempt.id)
            except Exception:
                # No false 'cleaned' marker; retry on a later tick.
                continue
            ledger.journal(run_id).mark_cleaned(attempt.id, outcome="committed")

    async def _reap_terminal(self) -> None:
        ledger = self._require_ledger()
        runs = dict.fromkeys(run_id for run_id, attempt in ledger.open_agent_attempts() if attempt.status == "running")
        for run_id in runs:
            run = ledger.get_run(run_id)
            if run is not None and run.status not in ("queued", "running", "waiting"):
                await self._stop_remote_attempts(run_id)

    async def tick(self) -> None:
        ledger = self._require_ledger()
        for candidate in ledger.due():
            active = self._active(candidate.workflow_id)
            admission_definition = AdmittableWorkflow(active.id, active.quota.timeout_ms) if active else None
            ledger.resolve(candidate, admission_definition)
        # Expire queued and suspended runs before capacity checks or task scheduling:
        # no attempt is running, so the terminal outcome is unambiguously timeout.
        ledger.expire_queued()
        ledger.wake_waiting()
        await self._reap_terminal()
        await self._reap_committed_attempts()
        if time.monotonic() - self._last_retention_sweep >= 60:
            WorkflowRetentionStore(ledger, self.config.retention_ms).sweep()
            self.event_waits.prune()
            self._last_retention_sweep = time.monotonic()
        if self.observer is not None:
            deliver_observations(ledger, self.observer)
        available = self.config.max_active_attempts - len(self._tasks)
        if available <= 0:
            return
        for run in ledger.active_runs(available + len(self._tasks)):
            if len(self._tasks) >= self.config.max_active_attempts:
                break
            run_id = run.id
            if run_id in self._tasks:
                continue
            pinned = ledger.journal(run_id).pinned_version()
            definition = (
                self._workflows.get(run.workflow_id, {}).get(pinned[0])
                if pinned is not None else self._active(run.workflow_id)
            )
            if definition is None:
                ledger.journal(run_id).fail("definition_version_unavailable")
                continue
            task = asyncio.create_task(self._execute(run_id, definition))
            self._tasks[run_id] = task
            def on_done(done_task: asyncio.Task[None], key: str = run_id) -> None:
                self._finished(key)
            task.add_done_callback(on_done)

    def _finished(self, run_id: str) -> None:
        self._tasks.pop(run_id, None)
        self._wake.set()

    def _expire_run(self, run_id: str) -> None:
        """Deadline is terminal, but an unknown non-idempotent outcome is not a timeout.

        Run and local code-attempt transitions share one transaction. Remote
        attempts stay running until stop/cleanup is confirmed by the backend.
        """
        self._require_ledger().journal(run_id).expire()

    async def _execute(
        self, run_id: str, definition: WorkflowDefinition[BaseModel, BaseModel],
    ) -> None:
        ledger = self._require_ledger()
        row = ledger.get_run(run_id)
        if row is None:
            return
        from datetime import datetime, timezone
        remaining = (parse_timestamp(row.deadline_at) - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            self._expire_run(run_id)
            await self._stop_remote_attempts(run_id)
            return
        try:
            async with asyncio.timeout(remaining):
                await execute_workflow_run(
                    ledger, run_id, definition, self._agent_runner(), self._capacity,
                    event_waits=self._event_waits,
                )
        except TimeoutError:
            self._expire_run(run_id)
            await self._stop_remote_attempts(run_id)
        except (StepError, asyncio.CancelledError):
            pass  # Journal contains terminal reason, or run stays replayable.
        except Exception:
            # Only a running run fails: a queued one stays queued and is retried next tick.
            current = ledger.get_run(run_id)
            if current is not None and current.status == "running":
                ledger.journal(run_id).fail("workflow_failed")

    async def _loop(self) -> None:
        while not self._stopping:
            try:
                await self.tick()
            except Exception:
                # A later tick can retry transient storage errors; never leak
                # prompt, provider stderr or secrets to logs.
                pass
            try:
                await asyncio.wait_for(self._wake.wait(), self.config.poll_interval_s)
                self._wake.clear()
            except TimeoutError:
                pass
