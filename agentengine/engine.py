"""Python orchestrator for durable *imperative* workflows, no triggers or DAGs.

A process owns the SQLite runner via an OS advisory lock. Workflow versions,
agents, models and execution engines are registered before start. The admission
ledger is durable; individual code/agent steps replay from their committed
journal; remote attempts are never silently restarted.
"""
from __future__ import annotations

import asyncio
import json
import fcntl
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Generic, TypeVar, cast

from pydantic import BaseModel

from .agent.application.ports import (
    EnvironmentResolver, ExecutionBackend, ExecutionEngine, McpResolver, SecretResolver, SkillResolver,
)
from .agent.domain.contracts import AgentDefinition, ModelDefinition
from .workflow.domain.contracts import WorkflowDefinition
from .agent.application.execution import IsolatedAgentRunner
from .workflow.application.runtime import StepError, execute_workflow_run
from .workflow.infrastructure.journal import abandon_local_code_attempts, close_open_steps
from .workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger, parse_identity
from .workflow.infrastructure.retention import DEFAULT_TTL_MS, WorkflowRetentionStore
from .workflow.infrastructure.timestamps import parse_timestamp, timestamp
from .agent.domain.observations import AttemptSessionSnapshot, now_iso, stored_observations
from .workflow.infrastructure.outbox import WorkflowObserver, configure_observation_outbox, deliver_observations

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)


@dataclass(frozen=True, slots=True)
class EngineRuntimeConfig:
    storage_path: Path
    max_active_attempts: int = 4
    poll_interval_s: float = 0.5
    stop_grace_s: float = 10.0
    retention_ms: int = DEFAULT_TTL_MS

    def __post_init__(self) -> None:
        if self.max_active_attempts < 1 or not 0.01 <= self.poll_interval_s <= 60:
            raise ValueError("workflow_config_invalid")
        if not 0.0 <= self.stop_grace_s <= 600 or self.retention_ms < 0:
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
        self._ledger: WorkflowLedger | None = None
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._poll_task: asyncio.Task[None] | None = None
        self._lock_fd: int | None = None
        self._stopping = False
        self._ever_started = False
        self._wake = asyncio.Event()
        self._capacity = asyncio.Semaphore(config.max_active_attempts)
        self._last_retention_sweep = 0.0
        self._runner = IsolatedAgentRunner(
            backend, self._engines, self._models, secret_resolver,
            poll_interval_s=config.poll_interval_s,
            environment_resolver=environment_resolver, skill_resolver=skill_resolver,
            mcp_resolver=mcp_resolver,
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

    def _require_ledger(self) -> WorkflowLedger:
        if self._ledger is None or self._stopping:
            raise RuntimeError("workflow_runtime_not_started")
        return self._ledger

    def _agent_runner(self) -> IsolatedAgentRunner:
        return self._runner

    def _take_lock(self) -> None:
        path = self.config.storage_path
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
            self._ledger = WorkflowLedger(self.config.storage_path)
            configure_observation_outbox(self._ledger, enabled=self.observer is not None)
            self._poll_task = asyncio.create_task(self._loop())
            await self.tick()
        except BaseException:
            if self._poll_task is not None:
                self._poll_task.cancel()
                await asyncio.gather(self._poll_task, return_exceptions=True)
                self._poll_task = None
            if self._ledger is not None:
                self._ledger.close()
                self._ledger = None
            self._release_lock()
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
                # Do not close SQLite/unlock while a task still uses the ledger.
                # A second stop() invocation may retry once the task settles.
                raise RuntimeError("workflow_shutdown_incomplete")
        if self._ledger is not None:
            self._ledger.close()
            self._ledger = None
        self._release_lock()

    async def submit_workflow(self, workflow_id: str, payload: object) -> str:
        ledger = self._require_ledger()
        if self._active(workflow_id) is None:
            raise ValueError("workflow_definition_unavailable")
        receipt = ledger.record_submission(workflow_id, payload)
        self._wake.set()
        return receipt.submission_id

    @property
    def ledger(self) -> WorkflowLedger:
        """The journal of the started engine: submissions, runs, and steps via `ledger.journal(run_id)`."""
        return self._require_ledger()

    async def get_attempt_session(
        self, workflow_run_id: str, attempt_id: str,
    ) -> AttemptSessionSnapshot | None:
        """Read only metadata. Active attempts are probed; completed are journaled."""
        ledger = self._require_ledger()
        row = ledger._db.execute(
            "SELECT a.id,a.status,a.observations_json,a.step_key "
            "FROM wf_imperative_attempts a JOIN wf_imperative_steps s "
            "ON s.run_id=a.run_id AND s.step_key=a.step_key "
            "WHERE a.run_id=? AND a.id=? AND s.kind='agent'",
            (workflow_run_id, attempt_id),
        ).fetchone()
        if row is None:
            return None
        live = row["status"] == "running"
        if live:
            observations = await self._agent_runner().observations(attempt_id)
        else:
            observations = stored_observations(cast(str | None, row["observations_json"]))
        current = next(
            (call for call in reversed(observations.tool_calls)
             if call.status == "unfinished"), None,
        ) if live else None
        return AttemptSessionSnapshot(
            workflow_run_id=workflow_run_id, step_key=cast(str, row["step_key"]),
            attempt_id=attempt_id, status=cast(str, row["status"]), live=live,
            read_at=now_iso(), observations=observations, current_tool=current,
        )

    def get_attempt_environment(self, workflow_run_id: str, attempt_id: str) -> dict[str, object] | None:
        """Environment journaled for an agent attempt before its start (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).

        `{"ref": id or None, "skills": [names], "mcp_servers": [names], "digest": sha256, "environment": AgentEnvironment as JSON}`;
        None for an unknown attempt or an agent without environment.
        """
        row = self._require_ledger()._db.execute(
            "SELECT environment_json FROM wf_imperative_attempts WHERE run_id=? AND id=?",
            (workflow_run_id, attempt_id),
        ).fetchone()
        if row is None or row["environment_json"] is None:
            return None
        return cast(dict[str, object], json.loads(row["environment_json"]))

    async def cancel_run(self, run_id: str) -> str:
        ledger = self._require_ledger()
        with ledger._transaction():
            row = ledger._db.execute("SELECT status FROM wf_runs WHERE id=?", (run_id,)).fetchone()
            if row is None:
                return "not_found"
            if row["status"] in ("completed", "failed", "cancelled", "timed_out", "indeterminate"):
                return "already_terminal"
            ledger._db.execute(
                "UPDATE wf_runs SET status='cancelled' WHERE id=?", (run_id,),
            )
            abandon_local_code_attempts(ledger._db, run_id)
            close_open_steps(ledger._db, run_id, "workflow_run_interrupted")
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
        rows = ledger._db.execute(
            "SELECT a.id FROM wf_imperative_attempts a "
            "JOIN wf_imperative_steps s ON a.run_id=s.run_id AND a.step_key=s.step_key "
            "WHERE a.run_id=? AND a.status='running' AND s.kind='agent'",
            (run_id,),
        ).fetchall()
        for row in rows:
            attempt = cast(str, row["id"])
            await self._runner.await_start_settled(attempt)
            try:
                await self.backend.stop(attempt, "force")
                await self.backend.cleanup(attempt)
            except Exception:
                # No false claim of successful remote cancellation; a later
                # sweep will retry and the run cannot commit an output.
                continue
            with ledger._transaction():
                ledger._db.execute(
                    "UPDATE wf_imperative_attempts SET status='discarded',ended_at=?,"
                    "cleaned_at=? WHERE id=? AND status='running'",
                    (timestamp(), timestamp(), attempt),
                )

    async def _reap_committed_attempts(self) -> None:
        """Finish cleanup of agent results already committed before a crash.

        SQLite can durably commit a validated result just before the process
        dies. No future handler replay is guaranteed for a terminal run; the
        reconciler must clean such instances without re-running the agent.
        """
        ledger = self._require_ledger()
        rows = ledger._db.execute(
            "SELECT a.id,a.run_id FROM wf_imperative_attempts a "
            "JOIN wf_imperative_steps s ON s.run_id=a.run_id "
            "AND s.step_key=a.step_key "
            "WHERE s.kind='agent' AND a.status='committed' "
            "AND a.cleaned_at IS NULL",
        ).fetchall()
        for row in rows:
            run_id = cast(str, row["run_id"])
            if run_id in self._tasks:
                # The live workflow owns cleanup, avoiding concurrent cleanup.
                continue
            attempt_id = cast(str, row["id"])
            try:
                await self._runner.cleanup(attempt_id)
            except Exception:
                # No false 'cleaned' marker; retry on a later tick.
                continue
            with ledger._transaction():
                ledger._db.execute(
                    "UPDATE wf_imperative_attempts SET cleaned_at=? "
                    "WHERE id=? AND status='committed' AND cleaned_at IS NULL",
                    (timestamp(), attempt_id),
                )

    async def _reap_terminal(self) -> None:
        ledger = self._require_ledger()
        rows = ledger._db.execute(
            "SELECT DISTINCT a.run_id FROM wf_imperative_attempts a "
            "JOIN wf_imperative_steps s ON s.run_id=a.run_id AND s.step_key=a.step_key "
            "JOIN wf_runs r ON r.id=a.run_id "
            "WHERE s.kind='agent' AND a.status='running' "
            "AND r.status IN ('completed','failed','cancelled','timed_out','indeterminate')",
        ).fetchall()
        for row in rows:
            await self._stop_remote_attempts(cast(str, row["run_id"]))

    async def tick(self) -> None:
        ledger = self._require_ledger()
        for candidate in ledger.due():
            active = self._active(candidate.workflow_id)
            admission_definition = AdmittableWorkflow(active.id, active.run_timeout_ms) if active else None
            ledger.resolve(candidate, admission_definition)
        # A queued run consumes its deadline even while all worker slots are
        # occupied. Expire it before capacity checks or task scheduling: no
        # attempt has started, so the terminal outcome is unambiguously timeout.
        with ledger._transaction():
            ledger._db.execute(
                "UPDATE wf_runs SET status='timed_out' "
                "WHERE status='queued' AND deadline_at<=?", (timestamp(),),
            )
        await self._reap_terminal()
        await self._reap_committed_attempts()
        if time.monotonic() - self._last_retention_sweep >= 60:
            WorkflowRetentionStore(ledger, self.config.retention_ms).sweep()
            self._last_retention_sweep = time.monotonic()
        if self.observer is not None:
            deliver_observations(ledger, self.observer)
        available = self.config.max_active_attempts - len(self._tasks)
        if available <= 0:
            return
        rows = ledger._db.execute(
            "SELECT id,workflow_key,deadline_at FROM wf_runs "
            "WHERE status IN ('queued','running') ORDER BY created_at LIMIT ?",
            (available + len(self._tasks),),
        ).fetchall()
        for row in rows:
            if len(self._tasks) >= self.config.max_active_attempts:
                break
            run_id = cast(str, row["id"])
            if run_id in self._tasks:
                continue
            workflow_id = parse_identity(cast(str, row["workflow_key"]))
            pinned = ledger._db.execute(
                "SELECT version FROM wf_imperative_runs WHERE run_id=?", (run_id,),
            ).fetchone()
            definition = (
                self._workflows.get(workflow_id, {}).get(cast(str, pinned["version"]))
                if pinned is not None else self._active(workflow_id)
            )
            if definition is None:
                with ledger._transaction():
                    ledger._db.execute(
                        "UPDATE wf_runs SET status='failed' WHERE id=?",
                        (run_id,),
                    )
                    close_open_steps(ledger._db, run_id, "definition_version_unavailable")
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
        ledger = self._require_ledger()
        with ledger._transaction():
            uncertain = ledger._db.execute(
                "SELECT 1 FROM wf_imperative_attempts a "
                "JOIN wf_imperative_steps s ON s.run_id=a.run_id "
                "AND s.step_key=a.step_key "
                "WHERE a.run_id=? AND a.status IN ('running','unknown') "
                "AND (s.kind='agent' OR s.idempotent=0) LIMIT 1",
                (run_id,),
            ).fetchone() is not None
            terminal = "indeterminate" if uncertain else "timed_out"
            changed = ledger._db.execute(
                "UPDATE wf_runs SET status=? "
                "WHERE id=? AND status IN ('queued','running')", (terminal, run_id),
            )
            if changed.rowcount != 1:
                return
            abandon_local_code_attempts(ledger._db, run_id)
            close_open_steps(ledger._db, run_id, "workflow_deadline_exceeded")
            if uncertain:
                ledger._db.execute(
                    "UPDATE wf_imperative_runs SET failure_reason='step_outcome_unknown' "
                    "WHERE run_id=?", (run_id,),
                )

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
                )
        except TimeoutError:
            self._expire_run(run_id)
            await self._stop_remote_attempts(run_id)
        except (StepError, asyncio.CancelledError):
            pass  # Journal contains terminal reason, or run stays replayable.
        except Exception:
            with ledger._transaction():
                changed = ledger._db.execute(
                    "UPDATE wf_runs SET status='failed' WHERE id=? AND status='running'",
                    (run_id,),
                )
                if changed.rowcount == 1:
                    close_open_steps(ledger._db, run_id, "workflow_failed")

    async def _loop(self) -> None:
        while not self._stopping:
            try:
                await self.tick()
            except Exception:
                # A later tick can retry SQLite transient errors; never leak
                # prompt, provider stderr or secrets to logs.
                pass
            try:
                await asyncio.wait_for(self._wake.wait(), self.config.poll_interval_s)
                self._wake.clear()
            except TimeoutError:
                pass
