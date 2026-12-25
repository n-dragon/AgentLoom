"""Durable workflow submission/admission ledger; Python port of Retirer les triggers du cœur infraAgent and Workflows V1 — contrat complet, orchestrateur DAG agent/code et critères de livraison.

This is *not* an orchestrator: it never launches code or agents.  Its database
is deliberately Python-specific and rejects pre-existing TS/Bun databases until
the data migration is designed.  A submission always creates a fresh identity.
"""

from __future__ import annotations

import json
import re
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Literal, cast
from uuid import uuid4

from ..application.ports import AttemptRecord, RunJournal
from ..domain.canonical import canonical_json as _canonical
from ..domain.records import PurgeCounts, WorkflowObservation
from ..domain.records import AdmissionCandidate as AdmissionCandidate
from ..domain.records import AdmissionSnapshot as AdmissionSnapshot
from ..domain.records import AdmissionStatus as AdmissionStatus
from ..domain.records import AdmittableWorkflow as AdmittableWorkflow
from ..domain.records import RunStatus as RunStatus
from ..domain.records import SubmissionReceipt as SubmissionReceipt
from ..domain.records import SubmissionSnapshot as SubmissionSnapshot
from ..domain.records import WorkflowRunRecord as WorkflowRunRecord
from .journal import SqliteRunJournal, attempt_record, close_open_steps
from .timestamps import parse_timestamp as _parse_timestamp
from .timestamps import timestamp as _timestamp


PYTHON_DATABASE_ID = 0x41475059  # "AGPY"; reject TS and unrelated SQLite files.
SCHEMA_VERSION = 11
_TERMINAL_ADMISSION = frozenset(("admitted", "failed", "skipped"))
_FAILURE_REASON = re.compile(r"^[a-z][a-z0-9_:-]{0,63}$", re.ASCII)


class LedgerError(RuntimeError):
    """Machine-readable error code; no workflow payload or secret in messages."""


def _identity(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("workflow_identity_invalid")
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def submission_scope(workflow_id: str) -> str:
    _identity(workflow_id)
    return json.dumps(["workflow-submission-v2", workflow_id], ensure_ascii=False, separators=(",", ":"))


def parse_identity(value: str) -> str:
    try:
        decoded: object = json.loads(value)
        if not isinstance(decoded, str) or _identity(decoded) != value:
            raise LedgerError("workflow_admission_corrupt")
        return decoded
    except (ValueError, TypeError, json.JSONDecodeError):
        raise LedgerError("workflow_admission_corrupt") from None


def _reason(value: str) -> str:
    if not isinstance(value, str) or not _FAILURE_REASON.fullmatch(value):
        raise ValueError("workflow_failure_reason_invalid")
    return value


def _decoded_payload(raw: str) -> object:
    try:
        def bad_constant(_: str) -> None:
            raise ValueError("non-finite number")
        value: object = json.loads(raw, parse_constant=bad_constant)
        return value
    except (TypeError, ValueError, RecursionError):
        raise LedgerError("workflow_submission_store_corrupt") from None


def check_workflow_schema(db: sqlite3.Connection, version: int) -> None:
    """Check the same required tables when opening or inspecting a Python ledger."""
    names = ["wf_submissions", "wf_submission_admissions", "wf_admission_progress", "wf_runs"]
    if version >= 2:
        names.extend(("wf_imperative_runs", "wf_imperative_steps", "wf_imperative_attempts"))
    if version >= 4:
        names.append("wf_payload_retention")
    if version >= 11:
        names.append("wf_event_waits")
    for name in names:
        exists = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,),
        ).fetchone()
        if exists is None:
            raise LedgerError("workflow_python_schema_invalid")
    if version >= 6:
        attempt_columns = {row[1] for row in db.execute("PRAGMA table_info(wf_imperative_attempts)")}
        if "technical_exit_code" not in attempt_columns:
            raise LedgerError("workflow_python_schema_invalid")
    if version >= 7:
        step_columns = {row[1] for row in db.execute("PRAGMA table_info(wf_imperative_steps)")}
        if not {"model_id", "model_fallback"} <= attempt_columns or "model_plan" not in step_columns:
            raise LedgerError("workflow_python_schema_invalid")
    if version >= 9 and "environment_json" not in attempt_columns:
        raise LedgerError("workflow_python_schema_invalid")
    if version >= 10 and db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wf_attempt_steers'"
    ).fetchone() is None:
        raise LedgerError("workflow_python_schema_invalid")
    if version >= 8:
        # Fresh and migrated v8 files share one step table: 'workflow' kind allowed.
        sql = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='wf_imperative_steps'"
        ).fetchone()
        if sql is None or "'workflow'" not in str(sql[0]):
            raise LedgerError("workflow_python_schema_invalid")
        if version >= 11 and "'wait_for_event'" not in str(sql[0]):
            raise LedgerError("workflow_python_schema_invalid")


class WorkflowLedger:
    """Single-process SQLite submission/admission port, with atomic transitions.

    Accept a new SQLite path or an existing file carrying the Python marker;
    never reuse a TS runtime database.  The scheduler/replay runtime is separate.
    """

    def __init__(self, path: str | Path):
        filename = str(path)
        if not filename or filename == ":memory:" or filename.startswith("file:"):
            raise ValueError("workflow_storage_path_invalid")
        self._path = Path(filename).resolve()  # read_snapshot reopens it, whatever the cwd becomes
        self._db = sqlite3.connect(filename, isolation_level=None, timeout=5)
        self._db.row_factory = sqlite3.Row
        try:
            self._initialize()
        except BaseException:
            self._db.close()
            raise

    @classmethod
    def read_only(cls, path: str | Path) -> WorkflowLedger:
        """Open an existing ledger for reads only: no creation, no migration, no write (UI opérateur — liste des derniers workflows exécutés (runs / étapes / échecs))."""
        file = Path(path)
        if not file.is_file():
            raise ValueError("workflow_database_missing")
        ledger = cls.__new__(cls)
        ledger._path = file.resolve()
        # Read-only URI: never open a TS/Bun database for writes.
        ledger._db = sqlite3.connect(file.resolve().as_uri() + "?mode=ro", uri=True)
        ledger._db.isolation_level = None  # explicit transactions, as in __init__
        ledger._db.row_factory = sqlite3.Row
        try:
            ledger._db.execute("PRAGMA query_only=ON")
            if ledger._db.execute("PRAGMA application_id").fetchone()[0] != PYTHON_DATABASE_ID:
                raise ValueError("workflow_python_database_required")
            if ledger._db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
                raise LedgerError("workflow_python_schema_version")  # the engine migrates it on start
        except BaseException:
            ledger._db.close()
            raise
        return ledger

    @contextmanager
    def read_snapshot(self) -> Iterator[WorkflowLedger]:
        if self._db.in_transaction and self._db.execute("PRAGMA query_only").fetchone()[0]:
            yield self  # already a snapshot view: keep its snapshot, its owner closes it
            return
        view = WorkflowLedger.read_only(self._path)
        try:
            # SQLite pins a read transaction's snapshot at its first read, so read now.
            view._db.execute("BEGIN")
            view._db.execute("SELECT 1 FROM wf_runs LIMIT 1").fetchone()
            yield view
        finally:
            view._db.close()

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> WorkflowLedger:
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()

    def _initialize(self) -> None:
        marker = int(self._db.execute("PRAGMA application_id").fetchone()[0])
        current = self._db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchone()
        if (marker not in (0, PYTHON_DATABASE_ID) or
                (marker != PYTHON_DATABASE_ID and current is not None)):
            raise LedgerError("workflow_python_database_required")
        version = 0
        if marker == PYTHON_DATABASE_ID:
            version = int(self._db.execute("PRAGMA user_version").fetchone()[0])
            if version not in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, SCHEMA_VERSION):
                raise LedgerError("workflow_python_schema_version")
            check_workflow_schema(self._db, version)

        self._db.execute("PRAGMA foreign_keys=ON")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=5000")
        migrating = version < SCHEMA_VERSION
        if migrating:
            # Table rebuilds (v3, v8, v11) drop a referenced table. The pragma is a
            # no-op inside a transaction, so it is set before BEGIN; integrity
            # is checked inside the migration transaction (see below).
            self._db.execute("PRAGMA foreign_keys=OFF")
        with self._transaction():
            if marker == 0:
                schema_sql = """
                    CREATE TABLE wf_submissions(
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        canonical_version INTEGER NOT NULL,
                        digest TEXT NOT NULL,
                        payload_json TEXT,
                        eligible_json TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        PRIMARY KEY(submission_scope,submission_key)
                    );
                    CREATE TABLE wf_submission_admissions(
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        workflow_key TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status='pending'),
                        attempts INTEGER NOT NULL CHECK(attempts=0),
                        PRIMARY KEY(submission_scope,submission_key,workflow_key),
                        FOREIGN KEY(submission_scope,submission_key)
                          REFERENCES wf_submissions(submission_scope,submission_key)
                    );
                    CREATE TABLE wf_admission_progress(
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        workflow_key TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status IN ('retrying','admitted','failed','skipped')),
                        attempts INTEGER NOT NULL CHECK(attempts>=0),
                        workflow_run_id TEXT,
                        next_retry_at TEXT,
                        failure_reason TEXT,
                        PRIMARY KEY(submission_scope,submission_key,workflow_key),
                        FOREIGN KEY(submission_scope,submission_key,workflow_key)
                          REFERENCES wf_submission_admissions(submission_scope,submission_key,workflow_key)
                    );
                    CREATE TABLE wf_runs(
                        id TEXT PRIMARY KEY,
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        workflow_key TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status IN (
                           'queued','running','completed','failed','cancelled','timed_out','indeterminate'
                        )),
                        created_at TEXT NOT NULL,
                        deadline_at TEXT NOT NULL,
                        UNIQUE(submission_scope,submission_key,workflow_key),
                        FOREIGN KEY(submission_scope,submission_key,workflow_key)
                          REFERENCES wf_submission_admissions(submission_scope,submission_key,workflow_key)
                    );
                    CREATE INDEX wf_runs_queue ON wf_runs(status,created_at);
                """
                for statement in schema_sql.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
                self._db.execute(f"PRAGMA application_id={PYTHON_DATABASE_ID}")
            if marker == 0 or version == 1:
                # Migration only touches AGPY files. A transaction makes crashes
                # during schema upgrade leave the prior schema version intact.
                journal_schema = """
                    CREATE TABLE wf_imperative_runs(
                        run_id TEXT PRIMARY KEY REFERENCES wf_runs(id),
                        version TEXT NOT NULL,
                        result_json TEXT,
                        failure_reason TEXT
                    );
                    CREATE TABLE wf_imperative_steps(
                        run_id TEXT NOT NULL REFERENCES wf_runs(id),
                        step_key TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        kind TEXT NOT NULL CHECK(kind IN ('code','now','sleep')),
                        input_digest TEXT NOT NULL,
                        idempotent INTEGER NOT NULL CHECK(idempotent IN (0,1)),
                        max_attempts INTEGER NOT NULL CHECK(max_attempts>=1),
                        status TEXT NOT NULL CHECK(status IN (
                            'running','waiting','completed','failed','indeterminate'
                        )),
                        output_json TEXT,
                        failure_reason TEXT,
                        wake_at_ms INTEGER,
                        PRIMARY KEY(run_id,step_key),
                        UNIQUE(run_id,seq)
                    );
                    CREATE TABLE wf_imperative_attempts(
                        id TEXT PRIMARY KEY,
                        run_id TEXT NOT NULL,
                        step_key TEXT NOT NULL,
                        n INTEGER NOT NULL,
                        status TEXT NOT NULL CHECK(status IN (
                            'running','committed','failed','unknown'
                        )),
                        started_at TEXT NOT NULL,
                        ended_at TEXT,
                        failure_reason TEXT,
                        UNIQUE(run_id,step_key,n),
                        FOREIGN KEY(run_id,step_key)
                          REFERENCES wf_imperative_steps(run_id,step_key)
                    );
                """
                for statement in journal_schema.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
                self._db.execute("PRAGMA user_version=2")
            if marker == 0 or version in (1, 2):
                # Atomic AGPY-only migration to remote-aware journal v3; preserve
                # every committed step and attempt, including crash-unknown ones.
                schema_v3 = """
                    CREATE TABLE wf_imperative_steps_v3(
                        run_id TEXT NOT NULL REFERENCES wf_runs(id),
                        step_key TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        kind TEXT NOT NULL CHECK(kind IN ('code','agent','now','sleep')),
                        agent_id TEXT,
                        input_digest TEXT NOT NULL,
                        idempotent INTEGER NOT NULL CHECK(idempotent IN (0,1)),
                        max_attempts INTEGER NOT NULL CHECK(max_attempts>=1),
                        status TEXT NOT NULL CHECK(status IN (
                            'running','waiting','completed','failed','indeterminate'
                        )),
                        output_json TEXT,
                        failure_reason TEXT,
                        wake_at_ms INTEGER,
                        PRIMARY KEY(run_id,step_key), UNIQUE(run_id,seq)
                    );
                    INSERT INTO wf_imperative_steps_v3
                        (run_id,step_key,seq,kind,agent_id,input_digest,idempotent,
                         max_attempts,status,output_json,failure_reason,wake_at_ms)
                    SELECT run_id,step_key,seq,kind,NULL,input_digest,idempotent,
                           max_attempts,status,output_json,failure_reason,wake_at_ms
                    FROM wf_imperative_steps;
                    CREATE TABLE wf_imperative_attempts_v3(
                        id TEXT PRIMARY KEY,
                        run_id TEXT NOT NULL,
                        step_key TEXT NOT NULL,
                        n INTEGER NOT NULL,
                        status TEXT NOT NULL CHECK(status IN (
                            'running','committed','failed','unknown','discarded'
                        )),
                        started_at TEXT NOT NULL,
                        ended_at TEXT,
                        failure_reason TEXT,
                        cleaned_at TEXT,
                        UNIQUE(run_id,step_key,n),
                        FOREIGN KEY(run_id,step_key)
                          REFERENCES wf_imperative_steps_v3(run_id,step_key)
                    );
                    INSERT INTO wf_imperative_attempts_v3
                        (id,run_id,step_key,n,status,started_at,ended_at,failure_reason,cleaned_at)
                    SELECT id,run_id,step_key,n,status,started_at,ended_at,failure_reason,NULL
                    FROM wf_imperative_attempts;
                    DROP TABLE wf_imperative_attempts;
                    DROP TABLE wf_imperative_steps;
                    ALTER TABLE wf_imperative_steps_v3 RENAME TO wf_imperative_steps;
                    ALTER TABLE wf_imperative_attempts_v3 RENAME TO wf_imperative_attempts;
                """
                for statement in schema_v3.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
                self._db.execute("PRAGMA user_version=3")
            if marker == 0 or version in (1, 2, 3):
                self._db.execute("""
                    CREATE TABLE wf_payload_retention(
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        terminal_at TEXT NOT NULL,
                        PRIMARY KEY(submission_scope,submission_key),
                        FOREIGN KEY(submission_scope,submission_key)
                          REFERENCES wf_submissions(submission_scope,submission_key)
                    )
                """)
                self._db.execute("PRAGMA user_version=4")
            if marker == 0 or version in (1, 2, 3, 4):
                self._db.execute(
                    "ALTER TABLE wf_imperative_attempts ADD COLUMN observations_json TEXT"
                )
                self._db.execute(
                    "ALTER TABLE wf_imperative_attempts ADD COLUMN backend_started_at TEXT"
                )
            if version < 6:
                self._db.execute("ALTER TABLE wf_imperative_attempts ADD COLUMN technical_exit_code INTEGER")
            if version < 7:
                self._db.execute("ALTER TABLE wf_imperative_steps ADD COLUMN model_plan TEXT")
                self._db.execute("ALTER TABLE wf_imperative_attempts ADD COLUMN model_id TEXT")
                self._db.execute("ALTER TABLE wf_imperative_attempts ADD COLUMN model_fallback INTEGER")
            if version < 8:
                # v8: durable awaited sub-workflow steps (kind 'workflow', Composition de workflows — contrats input/output et sous-workflows durables).
                # SQLite cannot alter a CHECK: rebuild the step table, rows intact.
                schema_v8 = """
                    CREATE TABLE wf_imperative_steps_v8(
                        run_id TEXT NOT NULL REFERENCES wf_runs(id),
                        step_key TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        kind TEXT NOT NULL CHECK(kind IN ('code','agent','now','sleep','workflow')),
                        agent_id TEXT,
                        input_digest TEXT NOT NULL,
                        idempotent INTEGER NOT NULL CHECK(idempotent IN (0,1)),
                        max_attempts INTEGER NOT NULL CHECK(max_attempts>=1),
                        status TEXT NOT NULL CHECK(status IN (
                            'running','waiting','completed','failed','indeterminate'
                        )),
                        output_json TEXT,
                        failure_reason TEXT,
                        wake_at_ms INTEGER,
                        model_plan TEXT,
                        PRIMARY KEY(run_id,step_key), UNIQUE(run_id,seq)
                    );
                    INSERT INTO wf_imperative_steps_v8
                        (run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,
                         status,output_json,failure_reason,wake_at_ms,model_plan)
                    SELECT run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,
                           status,output_json,failure_reason,wake_at_ms,model_plan
                    FROM wf_imperative_steps;
                    DROP TABLE wf_imperative_steps;
                    ALTER TABLE wf_imperative_steps_v8 RENAME TO wf_imperative_steps;
                """
                for statement in schema_v8.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
            if version < 9:
                # v9: environment of each agent attempt, as resolved before its start (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).
                if "environment_json" not in {
                    row[1] for row in self._db.execute("PRAGMA table_info(wf_imperative_attempts)")
                }:
                    self._db.execute("ALTER TABLE wf_imperative_attempts ADD COLUMN environment_json TEXT")
            if version < 10:
                # v10: steering messages sent to a running agent attempt (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS wf_attempt_steers(
                        seq INTEGER PRIMARY KEY AUTOINCREMENT,
                        run_id TEXT NOT NULL,
                        step_key TEXT NOT NULL,
                        attempt_id TEXT NOT NULL REFERENCES wf_imperative_attempts(id),
                        status TEXT NOT NULL CHECK(status IN ('requested','delivered','confirmed','refused','unknown')),
                        message_text TEXT,
                        requested_at TEXT NOT NULL,
                        settled_at TEXT,
                        reason TEXT
                    )
                """)
                self._db.execute(
                    "CREATE INDEX IF NOT EXISTS wf_attempt_steers_attempt ON wf_attempt_steers(attempt_id,seq)"
                )
            if version < 11:
                # v11: event waits (Demande d'action humaine à l'initiative du workflow OU de l'agent, puis reprise durable) and runs suspended on them (`waiting`).
                # SQLite cannot alter a CHECK: rebuild both tables, rows intact.
                schema_v11 = """
                    CREATE TABLE wf_runs_v11(
                        id TEXT PRIMARY KEY,
                        submission_scope TEXT NOT NULL,
                        submission_key TEXT NOT NULL,
                        workflow_key TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status IN (
                           'queued','running','waiting','completed','failed','cancelled','timed_out','indeterminate'
                        )),
                        created_at TEXT NOT NULL,
                        deadline_at TEXT NOT NULL,
                        UNIQUE(submission_scope,submission_key,workflow_key),
                        FOREIGN KEY(submission_scope,submission_key,workflow_key)
                          REFERENCES wf_submission_admissions(submission_scope,submission_key,workflow_key)
                    );
                    INSERT INTO wf_runs_v11
                        (id,submission_scope,submission_key,workflow_key,status,created_at,deadline_at)
                    SELECT id,submission_scope,submission_key,workflow_key,status,created_at,deadline_at
                    FROM wf_runs;
                    DROP TABLE wf_runs;
                    ALTER TABLE wf_runs_v11 RENAME TO wf_runs;
                    CREATE INDEX wf_runs_queue ON wf_runs(status,created_at);
                    CREATE TABLE wf_imperative_steps_v11(
                        run_id TEXT NOT NULL REFERENCES wf_runs(id),
                        step_key TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        kind TEXT NOT NULL CHECK(kind IN ('code','agent','now','sleep','workflow','wait_for_event')),
                        agent_id TEXT,
                        input_digest TEXT NOT NULL,
                        idempotent INTEGER NOT NULL CHECK(idempotent IN (0,1)),
                        max_attempts INTEGER NOT NULL CHECK(max_attempts>=1),
                        status TEXT NOT NULL CHECK(status IN (
                            'running','waiting','completed','failed','indeterminate'
                        )),
                        output_json TEXT,
                        failure_reason TEXT,
                        wake_at_ms INTEGER,
                        model_plan TEXT,
                        PRIMARY KEY(run_id,step_key), UNIQUE(run_id,seq)
                    );
                    INSERT INTO wf_imperative_steps_v11
                        (run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,
                         status,output_json,failure_reason,wake_at_ms,model_plan)
                    SELECT run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,
                           status,output_json,failure_reason,wake_at_ms,model_plan
                    FROM wf_imperative_steps;
                    DROP TABLE wf_imperative_steps;
                    ALTER TABLE wf_imperative_steps_v11 RENAME TO wf_imperative_steps;
                    CREATE TABLE wf_event_waits(
                        run_id TEXT NOT NULL,
                        step_key TEXT NOT NULL,
                        wait_id TEXT NOT NULL UNIQUE,
                        resolution TEXT CHECK(resolution IN ('received','timed_out')),
                        resolved_at_ms INTEGER,
                        actor TEXT,
                        CHECK (
                            (resolution IS NULL AND resolved_at_ms IS NULL AND actor IS NULL) OR
                            (resolution IS 'received' AND resolved_at_ms IS NOT NULL AND actor IS NOT NULL) OR
                            (resolution IS 'timed_out' AND resolved_at_ms IS NOT NULL AND actor IS NULL)
                        ),
                        PRIMARY KEY(run_id,step_key),
                        FOREIGN KEY(run_id,step_key)
                            REFERENCES wf_imperative_steps(run_id,step_key) ON DELETE CASCADE
                    );
                """
                for statement in schema_v11.split(";"):
                    if statement.strip():
                        self._db.execute(statement)
            if migrating:
                # foreign_key_check works with enforcement OFF. It runs inside
                # the transaction, before user_version: a violation rolls the
                # whole migration back and the file keeps its prior version.
                if self._db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise LedgerError("workflow_python_schema_invalid")
                self._db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        if migrating:
            self._db.execute("PRAGMA foreign_keys=ON")

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        if self._db.in_transaction:
            raise LedgerError("workflow_admission_transaction_active")
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._db.rollback()
            raise
        else:
            self._db.commit()

    def record_submission(
        self, workflow_id: str, payload: object, *, submission_id: str | None = None,
    ) -> SubmissionReceipt:
        """A new submission, with a generated id by default.

        A caller-chosen `submission_id` is idempotent (Soumission idempotente : même id et même entrée rendent la soumission existante): the same id with
        the same input returns the existing submission and its current
        admission, without a new row; another input is `submission_conflict`.
        The comparison uses the input digest, which outlives payload retention.
        """
        scope = submission_scope(workflow_id)
        identifier = submission_id if submission_id is not None else str(uuid4())
        submission_key, workflow_key = _identity(identifier), _identity(workflow_id)
        text, digest = _canonical(payload)
        with self._transaction():
            existing = self._db.execute(
                "SELECT digest FROM wf_submissions WHERE submission_scope=? AND submission_key=?",
                (scope, submission_key),
            ).fetchone()
            if existing is not None:
                if existing["digest"] != digest:
                    raise LedgerError("submission_conflict")
                return SubmissionReceipt(
                    workflow_id, identifier, self._admission(workflow_id, identifier),
                )
            self._db.execute(
                "INSERT INTO wf_submissions VALUES(?,?,?,?,?,?,?)",
                (scope, submission_key, 1, digest, text,
                 json.dumps([workflow_id], ensure_ascii=False, separators=(",", ":")), _timestamp()),
            )
            self._db.execute(
                "INSERT INTO wf_submission_admissions VALUES(?,?,?,'pending',0)",
                (scope, submission_key, workflow_key),
            )
        return SubmissionReceipt(
            workflow_id, identifier, AdmissionSnapshot(workflow_id, "pending", 0),
        )

    def _admission(self, workflow_id: str, submission_id: str) -> AdmissionSnapshot:
        scope, submission, workflow = submission_scope(workflow_id), _identity(submission_id), _identity(workflow_id)
        initial = self._db.execute(
            "SELECT status,attempts FROM wf_submission_admissions "
            "WHERE submission_scope=? AND submission_key=? AND workflow_key=?",
            (scope, submission, workflow),
        ).fetchone()
        if initial is None or initial["status"] != "pending" or initial["attempts"] != 0:
            raise LedgerError("workflow_admission_missing_initial")
        progress = self._db.execute(
            "SELECT status,attempts,workflow_run_id,next_retry_at,failure_reason "
            "FROM wf_admission_progress WHERE submission_scope=? AND submission_key=? AND workflow_key=?",
            (scope, submission, workflow),
        ).fetchone()
        if progress is None:
            return AdmissionSnapshot(workflow_id, "pending", 0)
        status: str = progress["status"]
        attempts: int = progress["attempts"]
        run_id: str | None = progress["workflow_run_id"]
        retry_at: str | None = progress["next_retry_at"]
        reason: str | None = progress["failure_reason"]
        if (status not in _TERMINAL_ADMISSION | {"retrying"} or
                not isinstance(attempts, int) or attempts < 0 or
                (status == "admitted") != isinstance(run_id, str) or
                (status == "retrying") != isinstance(retry_at, str) or
                (status in ("retrying", "failed")) != isinstance(reason, str)):
            raise LedgerError("workflow_admission_corrupt")
        if retry_at is not None:
            try:
                _parse_timestamp(retry_at)
            except ValueError:
                raise LedgerError("workflow_admission_corrupt") from None
        if status == "admitted":
            run = self._db.execute(
                "SELECT id FROM wf_runs WHERE submission_scope=? AND submission_key=? AND workflow_key=?",
                (scope, submission, workflow),
            ).fetchone()
            if run is None or run["id"] != run_id:
                raise LedgerError("workflow_admission_corrupt")
        return AdmissionSnapshot(
            workflow_id, cast(AdmissionStatus, status), attempts, run_id, retry_at, reason,
        )

    def get_submission(self, workflow_id: str, submission_id: str) -> SubmissionSnapshot | None:
        scope, submission = submission_scope(workflow_id), _identity(submission_id)
        row = self._db.execute(
            "SELECT * FROM wf_submissions WHERE submission_scope=? AND submission_key=?",
            (scope, submission),
        ).fetchone()
        if row is None:
            return None
        if row["canonical_version"] != 1 or re.fullmatch(r"[0-9a-f]{64}", row["digest"]) is None:
            raise LedgerError("workflow_submission_store_corrupt")
        if row["eligible_json"] != json.dumps([workflow_id], ensure_ascii=False, separators=(",", ":")):
            raise LedgerError("workflow_submission_store_corrupt")
        try:
            _parse_timestamp(row["created_at"])
        except ValueError:
            raise LedgerError("workflow_submission_store_corrupt") from None
        raw: str | None = row["payload_json"]
        input_state: Literal["available", "purged"] = "purged" if raw is None else "available"
        value: object = None
        if raw is not None:
            value = _decoded_payload(raw)
            try:
                _text, digest = _canonical(value)
            except ValueError:
                raise LedgerError("workflow_submission_store_corrupt") from None
            if digest != row["digest"]:
                raise LedgerError("workflow_submission_store_corrupt")
        return SubmissionSnapshot(
            workflow_id, submission_id, self._admission(workflow_id, submission_id),
            row["created_at"], input_state, value,
        )

    def due(self, now_iso: str | None = None) -> tuple[AdmissionCandidate, ...]:
        now = now_iso if now_iso is not None else _timestamp()
        _parse_timestamp(now)
        rows = self._db.execute(
            "SELECT a.submission_scope,a.submission_key,a.workflow_key,p.status,p.attempts,p.next_retry_at "
            "FROM wf_submission_admissions a "
            "LEFT JOIN wf_admission_progress p USING(submission_scope,submission_key,workflow_key) "
            "JOIN wf_submissions s ON s.submission_scope=a.submission_scope "
            "AND s.submission_key=a.submission_key "
            "WHERE p.status IS NULL OR (p.status='retrying' AND p.next_retry_at<=?) "
            "ORDER BY s.created_at,a.submission_scope,a.submission_key,a.workflow_key",
            (now,),
        ).fetchall()
        due: list[AdmissionCandidate] = []
        for row in rows:
            workflow_id = parse_identity(row["workflow_key"])
            if row["submission_scope"] != submission_scope(workflow_id):
                continue  # Historical event rows must not become direct submissions.
            status: Literal["pending", "retrying"] = "retrying" if row["status"] == "retrying" else "pending"
            due.append(AdmissionCandidate(
                workflow_id, parse_identity(row["submission_key"]), status,
                row["attempts"] if row["attempts"] is not None else 0, row["next_retry_at"],
            ))
        return tuple(due)

    def resolve(
        self, candidate: AdmissionCandidate, definition: AdmittableWorkflow | None,
    ) -> AdmissionSnapshot:
        workflow_id, submission_id = candidate.workflow_id, candidate.submission_id
        scope, submission, workflow = submission_scope(workflow_id), _identity(submission_id), _identity(workflow_id)
        with self._transaction():
            current = self._admission(workflow_id, submission_id)
            if current.status in _TERMINAL_ADMISSION:
                return current
            if definition is None or definition.id != workflow_id:
                self._db.execute(
                    "INSERT INTO wf_admission_progress VALUES(?,?,?,'skipped',?,NULL,NULL,NULL) "
                    "ON CONFLICT(submission_scope,submission_key,workflow_key) DO UPDATE SET "
                    "status='skipped',next_retry_at=NULL,failure_reason=NULL",
                    (scope, submission, workflow, current.attempts),
                )
                return self._admission(workflow_id, submission_id)
            timeout = definition.run_timeout_ms
            if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout < 1:
                raise ValueError("workflow_run_timeout_invalid")
            created = _timestamp()
            try:
                deadline = (
                    _parse_timestamp(created) + timedelta(milliseconds=timeout)
                ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            except (OverflowError, ValueError):
                raise ValueError("workflow_run_timeout_invalid") from None
            existing = self._db.execute(
                "SELECT id FROM wf_runs WHERE submission_scope=? AND submission_key=? AND workflow_key=?",
                (scope, submission, workflow),
            ).fetchone()
            run_id: str = existing["id"] if existing is not None else str(uuid4())
            if existing is None:
                self._db.execute(
                    "INSERT INTO wf_runs VALUES(?,?,?,?, 'queued',?,?)",
                    (run_id, scope, submission, workflow, created, deadline),
                )
            self._db.execute(
                "INSERT INTO wf_admission_progress VALUES(?,?,?,'admitted',?, ?,NULL,NULL) "
                "ON CONFLICT(submission_scope,submission_key,workflow_key) DO UPDATE SET "
                "status='admitted',attempts=excluded.attempts,workflow_run_id=excluded.workflow_run_id,"
                "next_retry_at=NULL,failure_reason=NULL",
                (scope, submission, workflow, current.attempts + 1, run_id),
            )
            return self._admission(workflow_id, submission_id)

    def retry(
        self, candidate: AdmissionCandidate, failure_reason: str, now_iso: str | None = None,
    ) -> AdmissionSnapshot:
        _reason(failure_reason)
        when = _parse_timestamp(now_iso or _timestamp())
        workflow_id, submission_id = candidate.workflow_id, candidate.submission_id
        scope, submission, workflow = submission_scope(workflow_id), _identity(submission_id), _identity(workflow_id)
        with self._transaction():
            current = self._admission(workflow_id, submission_id)
            if current.status in _TERMINAL_ADMISSION:
                return current
            attempts = current.attempts + 1
            backoff = min(60_000, 1_000 * 2 ** min(16, attempts - 1))
            deadline = (when + timedelta(milliseconds=backoff)).isoformat(
                timespec="milliseconds"
            ).replace("+00:00", "Z")
            self._db.execute(
                "INSERT INTO wf_admission_progress VALUES(?,?,?,'retrying',?,NULL,?,?) "
                "ON CONFLICT(submission_scope,submission_key,workflow_key) DO UPDATE SET "
                "status='retrying',attempts=excluded.attempts,workflow_run_id=NULL,"
                "next_retry_at=excluded.next_retry_at,failure_reason=excluded.failure_reason",
                (scope, submission, workflow, attempts, deadline, failure_reason),
            )
            return self._admission(workflow_id, submission_id)

    def fail(self, candidate: AdmissionCandidate, failure_reason: str) -> AdmissionSnapshot:
        _reason(failure_reason)
        workflow_id, submission_id = candidate.workflow_id, candidate.submission_id
        scope, submission, workflow = submission_scope(workflow_id), _identity(submission_id), _identity(workflow_id)
        with self._transaction():
            current = self._admission(workflow_id, submission_id)
            if current.status in _TERMINAL_ADMISSION:
                return current
            self._db.execute(
                "INSERT INTO wf_admission_progress VALUES(?,?,?,'failed',?,NULL,NULL,?) "
                "ON CONFLICT(submission_scope,submission_key,workflow_key) DO UPDATE SET "
                "status='failed',attempts=excluded.attempts,workflow_run_id=NULL,"
                "next_retry_at=NULL,failure_reason=excluded.failure_reason",
                (scope, submission, workflow, current.attempts + 1, failure_reason),
            )
            return self._admission(workflow_id, submission_id)

    def journal(self, run_id: str) -> RunJournal:
        """Durable journal of one run in this database (`RunJournal` port)."""
        return SqliteRunJournal(self, run_id)

    _RUNS = (
        "SELECT r.*, i.failure_reason FROM wf_runs r LEFT JOIN wf_imperative_runs i ON i.run_id=r.id "
    )

    @staticmethod
    def _run_record(row: sqlite3.Row) -> WorkflowRunRecord:
        return WorkflowRunRecord(
            row["id"], parse_identity(row["workflow_key"]),
            parse_identity(row["submission_key"]), row["status"],
            row["created_at"], row["deadline_at"], row["failure_reason"],
        )

    def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        row = self._db.execute(self._RUNS + "WHERE r.id=?", (run_id,)).fetchone()
        return None if row is None else self._run_record(row)

    def runs(self, limit: int, status: str | None = None) -> tuple[WorkflowRunRecord, ...]:
        rows = self._db.execute(
            self._RUNS + "WHERE (? IS NULL OR r.status=?) ORDER BY r.created_at DESC, r.id DESC LIMIT ?",
            (status, status, limit),
        ).fetchall()
        return tuple(self._run_record(row) for row in rows)

    def active_runs(self, limit: int) -> tuple[WorkflowRunRecord, ...]:
        rows = self._db.execute(
            "SELECT id FROM wf_runs WHERE status IN ('queued','running') ORDER BY created_at LIMIT ?",
            (limit,),
        ).fetchall()
        runs = (self.get_run(cast(str, row["id"])) for row in rows)
        return tuple(run for run in runs if run is not None)

    def expire_queued(self) -> None:
        # A queued run consumes its deadline even while all worker slots are occupied.
        with self._transaction():
            self._db.execute(
                "UPDATE wf_runs SET status='timed_out' WHERE status='queued' AND deadline_at<=?",
                (_timestamp(),),
            )
            suspended = self._db.execute(
                "SELECT id FROM wf_runs WHERE status='waiting' AND deadline_at<=?", (_timestamp(),),
            ).fetchall()
            for row in suspended:
                self._db.execute("UPDATE wf_runs SET status='timed_out' WHERE id=?", (row["id"],))
                close_open_steps(self._db, cast(str, row["id"]), "workflow_deadline_exceeded")

    def wake_waiting(self, *, every: bool = False) -> None:
        with self._transaction():
            self._db.execute(
                "UPDATE wf_runs SET status='running' WHERE status='waiting' AND (? OR EXISTS("
                "SELECT 1 FROM wf_imperative_steps s WHERE s.run_id=wf_runs.id "
                "AND s.kind='wait_for_event' AND s.status='waiting' AND s.wake_at_ms<=?))",
                (every, int(time.time() * 1000)),
            )

    def open_agent_attempts(self) -> tuple[tuple[str, AttemptRecord], ...]:
        rows = self._db.execute(
            "SELECT a.* FROM wf_imperative_attempts a JOIN wf_imperative_steps s "
            "ON s.run_id=a.run_id AND s.step_key=a.step_key WHERE s.kind='agent' "
            "AND (a.status='running' OR (a.status='committed' AND a.cleaned_at IS NULL)) "
            "ORDER BY a.started_at",
        ).fetchall()
        return tuple((cast(str, row["run_id"]), attempt_record(row)) for row in rows)

    def observe(self, enabled: bool) -> None:
        from .outbox import install_observation_triggers  # outbox imports this module
        with self._transaction():
            install_observation_triggers(self._db, enabled=enabled)

    def observations(self, limit: int) -> tuple[tuple[int, WorkflowObservation | None], ...]:
        from .outbox import read_observations
        return read_observations(self._db, limit)

    def acknowledge(self, seq: int) -> None:
        self._db.execute("DELETE FROM wf_observations WHERE seq=?", (seq,))

    def purge_payloads(self, now_iso: str, cutoff_iso: str) -> PurgeCounts:
        db = self._db
        with self._transaction():
            rows = db.execute("""
                SELECT s.submission_scope,s.submission_key
                FROM wf_submissions s
                LEFT JOIN wf_payload_retention p
                   ON p.submission_scope=s.submission_scope
                  AND p.submission_key=s.submission_key
                WHERE p.submission_scope IS NULL
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_submission_admissions a
                    LEFT JOIN wf_admission_progress ap
                      ON ap.submission_scope=a.submission_scope
                     AND ap.submission_key=a.submission_key
                     AND ap.workflow_key=a.workflow_key
                    WHERE a.submission_scope=s.submission_scope
                      AND a.submission_key=s.submission_key
                      AND (ap.status IS NULL OR ap.status NOT IN (
                        'admitted','failed','skipped'
                      ))
                  )
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_runs r
                    WHERE r.submission_scope=s.submission_scope
                      AND r.submission_key=s.submission_key
                      AND r.status NOT IN (
                        'completed','failed','cancelled','timed_out','indeterminate'
                      )
                  )
                  AND NOT EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_imperative_attempts a ON a.run_id=r.id
                    WHERE r.submission_scope=s.submission_scope
                      AND r.submission_key=s.submission_key
                      AND a.status='running'
                  )
            """).fetchall()
            for row in rows:
                db.execute(
                    "INSERT OR IGNORE INTO wf_payload_retention VALUES(?,?,?)",
                    (row["submission_scope"], row["submission_key"], now_iso),
                )
            submissions = db.execute("""
                UPDATE wf_submissions SET payload_json=NULL
                WHERE payload_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_payload_retention p
                    WHERE p.submission_scope=wf_submissions.submission_scope
                      AND p.submission_key=wf_submissions.submission_key
                      AND p.terminal_at<=?
                )
            """, (cutoff_iso,)).rowcount
            steps = db.execute("""
                UPDATE wf_imperative_steps SET output_json=NULL
                WHERE status='completed' AND output_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_payload_retention p
                      ON p.submission_scope=r.submission_scope
                     AND p.submission_key=r.submission_key
                    WHERE r.id=wf_imperative_steps.run_id
                      AND p.terminal_at<=?
                )
            """, (cutoff_iso,)).rowcount
            runs = db.execute("""
                UPDATE wf_imperative_runs SET result_json=NULL
                WHERE result_json IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_payload_retention p
                      ON p.submission_scope=r.submission_scope
                     AND p.submission_key=r.submission_key
                    WHERE r.id=wf_imperative_runs.run_id
                      AND p.terminal_at<=?
                )
            """, (cutoff_iso,)).rowcount
            # Steering messages are payloads too (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)): dropped with the run's outputs.
            db.execute("""
                UPDATE wf_attempt_steers SET message_text=NULL
                WHERE message_text IS NOT NULL AND EXISTS(
                    SELECT 1 FROM wf_runs r
                    JOIN wf_payload_retention p
                      ON p.submission_scope=r.submission_scope
                     AND p.submission_key=r.submission_key
                    WHERE r.id=wf_attempt_steers.run_id
                      AND p.terminal_at<=?
                )
            """, (cutoff_iso,))
            return PurgeCounts(submissions, steps + runs)
