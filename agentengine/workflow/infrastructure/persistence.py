"""Durable workflow submission/admission ledger; Python port of Retirer les triggers du cœur infraAgent and Workflows V1 — contrat complet, orchestrateur DAG agent/code et critères de livraison.

This is *not* an orchestrator: it never launches code or agents.  Its database
is deliberately Python-specific and rejects pre-existing TS/Bun databases until
the data migration is designed.  A submission always creates a fresh identity.
"""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Literal, cast
from uuid import uuid4

from ..application.ports import RunJournal
from ..domain.canonical import canonical_json as _canonical
from ..domain.records import AdmissionCandidate as AdmissionCandidate
from ..domain.records import AdmissionSnapshot as AdmissionSnapshot
from ..domain.records import AdmissionStatus as AdmissionStatus
from ..domain.records import AdmittableWorkflow as AdmittableWorkflow
from ..domain.records import RunStatus as RunStatus
from ..domain.records import SubmissionReceipt as SubmissionReceipt
from ..domain.records import SubmissionSnapshot as SubmissionSnapshot
from ..domain.records import WorkflowRunRecord as WorkflowRunRecord
from .journal import SqliteRunJournal
from .timestamps import parse_timestamp as _parse_timestamp
from .timestamps import timestamp as _timestamp


PYTHON_DATABASE_ID = 0x41475059  # "AGPY"; reject TS and unrelated SQLite files.
SCHEMA_VERSION = 9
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
    if version >= 8:
        # Fresh and migrated v8 files share one step table: 'workflow' kind allowed.
        sql = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='wf_imperative_steps'"
        ).fetchone()
        if sql is None or "'workflow'" not in str(sql[0]):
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
        self._db = sqlite3.connect(filename, isolation_level=None, timeout=5)
        self._db.row_factory = sqlite3.Row
        try:
            self._initialize()
        except BaseException:
            self._db.close()
            raise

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
            if version not in (1, 2, 3, 4, 5, 6, 7, 8, SCHEMA_VERSION):
                raise LedgerError("workflow_python_schema_version")
            check_workflow_schema(self._db, version)

        self._db.execute("PRAGMA foreign_keys=ON")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=5000")
        migrating = version < SCHEMA_VERSION
        if migrating:
            # Table rebuilds (v3, v8) drop a referenced table. The pragma is a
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
        """Every call represents a new submission; IDs are generated by default."""
        scope = submission_scope(workflow_id)
        identifier = submission_id if submission_id is not None else str(uuid4())
        submission_key, workflow_key = _identity(identifier), _identity(workflow_id)
        text, digest = _canonical(payload)
        with self._transaction():
            if self._db.execute(
                "SELECT 1 FROM wf_submissions WHERE submission_scope=? AND submission_key=?",
                (scope, submission_key),
            ).fetchone() is not None:
                raise LedgerError("workflow_submission_store_corrupt")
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

    def get_run(self, run_id: str) -> WorkflowRunRecord | None:
        row = self._db.execute("SELECT * FROM wf_runs WHERE id=?", (run_id,)).fetchone()
        if row is None:
            return None
        return WorkflowRunRecord(
            row["id"], parse_identity(row["workflow_key"]),
            parse_identity(row["submission_key"]), row["status"],
            row["created_at"], row["deadline_at"],
        )
