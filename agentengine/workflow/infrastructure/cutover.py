"""Read-only preflight for a controlled TypeScript/Bun -> Python cutover.

Accepts an *offline, checkpointed copy*, NEVER a live WAL database. SQLite
immutable=1 prevents journal/SHM creation but bypasses locks; do not use it to
infer that a writer is quiescent. No data is exported, imported or mutated.
"""
from __future__ import annotations

import sqlite3
import stat
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Literal

from .persistence import LedgerError, PYTHON_DATABASE_ID, SCHEMA_VERSION, check_workflow_schema

_TERMINAL = ("completed", "failed", "cancelled", "timed_out", "indeterminate")
_ACTIVE = ("queued", "running")
_LEGACY_BASE = {
    "wf_submission_meta": ("schema_version",),
    "wf_submissions": ("submission_scope", "submission_key"),
    "wf_submission_admissions": ("submission_scope", "submission_key", "workflow_key"),
    "wf_admission_progress": (
        "submission_scope", "submission_key", "workflow_key", "status"
    ),
    "wf_runs": ("id", "status"),
}
_IMPERATIVE = {
    "wf_imperative_runs": ("run_id", "version"),
    "wf_imperative_steps": ("run_id", "step_key", "status"),
    "wf_imperative_attempts": ("id", "run_id", "status"),
}
_OPTIONAL = {
    "v1_runs": ("status",),
    "v1_attempts": ("status",),
    "wf_node_attempts": ("status",),
}


class CutoverError(RuntimeError):
    """Stable diagnostic, never includes payloads or paths."""


@dataclass(frozen=True, slots=True)
class CutoverReport:
    state: Literal["blocked", "drain_candidate"]
    blockers: tuple[str, ...]
    legacy_counts: dict[str, int]
    python_target: Literal["not_supplied", "not_created", "empty", "nonempty", "invalid"]
    requires_history_migration: bool
    cutover_complete: bool = False
    quiescence_proven: bool = False
    reads_only: bool = True

    def as_json_data(self) -> dict[str, object]:
        return asdict(self)


def _require_no_auxiliary_entries(path: Path) -> None:
    for suffix in ("-wal", "-shm", "-journal"):
        try:
            path.with_name(path.name + suffix).lstat()
        except FileNotFoundError:
            continue
        except OSError:
            raise CutoverError("snapshot_unreadable") from None
        raise CutoverError("snapshot_not_checkpointed")


def _snapshot_connection(path: Path) -> sqlite3.Connection:
    """No WAL/SHM access and no possible SQLite temporary journal creation."""
    if path.is_symlink() or not path.is_file():
        raise CutoverError("snapshot_missing_or_symlink")
    conn: sqlite3.Connection | None = None
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise CutoverError("snapshot_invalid_type")
        _require_no_auxiliary_entries(path)
        # No modification, lock or sidecar files. Caller must provide offline copy.
        conn = sqlite3.connect(
            path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True,
            timeout=1.0, isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        check = conn.execute("PRAGMA quick_check").fetchone()
        if check is None or check[0] != "ok":
            conn.close()
            raise CutoverError("snapshot_integrity_invalid")
        foreign_keys = conn.execute("PRAGMA foreign_key_check").fetchone()
        if foreign_keys is not None:
            conn.close()
            raise CutoverError("snapshot_foreign_keys_invalid")
        return conn
    except sqlite3.DatabaseError:
        if conn is not None:
            conn.close()
        raise CutoverError("snapshot_unreadable") from None


def _tables(db: sqlite3.Connection) -> set[str]:
    rows = db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    ).fetchall()
    return {str(row[0]) for row in rows}


def _validate_columns(db: sqlite3.Connection, table: str, fields: tuple[str, ...]) -> None:
    # All table identifiers below are hardcoded, never constructed from user data.
    existing = {
        str(row["name"]) for row in db.execute(f'PRAGMA table_info("{table}")')
    }
    if not set(fields).issubset(existing):
        raise CutoverError("snapshot_schema_invalid")


def _count(db: sqlite3.Connection, query: str) -> int:
    value = db.execute(query).fetchone()
    if value is None or not isinstance(value[0], int):
        raise CutoverError("snapshot_schema_invalid")
    return int(value[0])


def _inspect_legacy(db: sqlite3.Connection) -> tuple[dict[str, int], set[str]]:
    if int(db.execute("PRAGMA application_id").fetchone()[0]) == PYTHON_DATABASE_ID:
        raise CutoverError("legacy_python_database_refused")
    tables = _tables(db)
    if not set(_LEGACY_BASE).issubset(tables):
        raise CutoverError("legacy_schema_unrecognized")
    for table, columns in _LEGACY_BASE.items():
        _validate_columns(db, table, columns)
    present = set(_IMPERATIVE) & tables
    if present and present != set(_IMPERATIVE):
        raise CutoverError("legacy_partial_imperative_schema")
    for table, columns in _IMPERATIVE.items():
        if table in tables:
            _validate_columns(db, table, columns)
    for table, columns in _OPTIONAL.items():
        if table in tables:
            _validate_columns(db, table, columns)

    counts: dict[str, int] = {
        "submissions": _count(db, "SELECT COUNT(*) FROM wf_submissions"),
        "runs": _count(db, "SELECT COUNT(*) FROM wf_runs"),
        "active_runs": _count(
            db, "SELECT COUNT(*) FROM wf_runs WHERE status IN ('queued','running')"
        ),
        "indeterminate_runs": _count(
            db, "SELECT COUNT(*) FROM wf_runs WHERE status='indeterminate'"
        ),
        "unexpected_run_status": _count(
            db, "SELECT COUNT(*) FROM wf_runs WHERE status IS NULL OR "
            "status NOT IN ('queued','running','completed','failed',"
            "'cancelled','timed_out','indeterminate')"
        ),
        "unresolved_admissions": _count(
            db, "SELECT COUNT(*) FROM wf_submission_admissions a "
            "LEFT JOIN wf_admission_progress p ON "
            "p.submission_scope=a.submission_scope AND "
            "p.submission_key=a.submission_key AND "
            "p.workflow_key=a.workflow_key "
            "WHERE p.status IS NULL OR p.status='retrying' OR "
            "p.status NOT IN ('admitted','failed','skipped')"
        ),
    }
    if present:
        counts.update({
            "active_steps": _count(
                db, "SELECT COUNT(*) FROM wf_imperative_steps WHERE status='running'"
            ),
            "unexpected_step_status": _count(
                db, "SELECT COUNT(*) FROM wf_imperative_steps WHERE status IS NULL "
                "OR status NOT IN ('running','completed','failed',"
                "'indeterminate','cancelled')"
            ),
            "active_attempts": _count(
                db, "SELECT COUNT(*) FROM wf_imperative_attempts WHERE status='running'"
            ),
            "unknown_attempts": _count(
                db, "SELECT COUNT(*) FROM wf_imperative_attempts WHERE status='unknown'"
            ),
            "unexpected_attempt_status": _count(
                db, "SELECT COUNT(*) FROM wf_imperative_attempts WHERE status IS NULL "
                "OR status NOT IN ('running','committed','failed','unknown','discarded')"
            ),
        })
    for name, table, sql in (
        ("legacy_v1_runs", "v1_runs", "status IN ('pending','queued','running')"),
        ("legacy_v1_attempts", "v1_attempts", "status IN ('pending','running')"),
        ("legacy_dag_attempts", "wf_node_attempts", "status='running'"),
    ):
        if table in tables:
            counts[name] = _count(db, f"SELECT COUNT(*) FROM {table} WHERE {sql}")
    return counts, tables


def _inspect_target(path: Path) -> Literal["not_created", "empty", "nonempty", "invalid"]:
    if path.is_symlink():
        return "invalid"
    if not path.exists():
        try:
            _require_no_auxiliary_entries(path)
        except CutoverError:
            return "invalid"
        return "not_created"
    try:
        conn = _snapshot_connection(path)
    except CutoverError:
        return "invalid"
    try:
        marker = int(conn.execute("PRAGMA application_id").fetchone()[0])
        version = int(conn.execute("PRAGMA user_version").fetchone()[0])
        if marker != PYTHON_DATABASE_ID or version != SCHEMA_VERSION:
            return "invalid"
        check_workflow_schema(conn, version)
        if _count(conn, "SELECT COUNT(*) FROM wf_submissions") > 0:
            return "nonempty"
        if _count(conn, "SELECT COUNT(*) FROM wf_runs") > 0:
            return "nonempty"
        return "empty"
    except (sqlite3.DatabaseError, CutoverError, LedgerError):
        return "invalid"
    finally:
        conn.close()


def preflight_legacy_cutover(
    legacy_snapshot: Path, python_target: Path | None = None,
) -> CutoverReport:
    """Audit immutable copies. Never approve deletion or migration by itself."""
    if python_target is not None and (
        legacy_snapshot.resolve() == python_target.resolve() or
        (legacy_snapshot.exists() and python_target.exists()
         and legacy_snapshot.samefile(python_target))
    ):
        raise CutoverError("source_target_identity_conflict")
    db = _snapshot_connection(legacy_snapshot)
    try:
        counts, _tables_found = _inspect_legacy(db)
    except sqlite3.DatabaseError:
        raise CutoverError("snapshot_schema_invalid") from None
    finally:
        db.close()
    blockers = sorted(name for name, count in counts.items()
                      if name not in ("submissions", "runs") and count > 0)
    target: Literal["not_supplied", "not_created", "empty", "nonempty", "invalid"] = (
        _inspect_target(python_target) if python_target is not None else "not_supplied"
    )
    if target in ("nonempty", "invalid"):
        blockers.append("python_target_" + target)
    # A read-only snapshot CANNOT prove writers have stopped, that side effects
    # are reconciled, or that historical payloads have been migrated.
    return CutoverReport(
        "blocked" if blockers else "drain_candidate",
        tuple(sorted(blockers)), counts, target,
        requires_history_migration=counts["submissions"] > 0 or counts["runs"] > 0,
    )



@dataclass(frozen=True, slots=True)
class LegacyRunSummary:
    run_id: str
    status: str
    created_at: str
    deadline_at: str
    version: str | None


def read_legacy_runs(
    legacy_snapshot: Path, *, limit: int = 50,
) -> tuple[LegacyRunSummary, ...]:
    """Read historical TS run metadata from an immutable offline snapshot.

    Never returns workflow inputs, outputs, logs, secrets or provider events.
    This is an archive reader, not a state migration or runnable import.
    """
    if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 500:
        raise CutoverError("legacy_history_limit_invalid")
    db = _snapshot_connection(legacy_snapshot)
    try:
        _, tables = _inspect_legacy(db)
        _validate_columns(
            db, "wf_runs", ("id", "status", "created_at", "deadline_at"),
        )
        has_pins = "wf_imperative_runs" in tables
        select = (
            "SELECT r.id, r.status, r.created_at, r.deadline_at, i.version "
            "FROM wf_runs r LEFT JOIN wf_imperative_runs i ON i.run_id=r.id "
            "ORDER BY r.created_at DESC, r.id DESC LIMIT ?"
            if has_pins else
            "SELECT r.id,r.status,r.created_at,r.deadline_at,NULL AS version "
            "FROM wf_runs r ORDER BY r.created_at DESC,r.id DESC LIMIT ?"
        )
        records = db.execute(select, (limit,)).fetchall()
        result: list[LegacyRunSummary] = []
        for record in records:
            raw = tuple(record)
            if any(not isinstance(value, str) for value in raw[:4]):
                raise CutoverError("legacy_history_invalid")
            if raw[4] is not None and not isinstance(raw[4], str):
                raise CutoverError("legacy_history_invalid")
            result.append(LegacyRunSummary(*raw))
        return tuple(result)
    except sqlite3.DatabaseError:
        raise CutoverError("legacy_history_invalid") from None
    finally:
        db.close()
