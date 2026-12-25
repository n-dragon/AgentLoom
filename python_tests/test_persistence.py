"""High-level durability and atomicity contracts ported from the Bun suite."""

from __future__ import annotations

import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from agentengine.workflow.infrastructure.persistence import (
    AdmittableWorkflow,
    LedgerError,
    WorkflowLedger,
)


def _ledger(tmp_path: Path) -> WorkflowLedger:
    return WorkflowLedger(tmp_path / "python.sqlite")


def _definition(name: str = "A") -> AdmittableWorkflow:
    return AdmittableWorkflow(id=name, run_timeout_ms=30_000)


def test_each_submission_has_distinct_id_and_persisted_json(tmp_path: Path) -> None:
    with _ledger(tmp_path) as store:
        a = store.record_submission("A", {"b": 2, "a": 1})
        b = store.record_submission("A", {"a": 1, "b": 2})
        assert a.submission_id != b.submission_id
        assert a.admission.status == "pending"
        snap = store.get_submission("A", a.submission_id)
        assert snap is not None
        assert snap.input == {"a": 1, "b": 2}
        assert snap.admission.attempts == 0
        assert snap.input_state == "available"
        assert store.get_submission("B", a.submission_id) is None
        assert {candidate.submission_id for candidate in store.due()} == {
            a.submission_id, b.submission_id,
        }


def test_recovery_preserves_run_id_and_prevents_duplicate_run(tmp_path: Path) -> None:
    file = tmp_path / "python.sqlite"
    with WorkflowLedger(file) as first:
        receipt = first.record_submission("A", {"n": 1}, submission_id="e")
        assert receipt.admission.attempts == 0
        assert first.get_submission("A", "e") is not None
    with WorkflowLedger(file) as reopened:
        due = reopened.due()
        assert len(due) == 1
        assert due[0].submission_id == "e"
        admitted = reopened.resolve(due[0], _definition())
        assert admitted.status == "admitted"
        assert admitted.attempts == 1
        assert admitted.workflow_run_id
        assert reopened.resolve(due[0], _definition()) == admitted
        assert reopened.due() == ()
        run = reopened.get_run(admitted.workflow_run_id)
        assert run is not None
        assert run.status == "queued"
        assert run.workflow_id == "A"
        assert run.submission_id == "e"
        assert run.deadline_at > run.created_at
    with WorkflowLedger(file) as reopened_again:
        snap = reopened_again.get_submission("A", "e")
        assert snap is not None
        assert snap.admission == admitted


def test_retry_backoff_is_durable_and_is_not_a_duplicate_submission(tmp_path: Path) -> None:
    file = tmp_path / "python.sqlite"
    with WorkflowLedger(file) as ledger:
        ledger.record_submission("A", None, submission_id="retry")
        original = ledger.due()[0]
        r1 = ledger.retry(original, "sqlite_busy", "2026-11-07T10:00:00.000Z")
        assert r1.attempts == 1
        assert r1.next_retry_at == "2026-11-07T10:00:01.000Z"
        assert ledger.due("2026-11-07T10:00:00.500Z") == ()
    with WorkflowLedger(file) as reopened:
        due = reopened.due("2026-11-07T10:00:01.000Z")
        assert len(due) == 1 and due[0].status == "retrying"
        r2 = reopened.retry(due[0], "backend_busy", "2026-11-07T10:00:01.000Z")
        assert r2.attempts == 2
        assert r2.next_retry_at == "2026-11-07T10:00:03.000Z"
        admitted = reopened.resolve(due[0], _definition())
        assert admitted.status == "admitted"
        assert admitted.attempts == 3
        assert reopened.due("2026-11-07T10:00:10.000Z") == ()


def test_skip_or_fail_are_permanent_and_idempotent(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        ledger.record_submission("A", None, submission_id="missing")
        ledger.record_submission("B", None, submission_id="invalid")
        candidates = {x.workflow_id: x for x in ledger.due()}
        skipped = ledger.resolve(candidates["A"], None)
        failed = ledger.fail(candidates["B"], "invalid_workflow")
        assert skipped.status == "skipped"
        assert skipped.attempts == 0
        assert failed.status == "failed"
        assert failed.attempts == 1
        assert failed.failure_reason == "invalid_workflow"
        assert ledger.resolve(candidates["A"], _definition("A")) == skipped
        assert ledger.retry(candidates["B"], "temporary") == failed
        assert ledger.due() == ()


def test_bad_failure_reason_and_timeout_never_modify_state(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        ledger.record_submission("A", None, submission_id="e")
        due = ledger.due()[0]
        with pytest.raises(ValueError, match="workflow_failure_reason_invalid"):
            ledger.retry(due, "contains secrets or whitespace")
        with pytest.raises(ValueError, match="workflow_run_timeout_invalid"):
            ledger.resolve(due, AdmittableWorkflow("A", -1))
        with pytest.raises(ValueError, match="workflow_run_timeout_invalid"):
            ledger.resolve(due, AdmittableWorkflow("A", True))
        assert ledger.get_submission("A", "e").admission.status == "pending"  # type: ignore[union-attr]
        assert ledger.get_run("missing") is None


def test_missing_identity_is_not_a_pending_submission(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        ledger.record_submission("A", 1, submission_id="e")
        candidate = ledger.due()[0]
        unknown = type(candidate)(
            workflow_id="A", submission_id="other", status="pending", attempts=0,
        )
        with pytest.raises(LedgerError, match="workflow_admission_missing_initial"):
            ledger.resolve(unknown, _definition())
        with pytest.raises(LedgerError, match="submission_conflict"):
            ledger.record_submission("A", 2, submission_id="e")


def test_untrusted_payload_is_refused_before_write(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        values: list[object] = [
            {"x": float("nan")}, {"x": float("inf")}, {"x": b"secret"},
            {1: "non-string-key"}, object(),
        ]
        cyclic: list[object] = []
        cyclic.append(cyclic)
        values.append(cyclic)
        for value in values:
            with pytest.raises(ValueError, match="workflow_payload_invalid"):
                ledger.record_submission("A", value)
        assert ledger.due() == ()


def test_input_null_stays_distinct_from_purged(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        receipt = ledger.record_submission("A", None)
        snap = ledger.get_submission("A", receipt.submission_id)
        assert snap is not None
        assert snap.input_state == "available" and snap.input is None


def test_special_identities_remain_data_not_sql_identifiers(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        workflow_id, submission_id = "constructor", "x\0__proto__\""
        ledger.record_submission(workflow_id, {"unicode": "é"}, submission_id=submission_id)
        candidate = ledger.due()[0]
        assert candidate.workflow_id == workflow_id
        assert candidate.submission_id == submission_id
        assert ledger.resolve(candidate, _definition(workflow_id)).status == "admitted"


def test_atomicity_when_submission_admission_insert_fails(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        ledger._db.executescript("""CREATE TRIGGER deny_submission
            BEFORE INSERT ON wf_submission_admissions
            BEGIN SELECT RAISE(ABORT,'fixture'); END;""")
        with pytest.raises(sqlite3.IntegrityError):
            ledger.record_submission("A", {"n": 1}, submission_id="atomic")
        count = ledger._db.execute("SELECT COUNT(*) FROM wf_submissions").fetchone()[0]
        assert count == 0
        ledger._db.execute("DROP TRIGGER deny_submission")
        assert ledger.record_submission("A", {"n": 1}, submission_id="atomic")


def test_atomicity_when_run_insert_fails(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        ledger.record_submission("A", None, submission_id="atomic")
        candidate = ledger.due()[0]
        ledger._db.executescript("""CREATE TRIGGER deny_run
            BEFORE INSERT ON wf_runs
            BEGIN SELECT RAISE(ABORT,'fixture'); END;""")
        with pytest.raises(sqlite3.IntegrityError):
            ledger.resolve(candidate, _definition())
        assert ledger.get_submission("A", "atomic").admission.status == "pending"  # type: ignore[union-attr]
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_runs").fetchone()[0] == 0
        ledger._db.execute("DROP TRIGGER deny_run")
        assert ledger.resolve(candidate, _definition()).status == "admitted"


def test_never_open_or_mutate_existing_typescript_or_unrelated_db(tmp_path: Path) -> None:
    file = tmp_path / "existing.sqlite"
    with sqlite3.connect(file) as legacy:
        legacy.execute("CREATE TABLE wf_runs(id TEXT PRIMARY KEY, secrets TEXT)")
        legacy.execute("INSERT INTO wf_runs VALUES('legacy','remain')")
    with pytest.raises(LedgerError, match="workflow_python_database_required"):
        WorkflowLedger(file)
    with sqlite3.connect(file) as legacy:
        assert legacy.execute("SELECT secrets FROM wf_runs").fetchone()[0] == "remain"
        assert legacy.execute("PRAGMA application_id").fetchone()[0] == 0


def test_corrupted_payload_digest_never_returned_as_trusted_input(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        receipt = ledger.record_submission("A", {"n": 1})
        ledger._db.execute(
            "UPDATE wf_submissions SET payload_json=?",
            (json.dumps({"n": 2}),),
        )
        with pytest.raises(LedgerError, match="workflow_submission_store_corrupt"):
            ledger.get_submission("A", receipt.submission_id)


def test_open_database_from_second_connection_preserves_atomic_admission(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as first:
        first.record_submission("A", {"x": 1}, submission_id="e")
        with WorkflowLedger(path) as second:
            candidate = first.due()[0]
            admitted = first.resolve(candidate, _definition())
            assert second.resolve(candidate, _definition()) == admitted
            assert second.get_submission("A", "e").admission.workflow_run_id == admitted.workflow_run_id  # type: ignore[union-attr]
            assert second._db.execute("SELECT COUNT(*) FROM wf_runs").fetchone()[0] == 1


def test_concurrent_submissions_with_one_id_create_one_run(tmp_path: Path) -> None:
    # Soumission idempotente : même id et même entrée rendent la soumission existante: two writers race on the same id; BEGIN IMMEDIATE serializes them.
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path):
        pass  # schema created once, before the race
    start = threading.Barrier(2)

    def submit() -> str:
        with WorkflowLedger(path) as ledger:
            start.wait(timeout=10)  # a failed sibling breaks the barrier instead of hanging
            ledger.record_submission("A", {"x": 1}, submission_id="e")
            candidates = ledger.due()
            return ledger.resolve(candidates[0], _definition()).workflow_run_id or "" if candidates else ""

    with ThreadPoolExecutor(2) as pool:
        run_ids = {future.result() for future in [pool.submit(submit), pool.submit(submit)]} - {""}
    with WorkflowLedger(path) as ledger:
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_submissions").fetchone()[0] == 1
        assert ledger._db.execute("SELECT COUNT(*) FROM wf_runs").fetchone()[0] == 1
        assert run_ids == {ledger.get_submission("A", "e").admission.workflow_run_id}  # type: ignore[union-attr]


def test_initial_database_is_marked_and_uses_durable_pragmas(tmp_path: Path) -> None:
    with _ledger(tmp_path) as ledger:
        assert ledger._db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert ledger._db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert ledger._db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert ledger._db.execute("PRAGMA application_id").fetchone()[0] != 0
