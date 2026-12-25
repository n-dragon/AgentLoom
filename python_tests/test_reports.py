"""Read-only reports: results useful to operators without private payloads."""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest

from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.infrastructure.reports import (
    build_workflow_runs_report, render_workflow_runs_html,
)


def test_report_summarizes_attempts_and_never_leaks_secrets(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("<script>alert(9)</script>", {"password": "VERY_SECRET"}, submission_id="e")
        candidate = ledger.due()[0]
        admitted = ledger.resolve(candidate, AdmittableWorkflow(candidate.workflow_id, 90_000))
        assert admitted.workflow_run_id
        run_id = admitted.workflow_run_id
        with ledger._transaction():
            ledger._db.execute(
                "INSERT INTO wf_imperative_runs(run_id,version,failure_reason) "
                "VALUES(?,'1','backend_failed')", (run_id,),
            )
            ledger._db.execute(
                "INSERT INTO wf_imperative_steps "
                "(run_id,step_key,seq,kind,agent_id,input_digest,idempotent,max_attempts,status,"
                "output_json,failure_reason) "
                "VALUES(?,'<img onerror=alert(1)>',0,'agent','credential-bot','hash',0,3,"
                "'failed','{""password"":""VERY_SECRET""}','backend_failed')", (run_id,),
            )
            ledger._db.execute(
                "INSERT INTO wf_imperative_attempts "
                "(id,run_id,step_key,n,status,started_at,ended_at,failure_reason) "
                "VALUES('attempt1',?,'<img onerror=alert(1)>',1,'failed',"
                "'2026-11-17T10:00:00.000Z','2026-11-17T10:00:01.000Z','backend_failed')",
                (run_id,),
            )
            ledger._db.execute("UPDATE wf_runs SET status='failed' WHERE id=?", (run_id,))
    report = build_workflow_runs_report(path)
    assert len(report.runs) == 1
    record = report.runs[0]
    assert record.workflow_id == "<script>alert(9)</script>"
    assert record.status == "failed"
    assert record.failure_reason == "backend_failed"
    assert record.step_counts == {"failed": 1}
    assert record.steps[0].attempts == 1
    assert record.steps[0].failed_attempts == 1
    assert record.steps[0].agent_id == "credential-bot"
    assert record.version == "1"
    assert build_workflow_runs_report(path, status="completed").runs == ()
    assert build_workflow_runs_report(path, status="failed").runs == report.runs
    data = str(report.as_json_data())
    html = render_workflow_runs_html(report)
    assert "VERY_SECRET" not in data and "VERY_SECRET" not in html
    assert "<script>" not in html and "<img" not in html
    assert "&lt;script&gt;" in html and "&lt;img" in html


def test_report_not_create_db_and_reject_ts_storage(tmp_path: Path) -> None:
    path = tmp_path / "missing.sqlite"
    with pytest.raises(ValueError, match="workflow_database_missing"):
        build_workflow_runs_report(path)
    assert not path.exists()
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE wf_runs(id TEXT)")
    with pytest.raises(ValueError, match="workflow_python_database_required"):
        build_workflow_runs_report(path)
    with pytest.raises(ValueError, match="workflow_report_limit_invalid"):
        build_workflow_runs_report(path, limit=0)


def test_report_read_only_during_active_writer(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("w", {"private": "123"})
        with ledger._transaction():
            report = build_workflow_runs_report(path)
            assert report.runs == ()
        assert build_workflow_runs_report(path).runs == ()


def test_report_reads_run_and_children_from_same_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "ledger.sqlite"
    connect = sqlite3.connect
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("w", {})
        candidate, = ledger.due()
        run_id = ledger.resolve(candidate, AdmittableWorkflow("w", 90_000)).workflow_run_id
        assert run_id is not None

        committed = False

        class Reader(sqlite3.Connection):
            def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
                nonlocal committed
                if "FROM wf_imperative_steps" in sql and not committed:
                    with ledger._transaction():
                        ledger._db.execute(
                            "INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,'1')",
                            (run_id,),
                        )
                        ledger._db.execute(
                            "INSERT INTO wf_imperative_steps "
                            "(run_id,step_key,seq,kind,input_digest,idempotent,max_attempts,status) "
                            "VALUES(?,'work',0,'code','digest',1,1,'completed')", (run_id,),
                        )
                        ledger._db.execute(
                            "INSERT INTO wf_imperative_attempts "
                            "(id,run_id,step_key,n,status,started_at,ended_at) "
                            "VALUES('attempt',?,'work',1,'committed',"
                            "'2026-11-19T12:00:00.000Z','2026-11-19T12:00:01.000Z')", (run_id,),
                        )
                        ledger._db.execute("UPDATE wf_runs SET status='completed' WHERE id=?", (run_id,))
                    committed = True
                return super().execute(sql, parameters)

        def connect_reader(database: str, *, uri: bool) -> sqlite3.Connection:
            return connect(database, uri=uri, factory=Reader)

        with monkeypatch.context() as scope:
            scope.setattr(sqlite3, "connect", connect_reader)
            row, = build_workflow_runs_report(path).runs
        assert committed
        assert (row.status, row.version, row.steps) == ("queued", None, ())
        row, = build_workflow_runs_report(path).runs
        assert (row.status, row.version) == ("completed", "1")
        step, = row.steps
        assert (step.status, step.attempts) == ("completed", 1)


def test_report_hides_the_submission_of_a_run_not_admitted_from_a_direct_submission(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as ledger:
        scope, key, workflow = '["legacy-event-v1","w"]', '"e1"', '"w"'
        with ledger._transaction():
            ledger._db.execute(
                "INSERT INTO wf_submissions VALUES(?,?,1,?,'{}','[\"w\"]','2026-11-01T00:00:00.000Z')",
                (scope, key, "0" * 64),
            )
            ledger._db.execute("INSERT INTO wf_submission_admissions VALUES(?,?,?,'pending',0)", (scope, key, workflow))
            ledger._db.execute(
                "INSERT INTO wf_runs VALUES('r1',?,?,?,'completed','2026-11-01T00:00:00.000Z',"
                "'2026-11-01T01:00:00.000Z')", (scope, key, workflow),
            )
    row, = build_workflow_runs_report(path).runs
    assert (row.workflow_run_id, row.workflow_id, row.submission_id) == ("r1", "w", None)


def test_report_does_not_attach_a_direct_submission_that_only_shares_the_identifier(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("w", {}, submission_id="e1")
        scope, key, workflow = '["legacy-event-v1","w"]', '"e1"', '"w"'
        with ledger._transaction():
            ledger._db.execute(
                "INSERT INTO wf_submissions VALUES(?,?,1,?,'{}','[\"w\"]','2026-11-01T00:00:00.000Z')",
                (scope, key, "0" * 64),
            )
            ledger._db.execute("INSERT INTO wf_submission_admissions VALUES(?,?,?,'pending',0)", (scope, key, workflow))
            ledger._db.execute(
                "INSERT INTO wf_runs VALUES('r1',?,?,?,'completed','2026-11-01T00:00:00.000Z',"
                "'2026-11-01T01:00:00.000Z')", (scope, key, workflow),
            )
    row, = build_workflow_runs_report(path).runs
    assert (row.workflow_run_id, row.submission_id) == ("r1", None)


def test_snapshot_reopens_the_same_file_after_a_directory_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    with WorkflowLedger("ledger.sqlite") as ledger:
        ledger.record_submission("w", {})
        monkeypatch.chdir(tmp_path.parent)
        with ledger.read_snapshot() as view:
            assert len(view.due()) == 1
