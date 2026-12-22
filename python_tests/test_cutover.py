"""Conservative read-only legacy cutover audit fixtures.

No test writes a source through the preflight path; fixtures represent an
offline, checkpointed legacy TS/Bun SQLite copy.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from agentengine.workflow.infrastructure.cutover import CutoverError, preflight_legacy_cutover, read_legacy_runs
from agentengine.workflow.infrastructure.persistence import WorkflowLedger


def _legacy(
    path: Path, *, run_status: str = "completed",
    attempt_status: str = "committed", admission_status: str = "admitted",
    with_imperative: bool = True,
) -> None:
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE wf_submission_meta(schema_version INTEGER);
            INSERT INTO wf_submission_meta VALUES(2);
            CREATE TABLE wf_submissions(
                submission_scope TEXT, submission_key TEXT, payload_json TEXT
            );
            CREATE TABLE wf_submission_admissions(
                submission_scope TEXT, submission_key TEXT, workflow_key TEXT
            );
            CREATE TABLE wf_admission_progress(
                submission_scope TEXT, submission_key TEXT, workflow_key TEXT,
                status TEXT
            );
            CREATE TABLE wf_runs(id TEXT, status TEXT, created_at TEXT, deadline_at TEXT);
            INSERT INTO wf_submissions VALUES('scope','sub','secret-sensitive-prompt');
            INSERT INTO wf_submission_admissions VALUES('scope','sub','workflow');
            INSERT INTO wf_runs VALUES('r','completed','2026-10-01T12:00:00.000Z','2026-10-02T12:00:00.000Z');
        """)
        db.execute("UPDATE wf_runs SET status=?", (run_status,))
        if admission_status != "missing":
            db.execute(
                "INSERT INTO wf_admission_progress VALUES('scope','sub','workflow',?)",
                (admission_status,),
            )
        if with_imperative:
            db.executescript("""
                CREATE TABLE wf_imperative_runs(run_id TEXT, version TEXT);
                CREATE TABLE wf_imperative_steps(
                    run_id TEXT, step_key TEXT, status TEXT
                );
                CREATE TABLE wf_imperative_attempts(
                    id TEXT, run_id TEXT, status TEXT
                );
                INSERT INTO wf_imperative_runs VALUES('r','1');
                INSERT INTO wf_imperative_steps VALUES('r','step','completed');
                INSERT INTO wf_imperative_attempts VALUES('a','r','committed');
            """)
            db.execute(
                "UPDATE wf_imperative_attempts SET status=?", (attempt_status,),
            )


def test_clean_snapshot_is_review_candidate_not_automatic_cutover(tmp_path: Path) -> None:
    source = tmp_path / "legacy.db"
    _legacy(source)
    report = preflight_legacy_cutover(source)
    assert report.state == "drain_candidate"
    assert report.blockers == ()
    assert report.legacy_counts["submissions"] == 1
    assert report.legacy_counts["runs"] == 1
    assert report.requires_history_migration
    assert not report.cutover_complete
    assert not report.quiescence_proven
    assert report.reads_only
    assert "secret-sensitive-prompt" not in str(report.as_json_data())
    assert not Path(str(source) + "-wal").exists()
    assert not Path(str(source) + "-shm").exists()


@pytest.mark.parametrize(
    ("run_status", "attempt_status", "admission_status", "blocker"),
    [
        ("running", "committed", "admitted", "active_runs"),
        ("queued", "committed", "admitted", "active_runs"),
        ("completed", "running", "admitted", "active_attempts"),
        ("indeterminate", "unknown", "admitted", "unknown_attempts"),
        ("completed", "committed", "retrying", "unresolved_admissions"),
        ("completed", "committed", "missing", "unresolved_admissions"),
        ("suspicious", "committed", "admitted", "unexpected_run_status"),
    ],
)
def test_active_and_ambiguous_legacy_state_blocks(
    tmp_path: Path, run_status: str, attempt_status: str,
    admission_status: str, blocker: str,
) -> None:
    source = tmp_path / "ts.sqlite"
    _legacy(
        source, run_status=run_status, attempt_status=attempt_status,
        admission_status=admission_status,
    )
    report = preflight_legacy_cutover(source)
    assert report.state == "blocked"
    assert blocker in report.blockers
    assert not report.cutover_complete


def test_no_side_effects_when_path_is_missing_or_not_checkpointed(tmp_path: Path) -> None:
    source = tmp_path / "missing.db"
    with pytest.raises(CutoverError, match="snapshot_missing_or_symlink"):
        preflight_legacy_cutover(source)
    assert not source.exists()
    source = tmp_path / "legacy.db"
    _legacy(source)
    sidecar = Path(str(source) + "-wal")
    sidecar.write_bytes(b"legacy uncheckpointed WAL")
    with pytest.raises(CutoverError, match="snapshot_not_checkpointed"):
        preflight_legacy_cutover(source)
    assert sidecar.read_bytes() == b"legacy uncheckpointed WAL"


@pytest.mark.parametrize("suffix", ["-wal", "-shm", "-journal"])
def test_cutover_refuses_dangling_snapshot_sidecars(tmp_path: Path, suffix: str) -> None:
    # PY-CUTOVER-SIDECAR-ENTRY
    source = tmp_path / "legacy.db"
    _legacy(source)
    target = tmp_path / "python.db"
    with WorkflowLedger(target):
        pass

    before = {path.name: path.read_bytes() for path in (source, target)}
    missing = Path("missing")
    source_sidecar = source.with_name(source.name + suffix)
    target_sidecar = target.with_name(target.name + suffix)
    source_sidecar.symlink_to(missing)
    target_sidecar.symlink_to(missing)

    with pytest.raises(CutoverError, match="^snapshot_not_checkpointed$"):
        preflight_legacy_cutover(source)
    with pytest.raises(CutoverError, match="^snapshot_not_checkpointed$"):
        read_legacy_runs(source)
    assert source_sidecar.readlink() == missing

    source_sidecar.unlink()
    report = preflight_legacy_cutover(source, target)
    assert report.state == "blocked"
    assert report.python_target == "invalid"
    assert "python_target_invalid" in report.blockers
    assert {path.name: path.read_bytes() for path in (source, target)} == before
    assert target_sidecar.readlink() == missing
    assert {p.name for p in tmp_path.iterdir()} == {*before, target_sidecar.name}


def test_python_file_refused_as_legacy_source(tmp_path: Path) -> None:
    source = tmp_path / "python.db"
    with WorkflowLedger(source):
        pass
    with pytest.raises(CutoverError, match="legacy_python_database_refused"):
        preflight_legacy_cutover(source)


def test_unrelated_sqlite_schema_fails_closed(tmp_path: Path) -> None:
    source = tmp_path / "unrelated.db"
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE secrets(token TEXT)")
        db.execute("INSERT INTO secrets VALUES('password')")
    with pytest.raises(CutoverError, match="legacy_schema_unrecognized"):
        preflight_legacy_cutover(source)


def test_corrupt_file_fails_without_repair(tmp_path: Path) -> None:
    source = tmp_path / "corrupt.db"
    source.write_bytes(b"not SQLite")
    with pytest.raises(CutoverError, match="snapshot_unreadable"):
        preflight_legacy_cutover(source)
    assert source.read_bytes() == b"not SQLite"


def test_target_python_db_must_be_empty_and_distinct(tmp_path: Path) -> None:
    source = tmp_path / "legacy.db"
    _legacy(source)
    target = tmp_path / "python.db"
    assert preflight_legacy_cutover(source, target).python_target == "not_created"
    with WorkflowLedger(target) as ledger:
        assert preflight_legacy_cutover(source, target).python_target == "invalid"
        ledger.record_submission("wf", {"x": 1})
    report = preflight_legacy_cutover(source, target)
    assert report.python_target == "nonempty"
    assert "python_target_nonempty" in report.blockers
    assert report.state == "blocked"
    with pytest.raises(CutoverError, match="source_target_identity_conflict"):
        preflight_legacy_cutover(source, source)


@pytest.mark.parametrize("suffix", ["-wal", "-shm", "-journal"])
def test_cutover_refuses_auxiliary_files_without_target_database(
    tmp_path: Path, suffix: str,
) -> None:
    # PY-CUTOVER-ORPHAN-SIDECAR
    source = tmp_path / "legacy.db"
    _legacy(source)
    target = tmp_path / "python.db"
    auxiliary = target.with_name(target.name + suffix)
    auxiliary.write_bytes(b"previous SQLite state")
    before = source.read_bytes()

    report = preflight_legacy_cutover(source, target)
    assert report.state == "blocked"
    assert report.python_target == "invalid"
    assert "python_target_invalid" in report.blockers
    assert not target.exists()
    assert auxiliary.read_bytes() == b"previous SQLite state"
    assert source.read_bytes() == before
    assert {p.name for p in tmp_path.iterdir()} == {source.name, auxiliary.name}


def test_empty_python_target_is_compatible_without_migrating_history(tmp_path: Path) -> None:
    source = tmp_path / "legacy.db"
    target = tmp_path / "python.db"
    _legacy(source)
    with WorkflowLedger(target):
        pass
    report = preflight_legacy_cutover(source, target)
    assert report.python_target == "empty"
    assert report.state == "drain_candidate"
    assert report.requires_history_migration


@pytest.mark.parametrize("missing_table", ["wf_payload_retention", "wf_admission_progress"])
def test_preflight_rejects_an_incomplete_python_target(
    tmp_path: Path, missing_table: str,
) -> None:
    # PY-CUTOVER-TARGET-SCHEMA
    source = tmp_path / "legacy.db"
    target = tmp_path / "python.db"
    _legacy(source)
    with WorkflowLedger(target):
        pass
    db = sqlite3.connect(target)
    try:
        db.execute(f'DROP TABLE "{missing_table}"')
    finally:
        db.close()

    before = target.read_bytes()
    files = set(tmp_path.iterdir())
    report = preflight_legacy_cutover(source, target)
    assert report.python_target == "invalid"
    assert report.state == "blocked"
    assert "python_target_invalid" in report.blockers
    assert target.read_bytes() == before
    assert set(tmp_path.iterdir()) == files


def test_historical_runs_and_attempts_block_even_without_imperative(tmp_path: Path) -> None:
    source = tmp_path / "legacy.db"
    _legacy(source, with_imperative=False)
    with sqlite3.connect(source) as db:
        db.executescript("""
            CREATE TABLE v1_runs(status TEXT);
            CREATE TABLE v1_attempts(status TEXT);
            CREATE TABLE wf_node_attempts(status TEXT);
            INSERT INTO v1_runs VALUES('running');
            INSERT INTO v1_attempts VALUES('pending');
            INSERT INTO wf_node_attempts VALUES('running');
        """)
    report = preflight_legacy_cutover(source)
    assert report.state == "blocked"
    for key in ("legacy_v1_runs", "legacy_v1_attempts", "legacy_dag_attempts"):
        assert key in report.blockers


def test_symlinked_source_refused(tmp_path: Path) -> None:
    real = tmp_path / "legacy.db"
    _legacy(real)
    alias = tmp_path / "alias.db"
    alias.symlink_to(real)
    with pytest.raises(CutoverError, match="snapshot_missing_or_symlink"):
        preflight_legacy_cutover(alias)


def test_cli_readonly_preflight_exit_codes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    import sys
    from agentengine.cli import main

    source = tmp_path / "ts.db"
    _legacy(source)
    monkeypatch.setattr(sys, "argv", ["agentengine", "cutover-check", str(source)])
    assert main() == 0
    clean = json.loads(capsys.readouterr().out)
    assert clean["state"] == "drain_candidate"
    assert not clean["cutover_complete"]
    with sqlite3.connect(source) as db:
        db.execute("UPDATE wf_runs SET status='running'")
    assert main() == 3
    blocked = json.loads(capsys.readouterr().out)
    assert "active_runs" in blocked["blockers"]
    monkeypatch.setattr(
        sys, "argv",
        ["agentengine", "cutover-check", str(tmp_path / "missing.db")],
    )
    assert main() == 2
    assert "snapshot_missing_or_symlink" in capsys.readouterr().err
    assert not (tmp_path / "missing.db").exists()



def test_legacy_history_is_readonly_without_payloads(tmp_path: Path) -> None:
    from agentengine.workflow.infrastructure.cutover import read_legacy_runs

    source = tmp_path / "legacy.db"
    _legacy(source)
    rows = read_legacy_runs(source)
    assert len(rows) == 1
    assert rows[0].run_id == "r"
    assert rows[0].status == "completed"
    assert rows[0].created_at == "2026-10-01T12:00:00.000Z"
    assert rows[0].version == "1"
    assert "secret-sensitive-prompt" not in str(rows)
    assert not Path(str(source) + "-wal").exists()
    assert not Path(str(source) + "-shm").exists()


def test_legacy_history_rejects_uncheckpointed_wal(
    tmp_path: Path,
) -> None:
    from agentengine.workflow.infrastructure.cutover import read_legacy_runs

    source = tmp_path / "legacy.db"
    _legacy(source)
    Path(str(source) + "-wal").write_bytes(b"pending")
    with pytest.raises(CutoverError, match="snapshot_not_checkpointed"):
        read_legacy_runs(source)
