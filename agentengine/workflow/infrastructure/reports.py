"""Read-only, payload-free operator report of imperative workflow runs (UI opérateur — liste des derniers workflows exécutés (runs / étapes / échecs)).

Never performs writes or includes input, output, secrets, observations or
provider diagnostics. The report can be rendered as JSON or standalone HTML.
"""
from __future__ import annotations

import html
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, cast

from ...agent.domain.contracts import AttemptDiagnostic
from .persistence import PYTHON_DATABASE_ID, parse_identity, submission_scope
from .timestamps import parse_timestamp as _parse_timestamp

DEFAULT_RUNS_LIMIT = 20
MAX_RUNS_LIMIT = 500
_TERMINAL = frozenset(("completed", "failed", "cancelled", "timed_out", "indeterminate"))


@dataclass(frozen=True, slots=True)
class WorkflowStepLine:
    key: str
    kind: str
    status: str
    attempts: int
    failed_attempts: int
    agent_id: str | None = None
    failure_reason: str | None = None
    attempt_diagnostics: tuple[AttemptDiagnostic, ...] = ()


@dataclass(frozen=True, slots=True)
class WorkflowRunLine:
    workflow_run_id: str
    workflow_id: str
    submission_id: str | None
    status: str
    created_at: str
    deadline_at: str
    version: str | None
    ended_at: str | None
    duration_ms: int | None
    failure_reason: str | None
    step_counts: dict[str, int]
    steps: tuple[WorkflowStepLine, ...]
    kind: Literal["imperative"] = "imperative"


@dataclass(frozen=True, slots=True)
class WorkflowRunsReport:
    limit: int
    status: str | None
    runs: tuple[WorkflowRunLine, ...]

    def as_json_data(self) -> dict[str, object]:
        return cast(dict[str, object], asdict(self))


def _seconds_between(start: str, end: str) -> int | None:
    try:
        first, last = _parse_timestamp(start), _parse_timestamp(end)
        return max(0, int((last - first).total_seconds() * 1_000))
    except ValueError:
        return None


def build_workflow_runs_report(
    path: str | Path, *, limit: int = DEFAULT_RUNS_LIMIT, status: str | None = None,
) -> WorkflowRunsReport:
    """Query only an AGPY database in SQLite read-only mode, no side effects."""
    if type(limit) is not int or not 1 <= limit <= MAX_RUNS_LIMIT:
        raise ValueError("workflow_report_limit_invalid")
    file = Path(path)
    if not file.is_file():
        raise ValueError("workflow_database_missing")
    db = sqlite3.connect(file.resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        if db.execute("PRAGMA application_id").fetchone()[0] != PYTHON_DATABASE_ID:
            raise ValueError("workflow_python_database_required")
        with db:
            db.execute("BEGIN")  # Pin one snapshot for all SELECTs, including child rows.
            attempt_columns = {
                column["name"] for column in db.execute("PRAGMA table_info(wf_imperative_attempts)")
            }
            rows = db.execute(
                """SELECT r.id, r.workflow_key, r.submission_key, r.submission_scope,
                          r.status, r.created_at, r.deadline_at,
                          i.version, i.failure_reason
                   FROM wf_runs r LEFT JOIN wf_imperative_runs i ON i.run_id=r.id
                   WHERE (? IS NULL OR r.status=?)
                   ORDER BY r.created_at DESC, r.id DESC LIMIT ?""",
                (status, status, limit),
            ).fetchall()
            lines: list[WorkflowRunLine] = []
            for row in rows:
                workflow_id = parse_identity(cast(str, row["workflow_key"]))
                submission_id = (
                    parse_identity(cast(str, row["submission_key"]))
                    if row["submission_scope"] == submission_scope(workflow_id) else None
                )
                run_id = cast(str, row["id"])
                steps = db.execute(
                    """SELECT s.step_key, s.kind, s.agent_id, s.status, s.failure_reason,
                          COUNT(a.id) AS attempts,
                          COALESCE(SUM(CASE WHEN a.status IN ('failed','unknown')
                                            THEN 1 ELSE 0 END),0) AS failed_attempts,
                          MAX(a.ended_at) AS ended_at
                       FROM wf_imperative_steps s
                       LEFT JOIN wf_imperative_attempts a
                           ON a.run_id=s.run_id AND a.step_key=s.step_key
                       WHERE s.run_id=?
                       GROUP BY s.run_id,s.step_key
                       ORDER BY s.seq""", (run_id,),
                ).fetchall()
                diagnostics: dict[str, list[AttemptDiagnostic]] = {}
                if "technical_exit_code" in attempt_columns:
                    models = "model_id,model_fallback" if "model_id" in attempt_columns else (
                        "NULL AS model_id,NULL AS model_fallback"
                    )
                    for attempt in db.execute(
                        f"SELECT step_key,{models},technical_exit_code,failure_reason "
                        "FROM wf_imperative_attempts WHERE run_id=? ORDER BY n",
                        (run_id,),
                    ):
                        diagnostics.setdefault(attempt["step_key"], []).append(AttemptDiagnostic(
                            attempt["model_id"],
                            bool(attempt["model_fallback"]) if attempt["model_fallback"] is not None else None,
                            attempt["technical_exit_code"],
                            attempt["failure_reason"],
                        ))
                step_lines: list[WorkflowStepLine] = []
                counts: dict[str, int] = {}
                endings: list[str] = []
                reason = cast(str | None, row["failure_reason"])
                for item in steps:
                    step_status = cast(str, item["status"])
                    counts[step_status] = counts.get(step_status, 0) + 1
                    step_reason = cast(str | None, item["failure_reason"])
                    if reason is None and step_reason is not None and step_status != "completed":
                        reason = step_reason
                    ended_at = cast(str | None, item["ended_at"])
                    if ended_at is not None:
                        endings.append(ended_at)
                    step_lines.append(WorkflowStepLine(
                        key=cast(str, item["step_key"]),
                        kind=cast(str, item["kind"]),
                        status=step_status,
                        attempts=cast(int, item["attempts"]),
                        failed_attempts=cast(int, item["failed_attempts"]),
                        agent_id=cast(str | None, item["agent_id"]),
                        failure_reason=step_reason,
                        attempt_diagnostics=tuple(diagnostics.get(item["step_key"], ())),
                    ))
                ended = max(endings) if endings and row["status"] in _TERMINAL else None
                lines.append(WorkflowRunLine(
                    workflow_run_id=run_id,
                    workflow_id=workflow_id,
                    submission_id=submission_id,
                    status=cast(str, row["status"]),
                    created_at=cast(str, row["created_at"]),
                    deadline_at=cast(str, row["deadline_at"]),
                    version=cast(str | None, row["version"]),
                    ended_at=ended,
                    duration_ms=_seconds_between(cast(str, row["created_at"]), ended)
                    if ended is not None else None,
                    failure_reason=reason if row["status"] != "completed" else None,
                    step_counts=counts,
                    steps=tuple(step_lines),
                ))
            return WorkflowRunsReport(limit=limit, status=status, runs=tuple(lines))
    finally:
        db.close()


def render_workflow_runs_html(report: WorkflowRunsReport) -> str:
    """Self-contained HTML, escaped even for attacker-controlled identifiers."""
    def esc(raw: object) -> str:
        return html.escape(str(raw), quote=True)

    rows: list[str] = []
    for run in report.runs:
        step_rows = "".join(
            "<tr><td>" + esc(step.key) + "</td><td>" + esc(step.kind)
            + "</td><td>" + esc(step.status) + "</td><td>"
            + esc(step.failure_reason or "") + "</td><td>" + str(step.attempts)
            + "</td><td>" + "<br>".join(
                esc(" ".join(filter(None, (
                    attempt.model_id, "(fallback)" if attempt.model_fallback else "",
                    f"code {attempt.technical_exit_code}" if attempt.technical_exit_code is not None else "",
                    attempt.failure_reason or "",
                ))))
                for attempt in step.attempt_diagnostics
            ) + "</td></tr>"
            for step in run.steps
        )
        rows.append(
            "<tr><td>" + esc(run.created_at) + "</td><td>" + esc(run.workflow_id)
            + "</td><td>" + esc(run.version or "") + "</td><td>" + esc(run.status)
            + "</td><td>" + esc(run.failure_reason or "") + "</td><td>"
            + "<details><summary>" + str(len(run.steps)) + " steps</summary>"
            + "<table><tr><th>Key</th><th>Kind</th><th>Status</th>"
            + "<th>Reason</th><th>Attempts</th><th>Model and code</th></tr>" + step_rows + "</table></details>"
            + "<small>" + esc(run.workflow_run_id) + "</small></td></tr>"
        )
    return (
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">"
        "<title>AgentEngine runs</title><style>"
        "body{font:14px system-ui;margin:24px}"
        "table{border-collapse:collapse;width:100%}"
        "th,td{border-bottom:1px solid #ddd;padding:6px;text-align:left}"
        "</style></head><body><h1>AgentEngine runs</h1><p>"
        + str(len(report.runs)) + " runs; limit " + str(report.limit)
        + "</p><table><tr><th>Created</th><th>Workflow</th><th>Version</th>"
        "<th>Status</th><th>Failure</th><th>Steps</th></tr>"
        + "".join(rows) + "</table></body></html>"
    )
