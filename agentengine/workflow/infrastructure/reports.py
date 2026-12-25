"""Read-only, payload-free operator report of imperative workflow runs (UI opérateur — liste des derniers workflows exécutés (runs / étapes / échecs)), over the `WorkflowStore` port.

Never performs writes or includes input, output, secrets, observations (only
their tool call counts, Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise) or provider diagnostics. The report can be rendered as JSON or standalone HTML.
Steering messages (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)) are listed by status; their text only on explicit
request (`include_steer_messages=True`), and never once purged by retention.
"""
from __future__ import annotations

import html
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, cast

from ...agent.domain.contracts import AttemptDiagnostic
from ...agent.domain.observations import MAX_PRIOR_TOOL_CALLS, AttemptUsage, stored_observations
from ..application.ports import SteeringJournal, WorkflowStore
from ..application.runtime import prior_attempt_outcomes
from ..domain.records import WorkflowRunRecord
from .persistence import WorkflowLedger
from .timestamps import parse_timestamp as _parse_timestamp

DEFAULT_RUNS_LIMIT = 20
MAX_RUNS_LIMIT = 500
_TERMINAL = frozenset(("completed", "failed", "cancelled", "timed_out", "indeterminate"))


@dataclass(frozen=True, slots=True)
class WorkflowSteerLine:
    """One steering message sent to an attempt of the step (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn))."""

    seq: int
    attempt_id: str
    status: str
    requested_at: str
    settled_at: str | None = None
    reason: str | None = None
    # Only with `include_steer_messages=True`; None once purged by retention.
    message: str | None = None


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
    # Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise: tool calls observed in the step's own attempts, and those its attempts
    # inherited from the previous failed attempt (counted before the transmission cap).
    tool_calls: int = 0
    inherited_tool_calls: int = 0
    steers: tuple[WorkflowSteerLine, ...] = ()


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
    # What the run's attempts reported, summed; None: no attempt reported any.
    usage: AttemptUsage | None = None


@dataclass(frozen=True, slots=True)
class WorkflowRunsReport:
    limit: int
    status: str | None
    runs: tuple[WorkflowRunLine, ...]

    def as_json_data(self) -> dict[str, object]:
        data: dict[str, Any] = asdict(self)
        for run, line in zip(data["runs"], self.runs):
            run["usage"] = line.usage.model_dump() if line.usage is not None else None
        return cast(dict[str, object], data)


def _seconds_between(start: str, end: str) -> int | None:
    try:
        first, last = _parse_timestamp(start), _parse_timestamp(end)
        return max(0, int((last - first).total_seconds() * 1_000))
    except ValueError:
        return None


def _add_usage(total: AttemptUsage | None, item: AttemptUsage | None) -> AttemptUsage | None:
    if item is None:
        return total
    if total is None:
        return item

    def plus(a: int | float | None, b: int | float | None) -> int | float | None:
        return b if a is None else a if b is None else a + b
    return AttemptUsage(
        input_tokens=cast(int | None, plus(total.input_tokens, item.input_tokens)),
        output_tokens=cast(int | None, plus(total.output_tokens, item.output_tokens)),
        cost_usd=plus(total.cost_usd, item.cost_usd),
    )


def build_workflow_runs_report(
    path: WorkflowStore | str | Path, *, limit: int = DEFAULT_RUNS_LIMIT, status: str | None = None,
    include_steer_messages: bool = False,
) -> WorkflowRunsReport:
    """Read the runs of a store, or of a SQLite ledger file opened read-only, from one snapshot.

    `path` keeps its v9 name so that keyword callers do not break; it also takes any `WorkflowStore`.
    `include_steer_messages` adds the text of the steering messages (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)), which
    is a payload: off by default."""
    if type(limit) is not int or not 1 <= limit <= MAX_RUNS_LIMIT:
        raise ValueError("workflow_report_limit_invalid")
    if isinstance(path, (str, Path)):
        ledger = WorkflowLedger.read_only(path)
        try:
            return build_workflow_runs_report(
                ledger, limit=limit, status=status, include_steer_messages=include_steer_messages,
            )
        finally:
            ledger.close()
    with path.read_snapshot() as view:
        return WorkflowRunsReport(
            limit=limit, status=status, runs=tuple(
                _run_line(view, run, include_steer_messages) for run in view.runs(limit, status)
            ),
        )


def _direct_submission(store: WorkflowStore, run: WorkflowRunRecord) -> str | None:
    """The submission of `run` when it was admitted from a direct submission; None for older rows."""
    submission = store.get_submission(run.workflow_id, run.submission_id)
    attached = submission is not None and submission.admission.workflow_run_id == run.id
    return run.submission_id if attached else None


def _run_line(store: WorkflowStore, run: WorkflowRunRecord, include_steer_messages: bool) -> WorkflowRunLine:
    journal = store.journal(run.id)
    steering = journal if isinstance(journal, SteeringJournal) else None
    pinned = journal.pinned_version()
    usage: AttemptUsage | None = None
    for item in journal.usage():
        usage = _add_usage(usage, item)
    step_lines: list[WorkflowStepLine] = []
    counts: dict[str, int] = {}
    endings: list[str] = []
    reason = run.failure_reason
    for step in journal.steps():
        attempts = journal.attempts(step.key)
        counts[step.status] = counts.get(step.status, 0) + 1
        if reason is None and step.failure_reason is not None and step.status != "completed":
            reason = step.failure_reason
        endings.extend(attempt.ended_at for attempt in attempts if attempt.ended_at is not None)
        inherited = (prior_attempt_outcomes(attempts, attempt.id, max_calls=MAX_PRIOR_TOOL_CALLS) for attempt in attempts)
        steers = tuple(
            WorkflowSteerLine(
                seq=steer.seq, attempt_id=steer.attempt_id, status=steer.status,
                requested_at=steer.requested_at, settled_at=steer.settled_at, reason=steer.reason,
                message=steer.message if include_steer_messages else None,
            )
            for attempt in attempts for steer in (steering.steers(attempt.id) if steering is not None else ())
        )
        step_lines.append(WorkflowStepLine(
            key=step.key, kind=step.kind, status=step.status, attempts=len(attempts),
            failed_attempts=sum(attempt.status in ("failed", "unknown") for attempt in attempts),
            agent_id=step.agent_id, failure_reason=step.failure_reason,
            attempt_diagnostics=tuple(AttemptDiagnostic(
                attempt.model_id, attempt.model_fallback, attempt.technical_exit_code, attempt.failure_reason,
            ) for attempt in attempts),
            tool_calls=sum(
                len(stored_observations(attempt.observations_json).tool_calls)
                for attempt in attempts if attempt.observations_json is not None
            ),
            inherited_tool_calls=sum(len(prior.tool_calls) for prior in inherited if prior is not None),
            steers=tuple(sorted(steers, key=lambda line: line.seq)),
        ))
    ended = max(endings) if endings and run.status in _TERMINAL else None
    return WorkflowRunLine(
        workflow_run_id=run.id, workflow_id=run.workflow_id,
        submission_id=_direct_submission(store, run),
        status=run.status, created_at=run.created_at, deadline_at=run.deadline_at,
        version=pinned[0] if pinned is not None else None, ended_at=ended,
        duration_ms=_seconds_between(run.created_at, ended) if ended is not None else None,
        failure_reason=reason if run.status != "completed" else None,
        step_counts=counts, steps=tuple(step_lines), usage=usage,
    )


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
            + "</td><td>" + str(step.tool_calls) + "</td><td>" + str(step.inherited_tool_calls)
            + "</td><td>" + "<br>".join(
                esc(" ".join(filter(None, (
                    attempt.model_id, "(fallback)" if attempt.model_fallback else "",
                    f"code {attempt.technical_exit_code}" if attempt.technical_exit_code is not None else "",
                    attempt.failure_reason or "",
                ))))
                for attempt in step.attempt_diagnostics
            ) + "</td><td>" + "<br>".join(
                esc(" ".join(filter(None, (f"#{steer.seq}", steer.status, steer.reason or ""))))
                + (" <q>" + esc(steer.message) + "</q>" if steer.message is not None else "")
                for steer in step.steers
            ) + "</td></tr>"
            for step in run.steps
        )
        rows.append(
            "<tr><td>" + esc(run.created_at) + "</td><td>" + esc(run.workflow_id)
            + "</td><td>" + esc(run.version or "") + "</td><td>" + esc(run.status)
            + "</td><td>" + esc(run.failure_reason or "") + "</td><td>"
            + "<details><summary>" + str(len(run.steps)) + " steps</summary>"
            + "<table><tr><th>Key</th><th>Kind</th><th>Status</th>"
            + "<th>Reason</th><th>Attempts</th><th>Tool calls</th><th>Inherited calls</th>"
            + "<th>Model and code</th><th>Steering</th></tr>" + step_rows + "</table></details>"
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
