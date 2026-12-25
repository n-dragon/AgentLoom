"""Durable records of submissions, admissions and runs (Retirer les triggers du cœur infraAgent, Workflows V1 — contrat complet, orchestrateur DAG agent/code et critères de livraison): plain values, no storage."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

AdmissionStatus = Literal["pending", "retrying", "admitted", "failed", "skipped"]
RunStatus = Literal[
    "queued", "running", "waiting", "completed", "failed", "cancelled", "timed_out", "indeterminate"
]


@dataclass(frozen=True, slots=True)
class AdmissionSnapshot:
    workflow_id: str
    status: AdmissionStatus
    attempts: int
    workflow_run_id: str | None = None
    next_retry_at: str | None = None
    failure_reason: str | None = None


@dataclass(frozen=True, slots=True)
class AdmissionCandidate:
    workflow_id: str
    submission_id: str
    status: Literal["pending", "retrying"]
    attempts: int
    next_retry_at: str | None = None


@dataclass(frozen=True, slots=True)
class AdmittableWorkflow:
    """Only the definition fields needed during admission; no handler execution."""

    id: str
    run_timeout_ms: int


@dataclass(frozen=True, slots=True)
class SubmissionReceipt:
    workflow_id: str
    submission_id: str
    admission: AdmissionSnapshot


@dataclass(frozen=True, slots=True)
class SubmissionSnapshot:
    workflow_id: str
    submission_id: str
    admission: AdmissionSnapshot
    created_at: str
    input_state: Literal["available", "purged"]
    input: object = None


@dataclass(frozen=True, slots=True)
class WorkflowRunRecord:
    id: str
    workflow_id: str
    submission_id: str
    status: RunStatus
    created_at: str
    deadline_at: str
    failure_reason: str | None = None


@dataclass(frozen=True, slots=True)
class PurgeCounts:
    submissions_purged: int
    outputs_purged: int


ObservationType = Literal["admission", "run", "step", "attempt"]


@dataclass(frozen=True, slots=True)
class WorkflowObservation:
    seq: int
    at: str
    type: ObservationType
    workflow_id: str
    submission_id: str
    status: str
    workflow_run_id: str | None = None
    version: str | None = None
    step_key: str | None = None
    kind: str | None = None
    agent_id: str | None = None
    attempt_id: str | None = None
    failure_reason: str | None = None
