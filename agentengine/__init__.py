"""Typed Python AgentEngine migration: contracts, durable replay and isolated agents."""

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._exports import *  # noqa: F403

__all__ = [
    "AcpEngine", "AcpEngineConfig",
    "AgentEnvironment", "AgentResources", "EnvironmentFile", "EnvironmentRef", "EnvironmentResolver",
    "HostCatalog", "PrepareCommand", "ResolvedSkill", "SkillRef", "SkillResolver",
    "McpResolver", "McpServerRef", "ResolvedMcpServer",
    "AgentDefinition", "AgentRequest", "AgentTransport", "ContractViolation",
    "ModelDefinition", "AgentQuota", "SecretRef", "StepPort", "StrictModel",
    "WorkflowContext", "WorkflowDefinition", "WorkflowQuota", "invoke_agent",
    "EventWaits", "PendingEventWait", "SignalStatus", "Received", "TimedOut", "EventWait", "ValidatedSignal",
    "AdmittableWorkflow", "AdmissionCandidate", "AdmissionSnapshot", "LedgerError",
    "SubmissionReceipt", "SubmissionSnapshot", "WorkflowLedger", "WorkflowRunRecord",
    "WorkflowStore", "RunJournal", "JournalRefused", "StepRecord", "AttemptRecord",
    "DurableSteps", "StepError", "StepSnapshot", "execute_workflow_run",
    "EngineRuntimeConfig", "WorkflowAgentEngine", "CLIEngine", "EngineConfig",
    "EngineContext", "IsolatedAgentRunner", "SecretResolver", "PodmanBackend",
    "KubernetesBackend", "StartAttempt", "PurgeCounts", "WorkflowRetentionStore",
    "AttemptObservations", "AttemptSessionSnapshot", "AttemptUsage", "ToolCallObservation", "TranscriptEntry", "parse_observations",
    "PriorAttemptOutcomes", "PriorToolCall",
    "WorkflowStepLine", "WorkflowRunLine", "WorkflowRunsReport",
    "build_workflow_runs_report", "render_workflow_runs_html",
    "WorkflowObservation", "WorkflowObserver", "configure_observation_outbox",
    "deliver_observations", "CutoverError", "CutoverReport", "LegacyRunSummary", "preflight_legacy_cutover", "read_legacy_runs",
    "AdoptionGate", "BenchCase", "CaseResult", "Evidence", "Improvement", "ImprovementInput", "ImprovementReport",
    "ProposalInput", "Score", "Trial", "improvement_workflow",
    "SteerCapable", "SteerableBackend", "SteerRefused", "SteeringJournal", "SteerRecord", "WorkflowSteerLine",
]


def __getattr__(name: str) -> object:
    """Load the public names on first access (PEP 562): a submodule import stays light."""
    if name not in __all__:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value: object = getattr(import_module(f"{__name__}._exports"), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Public names listed before their first access, as with eager imports (introspection, `inspect`)."""
    return sorted(set(globals()) | set(__all__))
