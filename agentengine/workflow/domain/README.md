# Workflow domain — object model

Python declarations are the source of truth. Solid arrows indicate typed fields; dashed arrows indicate use, projection, or logical relations through identifiers (not embedded objects).

## Definition and composition

```mermaid
classDiagram
direction TB
class WorkflowDefinition {
    id
    version
    input_model
    output_model
    handler
    retired
}
WorkflowDefinition --> "1" WorkflowQuota : quota
class WorkflowContext {
    input
    workflow_id
    workflow_run_id
    submission_id
    version
}
class StepPort {
    <<Protocol>>
    agent()
    code()
    workflow()
    now()
    sleep()
    wait_for_event()
}
WorkflowDefinition ..> WorkflowContext : handler parameter
WorkflowContext --> StepPort : step
StepPort ..> AgentDefinition : agent()
StepPort ..> WorkflowDefinition : workflow()
StepPort ..> Received : wait_for_event()
StepPort ..> TimedOut : wait_for_event()
```

Source: [contracts.py](contracts.py). AgentDefinition belongs to the [agent domain](../../agent/domain/README.md). Workflows are imperative, with typed input and output and ad hoc sub-workflow definitions.

## Submission, admission and run

```mermaid
classDiagram
direction TB
SubmissionReceipt --> AdmissionSnapshot : admission
SubmissionSnapshot --> AdmissionSnapshot : admission
AdmissionSnapshot ..> WorkflowRunRecord : optional workflow_run_id
WorkflowRunRecord ..> SubmissionSnapshot : submission_id
AdmissionCandidate ..> SubmissionSnapshot : submission_id
AdmissionCandidate ..> AdmissionSnapshot : admission transition
AdmittableWorkflow ..> WorkflowDefinition : projection
WorkflowRunRecord ..> WorkflowDefinition : workflow_id
```

Source: [records.py](records.py). These are plain records, independent of persistence; the transitions are implemented outside the domain. StepRecord and AttemptRecord are [application port objects](../application/ports.py), not domain classes.

## Domain dependencies

```mermaid
flowchart TD
    Workflow[Workflow domain] -->|AgentDefinition and generic types| Agent[Agent domain]
    Agent -->|StrictModel| Kernel[Kernel]
```

The dependency is one-way at domain level. Exceptions, scalar aliases and validation helpers are omitted.
