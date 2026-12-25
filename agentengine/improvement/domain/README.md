# Improvement domain — object model

Python declarations are the source of truth. Solid arrows indicate typed fields; dashed arrows indicate use.

```mermaid
classDiagram
direction TB
class Improvement {
    id
    version
    candidate_model
    case_model
}
Improvement --> "1" WorkflowQuota : quota
Improvement --> "1" AdoptionGate : gate
Improvement --> "1" WorkflowDefinition : propose
Improvement --> "1" WorkflowDefinition : evaluate
class ImprovementInput {
    current
}
ImprovementInput --> "*" BenchCase : cases
class BenchCase {
    id
    origin
    content
    group
}
class ProposalInput {
    current
}
ProposalInput --> "*" Evidence : evidence (tuning cases only)
Evidence --> "1" BenchCase : case
Evidence --> "1" Score : score
class Trial {
    candidate
}
Trial --> "1" BenchCase : case
class Score {
    value
    feedback
}
class ImprovementReport {
    verdict
    test_groups
    candidate
    p_value
}
ImprovementReport --> "*" CaseResult : results
WorkflowDefinition ..> ProposalInput : propose input
WorkflowDefinition ..> Trial : evaluate input
WorkflowDefinition ..> Score : evaluate output
```

Source: [contracts.py](contracts.py). The split and the sign test are pure functions in [proof.py](proof.py). `WorkflowDefinition` and `WorkflowQuota` belong to the [workflow domain](../../workflow/domain/README.md).

## Domain dependencies

```mermaid
flowchart TD
    Improvement[Improvement domain] -->|WorkflowDefinition, WorkflowQuota| Workflow[Workflow domain]
    Improvement -->|StrictModel| Kernel[Kernel]
```

Neither the workflow domain nor the agent domain knows this one.
