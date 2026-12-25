# Agent domain — object model

The Python declarations in this package are the source of truth. Solid arrows indicate typed fields; dashed arrows indicate use, construction, or logical resolution (not direct object ownership). Resolvers live in the application layer.

## Agent definition

```mermaid
classDiagram
direction TB
class AgentDefinition {
    id
    engine
    model
    input_model
    output_model
    prompt
    engine_options
}
AgentDefinition --> "1" AgentQuota : quota
AgentDefinition --> "0..*" SecretRef : allowed_secrets
AgentDefinition --> "0..1" EnvironmentRef : environment
AgentDefinition --> "0..*" SkillRef : skills
AgentDefinition --> "0..*" McpServerRef : mcp_servers
AgentDefinition ..> ModelDefinition : model ID
```

Source: [contracts.py](contracts.py). Engine and model are string identifiers, not embedded objects.

## Environment and resources

```mermaid
classDiagram
direction TB
EnvironmentRef ..> AgentEnvironment : host resolution
AgentEnvironment --> "0..1" AgentResources : resources
AgentEnvironment --> "0..*" EnvironmentFile : files
AgentEnvironment --> "0..*" PrepareCommand : prepare
AgentEnvironment --> "0..*" AgentBindMount : mounts
SkillRef ..> ResolvedSkill : host resolution
McpServerRef ..> ResolvedMcpServer : host resolution
```

Sources: [environment.py](environment.py), [mounts.py](mounts.py), [skills.py](skills.py), [mcp.py](mcp.py). Resolution happens through [application ports](../application/ports.py); these references do not contain their resolved values.

## Execution and observations

```mermaid
classDiagram
direction TB
AgentDefinition ..> AgentRequest : boundary builds request
AgentTransport ..> AgentRequest : execute
class AgentTransport {
    <<Protocol>>
}
class AgentRequest {
    run_id
    attempt_id
    agent_id
    engine
    input_payload
    output_json_schema
    validation_errors
}
AttemptSessionSnapshot --> AttemptObservations : observations
AttemptSessionSnapshot --> "0..1" ToolCallObservation : current_tool
AttemptObservations --> "0..*" ToolCallObservation : tool_calls
AttemptObservations --> "0..*" TranscriptEntry : transcript
AttemptSessionSnapshot --> "0..1" PriorAttemptOutcomes : prior_attempt_outcomes
PriorAttemptOutcomes --> "0..*" PriorToolCall : tool_calls
PriorAttemptOutcomes ..> AttemptObservations : from_observations
class ToolCallObservation {
    tool
    status
    call_id
    args_digest
    result_excerpt
}
class PriorToolCall {
    tool
    call_id
    args_digest
    status: done | in_doubt
    outcome
    result_excerpt
}
class AttemptDiagnostic {
    model_id
    model_fallback
    technical_exit_code
    failure_reason
}
```

Sources: [contracts.py](contracts.py), [observations.py](observations.py), [boundary.py](../application/boundary.py). Execution and observation objects correlate by attempt identity; no direct typed link connects AgentRequest and AttemptSessionSnapshot. `PriorAttemptOutcomes` (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise) is derived from the journaled observations of the previous failed attempt of the same step; the worker request carries it as `prior_attempt_outcomes`.

All Pydantic domain models inherit [StrictModel](../../kernel/models.py); AgentDefinition, AttemptDiagnostic and AttemptSessionSnapshot are dataclasses. Exceptions, scalar aliases and validation helpers are omitted. No dependency on the workflow domain.
