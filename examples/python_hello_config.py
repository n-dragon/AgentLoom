"""Typed, code-only Python workflow. No provider access, no secrets.

Install: pip install -e '.[dev]'
Run: agentengine run-once examples/python_hello_config.py hello --input '{"name":"World"}'
"""

from pathlib import Path

from agentengine import (
    EngineRuntimeConfig, PodmanBackend, StrictModel, WorkflowAgentEngine,
    WorkflowContext, WorkflowDefinition, WorkflowQuota,
)
from agentengine.agent.infrastructure.mounts import PodmanBackendConfig, PodmanConnection


class HelloInput(StrictModel):
    name: str


class HelloOutput(StrictModel):
    greeting: str


async def hello(ctx: WorkflowContext[HelloInput]) -> HelloOutput:
    async def greet(payload: HelloInput) -> HelloOutput:
        return HelloOutput(greeting=f"Hello, {payload.name}!")
    return await ctx.step.code("greeting", ctx.input, greet, output_model=HelloOutput)


def create_engine() -> WorkflowAgentEngine:
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine-python:local",
    ))
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=Path(__file__).with_suffix(".sqlite")), backend,
    )
    engine.register_workflow(WorkflowDefinition[HelloInput, HelloOutput](
        id="hello", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=HelloInput, output_model=HelloOutput, handler=hello,
    ))
    return engine
