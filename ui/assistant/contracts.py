"""Typed input and output of the assistant. Definitions mirror `fields` of ui/workspace.mjs (tested there), whose
validation stays the only one that accepts a change."""
from __future__ import annotations

from typing import Literal

from pydantic import Field

from agentengine import StrictModel

Names = tuple[str, ...]


class Agent(StrictModel):
    id: str
    engine: str
    input_model: str
    output_model: str
    timeout_ms: int
    max_attempts: int
    model: str
    prompt: str
    environment: str
    skills: Names
    mcp_servers: Names
    allowed_secrets: Names


class Workflow(StrictModel):
    id: str
    version: str
    input_model: str
    output_model: str
    handler: str
    timeout_ms: int
    max_tokens: int | None
    max_cost_usd: float | None


class Model(StrictModel):
    id: str
    provider: str
    name: str


class Provider(StrictModel):
    id: str
    engine: Literal["claude-code", "codex", "cursor", "opencode", "acp"]
    prefix: str
    secrets: Names


class McpServer(StrictModel):
    id: str
    command: str
    args: Names
    secrets: Names


class Skill(StrictModel):
    id: str
    description: str
    instructions: str
    source: str


class Trigger(StrictModel):
    id: str
    source: Literal["schedule", "webhook", "polling", "mcp-event", "other"]
    configuration: str
    workflow: str


class Definitions(StrictModel):
    """Same shape as the console workspace: one list per kind."""

    agent: tuple[Agent, ...] = ()
    workflow: tuple[Workflow, ...] = ()
    model: tuple[Model, ...] = ()
    provider: tuple[Provider, ...] = ()
    mcp: tuple[McpServer, ...] = ()
    skill: tuple[Skill, ...] = ()
    trigger: tuple[Trigger, ...] = ()


class Reference(StrictModel):
    kind: Literal["agent", "workflow", "model", "provider", "mcp", "skill", "trigger"]
    id: str


class File(StrictModel):
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*\.py$")
    content: str


class Proposal(StrictModel):
    save: Definitions = Definitions()
    delete: tuple[Reference, ...] = ()
    files: tuple[File, ...] = ()


class Message(StrictModel):
    role: Literal["user", "assistant"]
    text: str = Field(min_length=1)
    proposal: Proposal | None = None
    applied: bool = False


class Question(StrictModel):
    """What the console sends."""

    messages: tuple[Message, ...] = Field(min_length=1)
    workspace: Definitions
    secrets: Names = ()
    page: str = Field(default="", max_length=500)
    time_zone: str = Field(default="UTC", max_length=64)


class Lookup(StrictModel):
    """One run of an instance, or without `submission` its report and its own list of runs. With `code`, the Python of
    that run's workflow instead: "" for the outline of its module, or the name of one definition of that module."""

    instance: str
    submission: str | None = Field(default=None, pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
    code: str | None = Field(default=None, max_length=100)


class Finding(StrictModel):
    title: str
    text: str


class Findings(StrictModel):
    found: tuple[Finding, ...]


class Lookups(StrictModel):
    wanted: tuple[Lookup, ...]


class Briefing(Question):
    """What the agent receives: the question and what was read of the instances so far."""

    observations: tuple[Finding, ...] = ()
    lookups_left: int = 0


class Answer(StrictModel):
    """What the agent returns. With `lookups`, it is asked again with what they found."""

    reply: str = Field(min_length=1)
    proposal: Proposal | None = None
    lookups: tuple[Lookup, ...] = Field(default=(), max_length=3)


class Reply(StrictModel):
    """What the workflow returns. `forgotten`: oldest messages left out because the question was too large."""

    reply: str
    proposal: Proposal | None = None
    sources: tuple[Lookup, ...] = ()
    forgotten: int = 0
