"""MCP servers named by the agent, described by the host.

The agent only names a server. The host says how to start it (`ResolvedMcpServer`);
the engine starts it next to the agent, in the same instance, so the agent can read
what the server receives: its secrets must be among the agent's `allowed_secrets`.
v0: `stdio` transport only. shortcut: add `http` (URL, headers from secrets) when a
remote server is needed; ACP then needs the agent's `mcpCapabilities.http`.
"""
from __future__ import annotations

import re

from pydantic import Field, field_validator

from ...kernel.models import StrictModel

MCP_SERVER_NAME = r"^[a-z0-9](?:[a-z0-9_-]{0,62}[a-z0-9])?$"
_SECRET_ENV = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


class McpServerRef(StrictModel):
    """An MCP server named by the agent; the only form the agent contract accepts."""

    id: str = Field(pattern=MCP_SERVER_NAME)


class ResolvedMcpServer(StrictModel):
    """How the host starts a named server (`stdio`): `command` and `args` in the instance,
    and `secrets`, ids of `SecretRef` given to the server as environment variables of the
    same name."""

    command: str = Field(min_length=1)
    args: tuple[str, ...] = Field(default=(), max_length=32)
    secrets: tuple[str, ...] = ()

    @field_validator("command", "args")
    @classmethod
    def check_text(cls, value: str | tuple[str, ...]) -> str | tuple[str, ...]:
        if any("\0" in item for item in ((value,) if isinstance(value, str) else value)):
            raise ValueError("command and args must not contain NUL")
        return value

    @field_validator("secrets")
    @classmethod
    def check_secrets(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(set(value)) != len(value) or any(not _SECRET_ENV.fullmatch(name) for name in value):
            raise ValueError("secrets must be unique environment variable names")
        return value
