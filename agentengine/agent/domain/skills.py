"""Skills named by the agent, resolved by the host (D-28).

The agent only names a skill. The host knows where its files are (`ResolvedSkill`);
the runtime copies them where the engine loads skills, before the engine starts.
The content stays an opaque Agent Skills folder (`SKILL.md` and its files).
"""
from __future__ import annotations

from pydantic import Field

from ...kernel.models import StrictModel

# Agent Skills names: lowercase letters, digits and hyphens, at most 64 characters.
SKILL_NAME = r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$"


class SkillRef(StrictModel):
    """A skill named by the agent; the only form the agent contract accepts."""

    id: str = Field(pattern=SKILL_NAME)


class ResolvedSkill(StrictModel):
    """What the host's `SkillResolver` gives for a name: the skill folder on the orchestrator.

    `source` is read like an `EnvironmentFile` source, so it must sit under the
    backend's `allowed_input_roots`.
    """

    id: str = Field(pattern=SKILL_NAME)
    source: str = Field(min_length=1)
