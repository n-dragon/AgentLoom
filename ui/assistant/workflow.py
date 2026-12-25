"""The assistant itself: one run per message. Code steps read the instances, the agent has no tool: it names what it
wants to read, the workflow reads it, at most `ROUNDS` times."""
from __future__ import annotations

import asyncio
from pathlib import Path

from agentengine import (
    AgentDefinition, AgentQuota, SecretRef, StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota,
)

from .contracts import Answer, Briefing, Finding, Findings, Lookup, Lookups, Question, Reply
from .observe import Observer, local_times

WORKFLOW_ID = "console-assistant"
AGENT_ID = "console-assistant"
ENGINE_ID = "assistant-engine"
MODEL_ID = "assistant-model"
ROUNDS = 2
ATTEMPT_TIMEOUT_MS = 180_000
GUIDE = Path(__file__).with_name("guide.md")
# The engine refuses a worker request above 65,536 bytes; the rest holds the guide and the output schema.
INPUT_LIMIT = 46_000


class Nothing(StrictModel):
    pass


def size(briefing: Briefing) -> int:
    return len(briefing.model_dump_json().encode())


def fitted(briefing: Briefing) -> Briefing | None:
    """The briefing without what does not fit: oldest messages first, then oldest observations. None when the last
    message and the workspace alone are too large."""
    for messages, observations in (
        *((briefing.messages[first:], briefing.observations) for first in range(len(briefing.messages))),
        *((briefing.messages[-1:], briefing.observations[first:]) for first in range(1, len(briefing.observations) + 1)),
    ):
        candidate = briefing.model_copy(update={"messages": messages, "observations": observations})
        if size(candidate) <= INPUT_LIMIT:
            return candidate
    return None


def assistant_workflow(secrets: tuple[str, ...], observer: Observer | None = None) -> WorkflowDefinition[Question, Reply]:
    """`secrets`: names the engine needs to reach its model provider. `observer`: without it, no instance is read."""
    agent = AgentDefinition[Briefing, Answer](
        id=AGENT_ID, engine=ENGINE_ID, model=MODEL_ID, prompt=GUIDE.read_text(encoding="utf-8"),
        input_model=Briefing, output_model=Answer,
        # The second attempt receives what the output schema rejected.
        quota=AgentQuota(timeout_ms=ATTEMPT_TIMEOUT_MS, max_attempts=2),
        allowed_secrets=tuple(SecretRef(id=name) for name in secrets),
    )

    async def answer(ctx: WorkflowContext[Question]) -> Reply:
        def localized(finding: Finding) -> Finding:
            return finding.model_copy(update={"text": local_times(finding.text, ctx.input.time_zone)})

        async def overview(_: Nothing) -> Findings:
            assert observer is not None
            return Findings(found=(localized(await asyncio.to_thread(observer.overview)),))

        async def look_up(payload: Lookups) -> Findings:
            assert observer is not None
            read = [await asyncio.to_thread(observer.look_up, one) for one in payload.wanted]
            # Source code is given as it is written.
            return Findings(found=tuple(localized(finding) if one.code is None else finding
                                        for one, finding in zip(payload.wanted, read)))

        observed = (await ctx.step.code("overview", Nothing(), overview, output_model=Findings)).found if observer else ()
        sources: list[Lookup] = []
        left = ROUNDS if observer else 0
        for turn in range(1, ROUNDS + 2):
            briefing = fitted(Briefing(**dict(ctx.input), observations=observed, lookups_left=left))
            if briefing is None:
                last = Briefing(**{**dict(ctx.input), "messages": ctx.input.messages[-1:]})
                return Reply(reply=f"This workspace and message take {size(last) // 1000} KB and I can read "
                                   f"{INPUT_LIMIT // 1000} KB. Shorten the message, or the longest prompts and skills.")
            forgotten = len(ctx.input.messages) - len(briefing.messages)
            # idempotent: no tool, so a lost attempt can be repeated without side effect.
            found = await ctx.step.agent(f"answer-{turn}", agent, briefing, idempotent=True)
            wanted = tuple(one for one in found.lookups if one not in sources)
            if not found.lookups or not left:
                break
            if not wanted:  # it repeats a reading: its reply only announces it, ask once more for the answer
                left = 0
                continue
            left -= 1
            sources += wanted
            read = await ctx.step.code(f"look-up-{turn}", Lookups(wanted=wanted), look_up, output_model=Findings)
            observed += read.found
        return Reply(reply=found.reply, proposal=found.proposal, sources=tuple(sources), forgotten=forgotten)

    return WorkflowDefinition[Question, Reply](
        id=WORKFLOW_ID, version="3", quota=WorkflowQuota(timeout_ms=(ROUNDS + 1) * 2 * ATTEMPT_TIMEOUT_MS + 120_000),
        input_model=Question, output_model=Reply, handler=answer,
    )
