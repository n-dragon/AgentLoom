"""High-level constraints for metadata-only attempt observability."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from agentengine import AgentQuota, WorkflowQuota
from agentengine.agent.domain.observations import (
    AttemptObservations, parse_observations, stored_observations,
)


def _event(kind: str, **fields: object) -> str:
    return json.dumps({"v": 1, "kind": kind, "at": 1_000, **fields})


def test_tool_pair_is_sanitized_and_out_of_scope_values_discarded() -> None:
    secret = "private-secrets-stay-out"
    raw = "\n".join((
        _event("tool_started", seq=0, tool="Read", args={"secret": secret},
               prompt=secret, data={"response": secret}),
        _event("tool_finished", seq=0, at=1_025, status="succeeded", output=secret),
        _event("session", at=1_100, durationMs=200, content=secret),
    ))
    parsed = parse_observations(raw)
    assert parsed.status == "complete"
    assert parsed.tool_time_ms == 25
    assert len(parsed.tool_calls) == 1
    assert parsed.tool_calls[0].tool == "Read"
    assert parsed.tool_calls[0].status == "succeeded"
    assert parsed.engine_duration_ms == 200
    assert secret not in parsed.model_dump_json()
    assert stored_observations(parsed.model_dump_json()) == parsed


def test_open_tool_is_reported_as_current_only_and_never_with_arguments() -> None:
    raw = _event("tool_started", seq=3, tool="Bash", arguments={"command": "secret"})
    parsed = parse_observations(raw)
    assert parsed.status == "complete"
    assert parsed.tool_calls[0].status == "unfinished"
    assert parsed.tool_calls[0].duration_ms is None
    assert "secret" not in parsed.model_dump_json()


def test_unsafe_tool_names_are_replaced_not_exposed() -> None:
    raw = _event("tool_started", seq=0, tool="Read SECRET_TOKEN")
    parsed = parse_observations(raw)
    assert parsed.tool_calls[0].tool == "other"


def test_limits_are_bounded_without_serializing_untrusted_data() -> None:
    oversized = _event("tool_started", seq=0, tool="T", args="private" * 100_000)
    assert parse_observations(oversized).status == "truncated"
    assert parse_observations(_event("limit_reached")).status == "truncated"
    invalid = parse_observations('{"not_valid":')
    assert invalid.status == "invalid"
    assert "not_valid" not in invalid.model_dump_json()


def test_unknown_events_do_not_change_business_outcome() -> None:
    parsed = parse_observations(
        _event("tool_started", seq=0, tool="Read") + "\n" +
        _event("content", response="private") + "\n" +
        _event("tool_finished", seq=0, status="failed", at=999),
    )
    assert parsed.status == "complete"
    assert parsed.tool_time_ms == 0


def test_stored_json_is_strict_and_not_a_container_for_arbitrary_provider_data() -> None:
    bad = '{"status":"complete","tool_calls":[],"tool_time_ms":0,"secret":"leak"}'
    result = stored_observations(bad)
    assert result.status == "invalid"
    assert "leak" not in result.model_dump_json()
    assert stored_observations(None).status == "unavailable"


@pytest.mark.parametrize("exit_code", [0, 23, 25])
def test_agent_journal_persists_only_sanitized_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, exit_code: int,
) -> None:
    import asyncio
    from dataclasses import dataclass
    from agentengine import AgentDefinition, ModelDefinition, SecretRef, StrictModel
    from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
    from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine
    from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig
    from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot
    from agentengine import WorkflowContext, WorkflowDefinition
    from agentengine.agent.domain.observations import AttemptSessionSnapshot

    class Req(StrictModel):
        prompt: str

    class Res(StrictModel):
        accepted: bool

    @dataclass
    class TestBackend:
        last_attempt: str | None = None
        run_id: str | None = None
        cleaned: bool = False

        async def start(self, request: StartAttempt) -> ExecutionInstance:
            self.last_attempt = request.attempt_id
            self.run_id = request.run_id
            return ExecutionInstance("container", request.attempt_id)

        async def get_status(self, attempt_id: str) -> AttemptStatus:
            return AttemptStatus(attempt_id, "completed")

        async def get_result(self, attempt_id: str) -> BackendResult | None:
            return BackendResult(self.run_id or "", attempt_id, {"accepted": True} if not exit_code else None, exit_code)

        async def get_observations(self, attempt_id: str) -> str | None:
            if self.cleaned:
                return None
            return _event("tool_started", seq=0, tool="Read", secret="private") + "\n" + _event(
                "tool_finished", seq=0, status="succeeded", at=1_020,
                arguments="secret", output="very-private",
            )

        async def stop(self, attempt_id: str, mode: str) -> None:
            return None

        async def cleanup(self, attempt_id: str) -> None:
            self.cleaned = True

    class Secrets:
        async def resolve(
            self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str,
        ) -> str:
            return "private"

    async def verify() -> None:
        run_id = ""
        backend = TestBackend()
        engine = WorkflowAgentEngine(
            EngineRuntimeConfig(
                storage_path=tmp_path / "state.sqlite", poll_interval_s=0.01,
            ), backend, Secrets(),
        )
        agent = AgentDefinition[Req, Res](
            id="reader", engine="codex", model="m", input_model=Req,
            output_model=Res, quota=AgentQuota(timeout_ms=60_000),
            allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
        )
        engine.register_model(ModelDefinition(
            id="m", provider="codex", options={"model": "test/model"},
        ))
        engine.register_engine(CLIEngine(EngineConfig(
            id="codex", provider="codex", expected_version="test",
            secret_env=("CODEX_API_KEY",),
        )))
        engine.register_agent(agent)

        async def handler(ctx: WorkflowContext[Req]) -> Res:
            return await ctx.step.agent("read", agent, ctx.input)

        engine.register_workflow(WorkflowDefinition[Req, Res](
            id="w", version="1", quota=WorkflowQuota(timeout_ms=60_000),
            input_model=Req, output_model=Res, handler=handler,
        ))
        await engine.start()
        try:
            submission = await engine.submit_workflow("w", {"prompt": "hello"})
            async with asyncio.timeout(5):
                while True:
                    snap = engine.ledger.get_submission("w", submission)
                    assert isinstance(snap, SubmissionSnapshot)
                    if snap.admission.workflow_run_id:
                        run_id = snap.admission.workflow_run_id
                        run = engine.ledger.get_run(run_id)
                        if run is not None and run.status in ("completed", "failed", "indeterminate", "timed_out"):
                            assert run.status == ("failed" if exit_code else "completed")
                            if backend.cleaned:
                                break
                    await asyncio.sleep(0.01)
            assert backend.last_attempt is not None
            session = await engine.get_attempt_session(run_id, backend.last_attempt)
            assert isinstance(session, AttemptSessionSnapshot)
            assert session.live is False
            assert session.status == ("failed" if exit_code else "committed")
            assert session.observations.tool_calls[0].status == "succeeded"
            assert session.observations.tool_time_ms == 20
            assert "private" not in session.observations.model_dump_json()
            assert await engine.get_attempt_session(run_id, "unknown") is None
        finally:
            await engine.stop()

    asyncio.run(verify())
