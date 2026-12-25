"""Behavioral tests for durable *sequential* Python workflows and crash replay."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import date
from pathlib import Path

import pytest

from agentengine import AgentQuota, WorkflowQuota
from agentengine import AgentDefinition, StrictModel, WorkflowContext, WorkflowDefinition
from agentengine.workflow.infrastructure.persistence import SCHEMA_VERSION, AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.application.runtime import DurableSteps, StepError, execute_workflow_run


class Input(StrictModel):
    n: int


class Output(StrictModel):
    value: int


def _run(ledger: WorkflowLedger, workflow_id: str = "W") -> str:
    ledger.record_submission(workflow_id, {"n": 4})
    candidate = ledger.due()[0]
    admitted = ledger.resolve(candidate, AdmittableWorkflow(workflow_id, 90_000))
    assert admitted.workflow_run_id is not None
    return admitted.workflow_run_id


def _definition(
    handler: object,
    version: str = "1",
    workflow_id: str = "W",
) -> WorkflowDefinition[Input, Output]:
    from typing import cast, Awaitable, Callable
    return WorkflowDefinition(
        id=workflow_id, version=version, quota=WorkflowQuota(timeout_ms=90_000),
        input_model=Input, output_model=Output,
        handler=cast(Callable[[WorkflowContext[Input]], Awaitable[Output]], handler),
    )


@pytest.mark.asyncio
async def test_sequential_workflow_and_completed_run_does_not_reexecute(tmp_path: Path) -> None:
    calls: list[str] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            calls.append("work")
            return Output(value=payload.n + 2)
        first = await ctx.step.code("one", ctx.input, work, output_model=Output)
        async def second(payload: Input) -> Output:
            calls.append("second")
            return Output(value=payload.n + first.value)
        return await ctx.step.code("two", ctx.input, second, output_model=Output)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        result = await execute_workflow_run(ledger, run_id, _definition(handler))
        assert result.value == 10
        assert ledger.get_run(run_id).status == "completed"  # type: ignore[union-attr]
        assert await execute_workflow_run(ledger, run_id, _definition(handler)) == result
        assert calls == ["work", "second"]
        assert [step.status for step in DurableSteps(ledger, run_id).snapshots()] == [
            "completed", "completed",
        ]


@pytest.mark.asyncio
async def test_typed_date_survives_commit_and_replay(tmp_path: Path) -> None:
    # PY-WF-TYPED-DATE-REPLAY
    class DatedOutput(StrictModel):
        when: date

    path = tmp_path / "dated.sqlite"
    expected = date(2026, 11, 19)
    calls = 0
    crashes = True

    async def handler(ctx: WorkflowContext[Input]) -> DatedOutput:
        async def work(payload: Input) -> DatedOutput:
            nonlocal calls
            calls += 1
            return DatedOutput(when=expected)

        value = await ctx.step.code("date", ctx.input, work, output_model=DatedOutput)
        if crashes:
            raise KeyboardInterrupt("simulated stop after step commit")
        return value

    definition = WorkflowDefinition(
        id="W", version="1", quota=WorkflowQuota(timeout_ms=90_000),
        input_model=Input, output_model=DatedOutput, handler=handler,
    )
    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, definition)
    crashes = False
    with WorkflowLedger(path) as reopened:
        assert (await execute_workflow_run(reopened, run_id, definition)).when == expected
    with WorkflowLedger(path) as reopened:
        assert (await execute_workflow_run(reopened, run_id, definition)).when == expected
    assert calls == 1


@pytest.mark.asyncio
async def test_crash_after_commit_replays_without_physical_reexecution(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    counts: dict[str, int] = {"first": 0, "second": 0}
    crash = True

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def first(payload: Input) -> Output:
            counts["first"] += 1
            return Output(value=payload.n + 1)
        value = await ctx.step.code("first", ctx.input, first, output_model=Output)
        if crash:
            raise KeyboardInterrupt("simulated hard stop")
        async def second(payload: Input) -> Output:
            counts["second"] += 1
            return Output(value=payload.n + value.value)
        return await ctx.step.code("second", ctx.input, second, output_model=Output)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
        assert ledger.get_run(run_id).status == "running"  # type: ignore[union-attr]
    crash = False
    with WorkflowLedger(path) as reopened:
        result = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert result.value == 9
        assert counts == {"first": 1, "second": 1}
        assert [s.attempts for s in DurableSteps(reopened, run_id).snapshots()] == [
            ("committed",), ("committed",),
        ]


@pytest.mark.asyncio
async def test_crash_in_non_idempotent_code_is_indeterminate(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    executions = 0
    crash = True

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal executions
            executions += 1
            if crash:
                raise KeyboardInterrupt("effect happened, no durable commit")
            return Output(value=payload.n)
        return await ctx.step.code(
            "external-effect", ctx.input, work, output_model=Output, idempotent=False,
        )

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crash = False
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="step_outcome_unknown"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert reopened.get_run(run_id).status == "indeterminate"  # type: ignore[union-attr]
        assert executions == 1
        assert DurableSteps(reopened, run_id).snapshots()[0].attempts == ("unknown",)


@pytest.mark.asyncio
async def test_crash_in_idempotent_code_retries_with_distinct_attempt(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    executions = 0
    crash = True

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal executions
            executions += 1
            if crash:
                raise KeyboardInterrupt("unknown result")
            return Output(value=payload.n)
        return await ctx.step.code(
            "retry", ctx.input, work, output_model=Output, max_attempts=2,
        )

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crash = False
    with WorkflowLedger(path) as reopened:
        result = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert result.value == 4
        assert executions == 2
        snap = DurableSteps(reopened, run_id).snapshots()[0]
        assert snap.attempts == ("unknown", "committed")
        ids = reopened._db.execute(
            "SELECT id FROM wf_imperative_attempts WHERE run_id=? ORDER BY n", (run_id,),
        ).fetchall()
        assert ids[0]["id"] != ids[1]["id"]


@pytest.mark.asyncio
async def test_crash_exhausting_retry_budget_is_indeterminate(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    calls = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal calls
            calls += 1
            raise KeyboardInterrupt("crashed")
        return await ctx.step.code("a", ctx.input, work, output_model=Output, max_attempts=1)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="step_outcome_unknown"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert calls == 1
        assert reopened.get_run(run_id).status == "indeterminate"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_key_divergence_does_not_execute_new_effect(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    changed = False
    calls: list[str] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            calls.append("physical")
            return Output(value=payload.n)
        value = await ctx.step.code(
            "renamed" if changed else "first", ctx.input, work, output_model=Output,
        )
        if not changed:
            raise KeyboardInterrupt("crash")
        return value

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    changed = True
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert calls == ["physical"]
        assert reopened.get_run(run_id).status == "failed"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_input_digest_divergence_does_not_reexecute(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    changed = False
    count = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal count
            count += 1
            return Output(value=payload.n)
        payload = Input(n=ctx.input.n + 1) if changed else ctx.input
        value = await ctx.step.code("stable-key", payload, work, output_model=Output)
        if not changed:
            raise KeyboardInterrupt("crash")
        return value

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    changed = True
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert count == 1


@pytest.mark.asyncio
async def test_duplicate_step_is_fatal_even_if_caught(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.now("same")
        try:
            await ctx.step.now("same")
        except StepError:
            pass
        return Output(value=1)
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="step_key_duplicate"):
            await execute_workflow_run(ledger, run_id, _definition(handler))
        assert ledger.get_run(run_id).status == "failed"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_committed_value_corruption_causes_divergence(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    crash = True

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            return Output(value=payload.n)
        value = await ctx.step.code("first", ctx.input, work, output_model=Output)
        if crash:
            raise KeyboardInterrupt("crash")
        return value

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
        ledger._db.execute(
            "UPDATE wf_imperative_steps SET output_json='{\"value\":\"bad\"}' "
            "WHERE run_id=?", (run_id,),
        )
    crash = False
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(reopened, run_id, _definition(handler))


@pytest.mark.asyncio
async def test_version_pin_refuses_different_version_on_resume(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.now("clock")
        raise KeyboardInterrupt("crash")

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler, version="1"))
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="definition_version_unavailable"):
            await execute_workflow_run(reopened, run_id, _definition(handler, version="2"))
        assert reopened.get_run(run_id).status == "failed"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_queued_run_pins_whichever_version_is_active(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        assert ctx.version == "2"
        return Output(value=ctx.input.n)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        result = await execute_workflow_run(ledger, run_id, _definition(handler, version="2"))
        assert result.value == 4
        row = ledger._db.execute(
            "SELECT version FROM wf_imperative_runs WHERE run_id=?", (run_id,),
        ).fetchone()
        assert row["version"] == "2"


@pytest.mark.asyncio
async def test_failed_code_step_can_be_caught_and_replayed_as_failure(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    crash = True
    attempts = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def broken(payload: Input) -> Output:
            nonlocal attempts
            attempts += 1
            raise RuntimeError("cannot succeed")
        try:
            await ctx.step.code(
                "broken", ctx.input, broken, output_model=Output, max_attempts=1,
            )
        except StepError as error:
            assert error.reason == "step_failed"
        async def fallback(payload: Input) -> Output:
            return Output(value=payload.n * 2)
        value = await ctx.step.code("fallback", ctx.input, fallback, output_model=Output)
        if crash:
            raise KeyboardInterrupt("crash")
        return value

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crash = False
    with WorkflowLedger(path) as reopened:
        result = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert result.value == 8
        assert attempts == 1
        assert [s.status for s in DurableSteps(reopened, run_id).snapshots()] == [
            "failed", "completed",
        ]


@pytest.mark.asyncio
async def test_now_is_replayed_with_same_timestamp(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    crash = True
    read: list[int] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        now = await ctx.step.now("clock")
        read.append(now)
        if crash:
            raise KeyboardInterrupt("crash")
        return Output(value=now)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crash = False
    with WorkflowLedger(path) as reopened:
        output = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert output.value == read[0] == read[1]


@pytest.mark.asyncio
async def test_sleep_survives_restart_and_does_not_reset_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_sleep = asyncio.sleep

    async def interrupt(_: float) -> None:
        raise KeyboardInterrupt("crash during sleep")

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.sleep("durable-delay", 20)
        return Output(value=ctx.input.n)

    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        monkeypatch.setattr(asyncio, "sleep", interrupt)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
        row = ledger._db.execute(
            "SELECT wake_at_ms,status FROM wf_imperative_steps WHERE run_id=?", (run_id,),
        ).fetchone()
        wake_at = row["wake_at_ms"]
        assert row["status"] == "waiting"
    monkeypatch.setattr(asyncio, "sleep", real_sleep)
    with WorkflowLedger(path) as reopened:
        result = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert result.value == 4
        other = reopened._db.execute(
            "SELECT wake_at_ms,status FROM wf_imperative_steps WHERE run_id=?", (run_id,),
        ).fetchone()
        assert other["wake_at_ms"] == wake_at
        assert other["status"] == "completed"


@pytest.mark.asyncio
async def test_invalid_code_output_is_failed_without_leaking_raw_data(tmp_path: Path) -> None:
    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def bad(payload: Input) -> Output:
            return Output.model_construct(value="secret_invalid_value")
        return await ctx.step.code("bad", ctx.input, bad, output_model=Output)
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="contract_invalid") as error:
            await execute_workflow_run(ledger, run_id, _definition(handler))
        assert "secret_invalid_value" not in str(error.value)
        snap = DurableSteps(ledger, run_id).snapshots()[0]
        assert snap.status == "failed"
        assert snap.attempts == ("failed",)


@pytest.mark.asyncio
async def test_new_step_cannot_jump_ahead_of_replay_frontier(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    changed = False
    ran: list[str] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            ran.append("effect")
            return Output(value=payload.n)
        await ctx.step.code("old-1", ctx.input, work, output_model=Output)
        await ctx.step.code(
            "new" if changed else "old-2", ctx.input, work, output_model=Output,
        )
        if not changed:
            raise KeyboardInterrupt("crash")
        return Output(value=1)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    changed = True
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert ran == ["effect", "effect"]


@pytest.mark.asyncio
async def test_concurrent_steps_respect_global_capacity(tmp_path: Path) -> None:
    active = 0
    peak = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.02)
            active -= 1
            return Output(value=payload.n)
        left, right = await asyncio.gather(
            ctx.step.code("a", ctx.input, work, output_model=Output),
            ctx.step.code("b", ctx.input, work, output_model=Output),
        )
        return Output(value=left.value + right.value)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        output = await execute_workflow_run(
            ledger, run_id, _definition(handler), capacity=asyncio.Semaphore(1),
        )
        assert output.value == 8
        assert peak == 1
        assert [snap.status for snap in DurableSteps(ledger, run_id).snapshots()] == [
            "completed", "completed",
        ]


@pytest.mark.asyncio
async def test_parallel_journal_replays_without_reexecuting(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    crashed = True
    count = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal count
            count += 1
            await asyncio.sleep(0)
            return Output(value=payload.n)
        left, right = await asyncio.gather(
            ctx.step.code("a", ctx.input, work, output_model=Output),
            ctx.step.code("b", ctx.input, work, output_model=Output),
        )
        if crashed:
            raise KeyboardInterrupt("crash after parallel commit")
        return Output(value=left.value + right.value)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crashed = False
    with WorkflowLedger(path) as reopened:
        output = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert output.value == 8
        assert count == 2


@pytest.mark.asyncio
async def test_new_parallel_branch_waits_for_old_replay_frontier(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    crashed = True
    calls: list[str] = []

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            return Output(value=payload.n)

        async def branch_a() -> Output:
            a = await ctx.step.code("a", ctx.input, work, output_model=Output)
            if not crashed:
                async def effect(payload: Input) -> Output:
                    calls.append("new")
                    return Output(value=payload.n)
                return await ctx.step.code("new", ctx.input, effect, output_model=Output)
            return a

        async def branch_b() -> Output:
            if not crashed:
                await asyncio.sleep(0.03)
            return await ctx.step.code("b", ctx.input, work, output_model=Output)

        left, right = await asyncio.gather(branch_a(), branch_b())
        if crashed:
            raise KeyboardInterrupt("crash")
        return Output(value=left.value + right.value)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    crashed = False
    with WorkflowLedger(path) as reopened:
        result = await execute_workflow_run(reopened, run_id, _definition(handler))
        assert result.value == 8
        assert calls == ["new"]

def test_schema_v1_to_current_migration_is_atomic_and_preserves_submissions(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("W", {"n": 4}, submission_id="existing")
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE wf_event_waits")
        db.execute("DROP TABLE wf_imperative_attempts")
        db.execute("DROP TABLE wf_imperative_steps")
        db.execute("DROP TABLE wf_imperative_runs")
        db.execute("DROP TABLE wf_payload_retention")
        db.execute("PRAGMA user_version=1")
    with WorkflowLedger(path) as upgraded:
        snap = upgraded.get_submission("W", "existing")
        assert snap is not None and snap.input == {"n": 4}
        assert upgraded._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert upgraded._db.execute(
            "SELECT name FROM sqlite_master WHERE name='wf_imperative_runs'"
        ).fetchone() is not None


@pytest.mark.asyncio
async def test_unavailable_agent_backend_is_fatal_even_if_handler_catches(
    tmp_path: Path,
) -> None:
    agent = AgentDefinition[Input, Output](
        id="reviewer", engine="codex", input_model=Input,
        output_model=Output, quota=AgentQuota(timeout_ms=1000),
    )

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        try:
            await ctx.step.agent("review", agent, ctx.input)
        except StepError as error:
            assert error.reason == "agent_backend_unavailable"
        return Output(value=1)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="agent_backend_unavailable"):
            await execute_workflow_run(ledger, run_id, _definition(handler))
        assert ledger.get_run(run_id).status == "failed"  # type: ignore[union-attr]
        assert DurableSteps(ledger, run_id).snapshots() == ()


@pytest.mark.asyncio
async def test_replay_checks_changed_idempotence_policy_before_new_work(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    changed = False
    calls = 0

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        async def work(payload: Input) -> Output:
            nonlocal calls
            calls += 1
            return Output(value=payload.n)
        result = await ctx.step.code(
            "s", ctx.input, work, output_model=Output, idempotent=not changed,
        )
        if not changed:
            raise KeyboardInterrupt("hard stop")
        return result

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _definition(handler))
    changed = True
    with WorkflowLedger(path) as reopened:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(reopened, run_id, _definition(handler))
        assert calls == 1


def test_model_fallback_migrates_previous_python_schema(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        ledger.record_submission("W", {"n": 4}, submission_id="existing")
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE wf_event_waits")
        db.execute("ALTER TABLE wf_imperative_attempts DROP COLUMN model_id")
        db.execute("ALTER TABLE wf_imperative_attempts DROP COLUMN model_fallback")
        db.execute("ALTER TABLE wf_imperative_steps DROP COLUMN model_plan")
        db.execute("PRAGMA user_version=6")
    with WorkflowLedger(path) as ledger:
        assert ledger._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert ledger.get_submission("W", "existing") is not None
        assert ledger._db.execute(
            "SELECT model_id,model_fallback,technical_exit_code FROM wf_imperative_attempts"
        ).fetchall() == []


class JsonInput(StrictModel):
    labels: tuple[str, ...]
    due: date


class JsonOutput(StrictModel):
    labels: tuple[str, ...]
    due: date


def _json_definition() -> WorkflowDefinition[JsonInput, JsonOutput]:
    async def handler(ctx: WorkflowContext[JsonInput]) -> JsonOutput:
        return JsonOutput(labels=ctx.input.labels, due=ctx.input.due)

    return WorkflowDefinition(
        id="J", version="1", quota=WorkflowQuota(timeout_ms=90_000),
        input_model=JsonInput, output_model=JsonOutput, handler=handler,
    )


def _submit(ledger: WorkflowLedger, payload: dict[str, object]) -> str:
    ledger.record_submission("J", payload)
    admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("J", 90_000))
    assert admitted.workflow_run_id is not None
    return admitted.workflow_run_id


@pytest.mark.asyncio
async def test_workflow_input_is_validated_in_json_strict_mode(tmp_path: Path) -> None:
    # PY-WF-JSON-INPUT (Entrée de workflow validée en mode Python strict : un tableau JSON est refusé pour un champ tuple): a JSON array fills a tuple, an ISO string a date.
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _submit(ledger, {"labels": ["bug", "agent"], "due": "2026-11-20"})
        result = await execute_workflow_run(ledger, run_id, _json_definition())
        assert result.labels == ("bug", "agent")
        assert result.due == date(2026, 11, 20)
        assert ledger.get_run(run_id).status == "completed"  # type: ignore[union-attr]


@pytest.mark.parametrize("payload", [
    {"labels": ["bug"], "due": "2026-11-20", "extra": 1},
    {"labels": "bug", "due": "2026-11-20"},
    {"labels": [1], "due": "2026-11-20"},
    {"labels": ["bug"], "due": "20/11/2026"},
    {"labels": ["bug"], "due": 1_763_596_800},
])
@pytest.mark.asyncio
async def test_workflow_json_input_stays_strict(
    tmp_path: Path, payload: dict[str, object],
) -> None:
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _submit(ledger, payload)
        with pytest.raises(StepError, match="contract_invalid"):
            await execute_workflow_run(ledger, run_id, _json_definition())
        assert ledger.get_run(run_id).status == "failed"  # type: ignore[union-attr]
