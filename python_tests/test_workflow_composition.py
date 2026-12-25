"""Durable awaited sub-workflows (Composition de workflows — contrats input/output et sous-workflows durables): ctx.step.workflow, replay and limits."""
from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import replace
from pathlib import Path
from typing import Awaitable, Callable, cast

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition, WorkflowQuota
from agentengine.workflow.infrastructure.persistence import SCHEMA_VERSION, AdmittableWorkflow, LedgerError, WorkflowLedger
from agentengine.workflow.application.runtime import MAX_WORKFLOW_DEPTH, DurableSteps, StepError, execute_workflow_run


class Input(StrictModel):
    n: int


class Output(StrictModel):
    value: int


class Tags(StrictModel):
    tags: tuple[str, ...]


def _run(ledger: WorkflowLedger) -> str:
    ledger.record_submission("P", {"n": 4})
    admitted = ledger.resolve(ledger.due()[0], AdmittableWorkflow("P", 90_000))
    assert admitted.workflow_run_id is not None
    return admitted.workflow_run_id


def _wf(workflow_id: str, handler: object, version: str = "1",
        input_model: type[StrictModel] = Input) -> WorkflowDefinition[StrictModel, Output]:
    return WorkflowDefinition(
        id=workflow_id, version=version, quota=WorkflowQuota(timeout_ms=90_000), input_model=input_model, output_model=Output,
        handler=cast(Callable[[WorkflowContext[StrictModel]], Awaitable[Output]], handler),
    )


def _keys(ledger: WorkflowLedger, run_id: str) -> list[tuple[str, str, str]]:
    return [(s.key, s.kind, s.status) for s in DurableSteps(ledger, run_id).snapshots()]


@pytest.mark.asyncio
async def test_child_runs_inside_parent_journal(tmp_path: Path) -> None:
    calls: list[str] = []

    async def child(ctx: WorkflowContext[Input]) -> Output:
        async def double(p: Input) -> Output:
            calls.append("double")
            return Output(value=p.n * 2)
        assert ctx.workflow_id == "C" and ctx.workflow_run_id
        return await ctx.step.code("double", ctx.input, double, output_model=Output)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        out = await ctx.step.workflow("child", _wf("C", child), Input(n=ctx.input.n + 1), digest="sha256:abc")
        return Output(value=out.value + 1)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        result = await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert result.value == 11 and calls == ["double"]
        assert _keys(ledger, run_id) == [("child", "workflow", "completed"),
                                         ("child/double", "code", "completed")]


@pytest.mark.asyncio
async def test_crash_after_child_does_not_reexecute_its_effects(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    calls: list[str] = []
    crashed = True

    async def child(ctx: WorkflowContext[Input]) -> Output:
        async def effect(p: Input) -> Output:
            calls.append("effect")
            return Output(value=p.n)
        return await ctx.step.code("effect", ctx.input, effect, output_model=Output, idempotent=False,
                                   max_attempts=1)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        out = await ctx.step.workflow("child", _wf("C", child), ctx.input)
        if crashed:
            raise KeyboardInterrupt("crash")

        async def after(p: Input) -> Output:
            calls.append("after")
            return Output(value=p.n + out.value)
        return await ctx.step.code("after", ctx.input, after, output_model=Output)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
    crashed = False
    with WorkflowLedger(path) as ledger:
        assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == 8
        assert calls == ["effect", "after"]


@pytest.mark.asyncio
async def test_crash_inside_child_resumes_child(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    calls: list[str] = []
    crashed = True

    async def child(ctx: WorkflowContext[Input]) -> Output:
        async def one(p: Input) -> Output:
            calls.append("one")
            return Output(value=p.n)
        first = await ctx.step.code("one", ctx.input, one, output_model=Output)
        if crashed:
            raise KeyboardInterrupt("crash")

        async def two(p: Input) -> Output:
            calls.append("two")
            return Output(value=p.n + first.value)
        return await ctx.step.code("two", ctx.input, two, output_model=Output)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("child", _wf("C", child), ctx.input)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
    crashed = False
    with WorkflowLedger(path) as ledger:
        assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == 8
        assert calls == ["one", "two"]
        assert _keys(ledger, run_id)[0] == ("child", "workflow", "completed")


@pytest.mark.asyncio
async def test_child_failure_is_catchable_and_recorded(tmp_path: Path) -> None:
    async def child(ctx: WorkflowContext[Input]) -> Output:
        async def boom(p: Input) -> Output:
            raise RuntimeError("no")
        return await ctx.step.code("boom", ctx.input, boom, output_model=Output, max_attempts=1)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        try:
            await ctx.step.workflow("child", _wf("C", child), ctx.input)
        except StepError as error:
            assert error.reason == "step_failed" and error.step_key == "child"
            return Output(value=-1)
        return Output(value=0)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == -1
        assert _keys(ledger, run_id) == [("child", "workflow", "failed"), ("child/boom", "code", "failed")]


@pytest.mark.asyncio
async def test_changed_child_identity_on_replay_diverges(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    version = "1"

    async def child(ctx: WorkflowContext[Input]) -> Output:
        return Output(value=ctx.input.n)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.workflow("child", _wf("C", child, version=version), ctx.input)
        raise KeyboardInterrupt("crash")

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
    version = "2"  # same key, other child version: never a silent replay
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))


@pytest.mark.asyncio
async def test_recursion_is_bounded(tmp_path: Path) -> None:
    async def recursive(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("again", _wf("R", recursive), ctx.input)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("r", _wf("R", recursive), ctx.input)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="workflow_depth_exceeded"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert len(_keys(ledger, run_id)) == MAX_WORKFLOW_DEPTH
        assert ledger.get_run(run_id).status == "failed"  # type: ignore[union-attr]


@pytest.mark.asyncio
async def test_child_input_uses_json_boundary(tmp_path: Path) -> None:
    # A tuple field survives the boundary; an invalid payload is contract_invalid.
    async def child(ctx: WorkflowContext[Tags]) -> Output:
        return Output(value=len(ctx.input.tags))

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        out = await ctx.step.workflow("ok", _wf("C", child, input_model=Tags), Tags(tags=("a", "b")))
        try:
            await ctx.step.workflow("bad", _wf("C", child, input_model=Tags), Input(n=1))
        except StepError as error:
            assert error.reason == "contract_invalid"
        return out

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == 2


def test_v7_journal_migrates_to_workflow_steps(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with ledger._transaction():
            ledger._db.execute("INSERT INTO wf_imperative_runs(run_id,version) VALUES(?,?)", (run_id, "1"))
            ledger._db.execute(
                "INSERT INTO wf_imperative_steps(run_id,step_key,seq,kind,input_digest,idempotent,max_attempts,"
                "status) VALUES(?,?,?,?,?,?,?,?)", (run_id, "a", 0, "code", "d", 1, 1, "running"))
            ledger._db.execute(
                "INSERT INTO wf_imperative_attempts(id,run_id,step_key,n,status,started_at) VALUES(?,?,?,?,?,?)",
                ("att", run_id, "a", 1, "running", "2026-11-21T00:00:00Z"))
    with sqlite3.connect(path) as db:  # Downgrade to the v7 CHECK, rows kept.
        db.execute("DROP TABLE wf_event_waits")
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("PRAGMA legacy_alter_table=ON")  # keep the attempts FK text unchanged
        sql = db.execute("SELECT sql FROM sqlite_master WHERE name='wf_imperative_steps'").fetchone()[0]
        db.execute("ALTER TABLE wf_imperative_steps RENAME TO old_steps")
        db.execute(sql.replace(",'workflow'", "").replace(",'wait_for_event'", ""))
        db.execute("INSERT INTO wf_imperative_steps SELECT * FROM old_steps")
        db.execute("DROP TABLE old_steps")
        db.execute("PRAGMA user_version=7")
    with WorkflowLedger(path) as ledger:
        assert ledger._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert ledger._db.execute("PRAGMA foreign_key_check").fetchall() == []
        assert [tuple(r) for r in ledger._db.execute(
            "SELECT step_key,kind,status FROM wf_imperative_steps")] == [("a", "code", "running")]
        assert ledger._db.execute("SELECT status FROM wf_imperative_attempts").fetchone()[0] == "running"
        assert "'workflow'" in ledger._db.execute(
            "SELECT sql FROM sqlite_master WHERE name='wf_imperative_steps'").fetchone()[0]


def _row(ledger: WorkflowLedger, run_id: str, key: str) -> tuple[str, str | None]:
    row = ledger._db.execute(
        "SELECT status,failure_reason FROM wf_imperative_steps WHERE run_id=? AND step_key=?", (run_id, key),
    ).fetchone()
    return (row["status"], row["failure_reason"])


@pytest.mark.asyncio
async def test_committed_child_failing_on_replay_diverges_without_rewrite(tmp_path: Path) -> None:
    # Review Sous-workflows durables attendus : ctx.step.workflow: a completed workflow step must never be rewritten to failed.
    path = tmp_path / "db.sqlite"
    replaying = False

    async def child(ctx: WorkflowContext[Input]) -> Output:
        if replaying:
            raise RuntimeError("nondeterministic child")
        return Output(value=ctx.input.n)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        try:
            out = await ctx.step.workflow("child", _wf("C", child), ctx.input)
        except StepError:
            return Output(value=-1)
        if not replaying:
            raise KeyboardInterrupt("crash")
        return out

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
    replaying = True
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert _row(ledger, run_id, "child") == ("completed", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("same_reason", [True, False])
async def test_recorded_child_failure_replays_without_rewrite(tmp_path: Path, same_reason: bool) -> None:
    path = tmp_path / "db.sqlite"
    replaying = False

    async def child(ctx: WorkflowContext[Input]) -> Output:
        if replaying and not same_reason:
            raise StepError("other_reason")
        raise RuntimeError("no")

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        try:
            await ctx.step.workflow("child", _wf("C", child), ctx.input)
        except StepError as error:
            if error.reason == "replay_divergence":
                raise
            assert error.reason == "workflow_failed"
        if not replaying:
            raise KeyboardInterrupt("crash")
        return Output(value=-1)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert _row(ledger, run_id, "child") == ("failed", "workflow_failed")
    replaying = True
    with WorkflowLedger(path) as ledger:
        if same_reason:
            assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == -1
        else:
            with pytest.raises(StepError, match="replay_divergence"):
                await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert _row(ledger, run_id, "child") == ("failed", "workflow_failed")


@pytest.mark.asyncio
async def test_sleep_inside_child_resumes_after_interruption(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"

    async def child(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.sleep("wait", 300)
        return Output(value=ctx.input.n)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("child", _wf("C", child), ctx.input)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(TimeoutError):  # cancellation mid-sleep: nothing journaled as failed
            await asyncio.wait_for(execute_workflow_run(ledger, run_id, _wf("P", parent)), 0.05)
        assert _keys(ledger, run_id) == [("child", "workflow", "running"), ("child/wait", "sleep", "waiting")]
    with WorkflowLedger(path) as ledger:
        assert (await execute_workflow_run(ledger, run_id, _wf("P", parent))).value == 4
        assert _keys(ledger, run_id) == [("child", "workflow", "completed"),
                                         ("child/wait", "sleep", "completed")]


@pytest.mark.asyncio
async def test_scoped_key_collision_is_a_duplicate_key(tmp_path: Path) -> None:
    # "a/x" (parent) and step "x" of child "a" share one journal key: refused, never merged.
    async def child(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.code("x", ctx.input, _echo, output_model=Output)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.code("a/x", ctx.input, _echo, output_model=Output)
        return await ctx.step.workflow("a", _wf("C", child), ctx.input)

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="step_key_duplicate"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))


async def _echo(p: Input) -> Output:
    return Output(value=p.n)


def test_v8_migration_with_fk_violation_rolls_back(tmp_path: Path) -> None:
    # Review Sous-workflows durables attendus : ctx.step.workflow: the integrity check runs before user_version, inside the transaction.
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path):
        pass
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE wf_event_waits")
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("PRAGMA legacy_alter_table=ON")
        sql = db.execute("SELECT sql FROM sqlite_master WHERE name='wf_imperative_steps'").fetchone()[0]
        db.execute("ALTER TABLE wf_imperative_steps RENAME TO old_steps")
        db.execute(sql.replace(",'workflow'", "").replace(",'wait_for_event'", ""))
        db.execute("DROP TABLE old_steps")
        db.execute(
            "INSERT INTO wf_imperative_attempts(id,run_id,step_key,n,status,started_at) "
            "VALUES('orphan','nope','missing',1,'running','2026-11-22T00:00:00Z')")
        db.execute("PRAGMA user_version=7")
    with pytest.raises(LedgerError, match="workflow_python_schema_invalid"):
        WorkflowLedger(path)
    with sqlite3.connect(path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 7
        assert "'workflow'" not in db.execute(
            "SELECT sql FROM sqlite_master WHERE name='wf_imperative_steps'").fetchone()[0]


def test_parallel_children_replay_committed_effects_independently(tmp_path: Path) -> None:
    path = tmp_path / "parallel.sqlite"
    effects: list[int] = []

    async def execute(ledger: WorkflowLedger, run_id: str, interrupt: bool) -> Output:
        both_started = asyncio.Barrier(2)

        async def child(ctx: WorkflowContext[Input]) -> Output:
            await both_started.wait()

            async def record(p: Input) -> Output:
                effects.append(p.n)
                return Output(value=p.n)

            return await ctx.step.code("record", ctx.input, record, output_model=Output,
                                       idempotent=False, max_attempts=1)

        async def parent(ctx: WorkflowContext[Input]) -> Output:
            definition = _wf("C", child)
            left, right = await asyncio.gather(
                ctx.step.workflow("left", definition, Input(n=1)),
                ctx.step.workflow("right", definition, Input(n=2)),
            )
            if interrupt:
                raise KeyboardInterrupt("crash after both children")
            return Output(value=10 * left.value + right.value)

        async with asyncio.timeout(5):
            return await execute_workflow_run(ledger, run_id, _wf("P", parent))

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            asyncio.run(execute(ledger, run_id, interrupt=True))
        assert sorted(effects) == [1, 2]
        assert sorted(_keys(ledger, run_id)) == [
            ("left", "workflow", "completed"), ("left/record", "code", "completed"),
            ("right", "workflow", "completed"), ("right/record", "code", "completed"),
        ]

    with WorkflowLedger(path) as ledger:
        assert asyncio.run(execute(ledger, run_id, interrupt=False)).value == 12
        assert sorted(effects) == [1, 2]


async def _crash_then_replay(path: Path, first: object, second: object) -> str:
    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", first))
    return run_id


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["retired_other_version", "input_rejected"])
async def test_replay_with_unvalidatable_child_is_a_divergence(tmp_path: Path, change: str) -> None:
    # Review Sous-workflows durables attendus : ctx.step.workflow (22/11): identity is compared before retirement/input checks.
    path = tmp_path / "db.sqlite"

    async def child(ctx: WorkflowContext[StrictModel]) -> Output:
        return Output(value=1)

    async def first(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.workflow("child", _wf("C", child), ctx.input)
        raise KeyboardInterrupt("crash")

    async def second(ctx: WorkflowContext[Input]) -> Output:
        if change == "retired_other_version":
            definition = replace(_wf("C", child, version="2"), retired=True)
        else:
            definition = _wf("C", child, input_model=Tags)
        return await ctx.step.workflow("child", definition, ctx.input)

    run_id = await _crash_then_replay(path, first, second)
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, run_id, _wf("P", second))
        assert _row(ledger, run_id, "child") == ("completed", None)


@pytest.mark.asyncio
async def test_replay_of_retired_same_version_is_unavailable(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"

    async def child(ctx: WorkflowContext[Input]) -> Output:
        return Output(value=1)

    async def first(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.workflow("child", _wf("C", child), ctx.input)
        raise KeyboardInterrupt("crash")

    async def second(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("child", replace(_wf("C", child), retired=True), ctx.input)

    run_id = await _crash_then_replay(path, first, second)
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="definition_version_unavailable"):
            await execute_workflow_run(ledger, run_id, _wf("P", second))


@pytest.mark.asyncio
async def test_child_swallowing_fatal_divergence_is_not_committed(tmp_path: Path) -> None:
    # Review Sous-workflows durables attendus : ctx.step.workflow (22/11): a fatal error caught by the child never yields a journaled outcome.
    path = tmp_path / "db.sqlite"
    replaying = False

    async def child(ctx: WorkflowContext[Input]) -> Output:
        payload = Input(n=ctx.input.n + (1 if replaying else 0))  # inner identity changes
        try:
            await ctx.step.code("inner", payload, _echo, output_model=Output)
        except StepError:
            pass  # swallows replay_divergence
        if not replaying:
            raise KeyboardInterrupt("crash inside child")
        return Output(value=0)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("child", _wf("C", child), ctx.input)

    run_id = await _crash_then_replay(path, parent, parent)
    replaying = True
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="replay_divergence"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        # No child outcome is journaled: the step is only closed with the run (Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée).
        assert _row(ledger, run_id, "child") == ("failed", "workflow_run_interrupted")


@pytest.mark.asyncio
async def test_indeterminate_child_closes_every_parent_step(tmp_path: Path) -> None:
    # Mieux gérer les sous-agents : sous-workflows, sous-agents natifs des CLI, délégation typée: an unknown non-idempotent effect deep in a child makes the run
    # indeterminate; no enclosing `workflow` step may stay `running`.
    path = tmp_path / "db.sqlite"

    async def leaf(ctx: WorkflowContext[Input]) -> Output:
        async def effect(p: Input) -> Output:
            raise KeyboardInterrupt("crash during the effect")
        return await ctx.step.code("effect", ctx.input, effect, output_model=Output, idempotent=False)

    async def middle(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("leaf", _wf("L", leaf), ctx.input)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        return await ctx.step.workflow("mid", _wf("M", middle), ctx.input)

    with WorkflowLedger(path) as ledger:
        run_id = _run(ledger)
        with pytest.raises(KeyboardInterrupt):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
    with WorkflowLedger(path) as ledger:
        with pytest.raises(StepError, match="step_outcome_unknown"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        assert ledger.get_run(run_id).status == "indeterminate"  # type: ignore[union-attr]
        assert _keys(ledger, run_id) == [("mid", "workflow", "indeterminate"),
                                         ("mid/leaf", "workflow", "indeterminate"),
                                         ("mid/leaf/effect", "code", "indeterminate")]


@pytest.mark.asyncio
async def test_failed_run_closes_steps_of_unrelated_branch(tmp_path: Path) -> None:
    # A sibling branch still sleeping when the run fails is closed as interrupted.
    async def sleeper(ctx: WorkflowContext[Input]) -> Output:
        await ctx.step.sleep("wait", 60_000)
        return Output(value=0)

    async def parent(ctx: WorkflowContext[Input]) -> Output:
        async def boom(p: Input) -> Output:
            await asyncio.sleep(0.01)
            raise RuntimeError("no")
        branch = asyncio.ensure_future(ctx.step.workflow("slow", _wf("S", sleeper), ctx.input))
        try:
            return await ctx.step.code("boom", ctx.input, boom, output_model=Output, max_attempts=1)
        finally:
            branch.cancel()

    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _run(ledger)
        with pytest.raises(StepError, match="step_failed"):
            await execute_workflow_run(ledger, run_id, _wf("P", parent))
        steps = {s.key: (s.status, s.failure_reason) for s in DurableSteps(ledger, run_id).snapshots()}
        assert steps == {
            "slow": ("failed", "workflow_run_interrupted"),
            "slow/wait": ("failed", "workflow_run_interrupted"),
            "boom": ("failed", "step_failed"),
        }
