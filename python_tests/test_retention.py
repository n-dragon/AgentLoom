"""High-level TTL invariants for durable Python workflow payloads."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path

import pytest

from agentengine import StrictModel, WorkflowContext, WorkflowDefinition
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger
from agentengine.workflow.infrastructure.retention import PurgeCounts, WorkflowRetentionStore
from agentengine.workflow.application.runtime import execute_workflow_run


class In(StrictModel):
    n: int


class Out(StrictModel):
    value: int


async def _complete(ledger: WorkflowLedger, *, key: str = "e") -> str:
    ledger.record_submission("wf", {"n": 1}, submission_id=key)
    admission = ledger.resolve(ledger.due()[0], AdmittableWorkflow("wf", 60_000))
    assert admission.workflow_run_id is not None

    async def handler(ctx: WorkflowContext[In]) -> Out:
        async def twice(payload: In) -> Out:
            return Out(value=payload.n * 2)
        return await ctx.step.code("twice", ctx.input, twice, output_model=Out)

    wf = WorkflowDefinition[In, Out](
        id="wf", version="1", run_timeout_ms=60_000,
        input_model=In, output_model=Out, handler=handler,
    )
    outcome = await execute_workflow_run(ledger, admission.workflow_run_id, wf)
    assert outcome.value == 2
    return admission.workflow_run_id


@pytest.mark.asyncio
async def test_ttl_purges_only_after_terminal_watermark(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "py.sqlite") as ledger:
        run_id = await _complete(ledger)
        retention = WorkflowRetentionStore(ledger, 1_000)
        now = int(time.time() * 1_000) + 10_000
        assert retention.sweep(now) == PurgeCounts(0, 0)
        assert retention.sweep(now + 999) == PurgeCounts(0, 0)
        assert retention.sweep(now + 1000) == PurgeCounts(1, 2)
        snap = ledger.get_submission("wf", "e")
        assert snap is not None and snap.input_state == "purged"
        rows = ledger._db.execute(
            "SELECT output_json FROM wf_imperative_steps WHERE run_id=?", (run_id,),
        ).fetchone()
        assert rows["output_json"] is None
        assert retention.sweep(now + 5000) == PurgeCounts(0, 0)


def test_pending_never_purges_even_with_zero_ttl(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "py.sqlite") as ledger:
        ledger.record_submission("wf", None)
        retention = WorkflowRetentionStore(ledger, 0)
        assert retention.sweep(int(time.time() * 1000) + 10_000) == PurgeCounts(0, 0)


@pytest.mark.asyncio
async def test_ttl_watermark_survives_restart(tmp_path: Path) -> None:
    path = tmp_path / "py.sqlite"
    with WorkflowLedger(path) as ledger:
        await _complete(ledger)
        retention = WorkflowRetentionStore(ledger, 1000)
        now = int(time.time() * 1000) + 10_000
        retention.sweep(now)
    with WorkflowLedger(path) as again:
        retention = WorkflowRetentionStore(again, 1000)
        assert retention.sweep(now + 999) == PurgeCounts(0, 0)
        assert retention.sweep(now + 1000) == PurgeCounts(1, 2)


@pytest.mark.asyncio
async def test_failed_output_purge_rolls_back_input_and_watermark(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "py.sqlite") as ledger:
        await _complete(ledger)
        retention = WorkflowRetentionStore(ledger, 0)
        ledger._db.execute("""
            CREATE TRIGGER deny_ttl BEFORE UPDATE OF output_json
            ON wf_imperative_steps
            BEGIN SELECT RAISE(ABORT,'fixture'); END
        """)
        with pytest.raises(sqlite3.IntegrityError):
            retention.sweep(int(time.time() * 1000) + 10_000)
        snap = ledger.get_submission("wf", "e")
        assert snap is not None and snap.input_state == "available"
        assert ledger._db.execute("SELECT count(*) FROM wf_payload_retention").fetchone()[0] == 0
        ledger._db.execute("DROP TRIGGER deny_ttl")
        assert retention.sweep(int(time.time() * 1000) + 10_000) == PurgeCounts(1, 2)


@pytest.mark.asyncio
async def test_outstanding_physical_attempt_blocks_purge(tmp_path: Path) -> None:
    with WorkflowLedger(tmp_path / "py.sqlite") as ledger:
        run_id = await _complete(ledger)
        # An uncleaned remote process can survive an orchestrator's terminal status.
        # Simulate an outstanding attempt on a committed step.
        ledger._db.execute(
            "INSERT INTO wf_imperative_attempts "
            "(id,run_id,step_key,n,status,started_at) "
            "VALUES('in-flight',?,'twice',2,'running','2026-11-17T10:00:00.000Z')",
            (run_id,),
        )
        retention = WorkflowRetentionStore(ledger, 0)
        now = int(time.time() * 1000) + 10_000
        assert retention.sweep(now) == PurgeCounts(0, 0)
        ledger._db.execute(
            "UPDATE wf_imperative_attempts SET status='discarded' WHERE id='in-flight'"
        )
        assert retention.sweep(now) == PurgeCounts(1, 2)
