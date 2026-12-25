"""Measured improvement: hidden test cases, proof of the gain, refusal without a bench."""
from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any, Literal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from agentengine import (
    AdoptionGate, BenchCase, CaseResult, Improvement, ImprovementInput, ImprovementReport, ProposalInput, Score,
    StrictModel, Trial,
    WorkflowContext, WorkflowDefinition, WorkflowQuota, improvement_workflow,
)
from agentengine.improvement.domain.proof import compare, is_test, measurable, sign_test
from agentengine.workflow.application.runtime import StepError, execute_workflow_run
from agentengine.workflow.infrastructure.persistence import AdmittableWorkflow, WorkflowLedger

QUOTA = WorkflowQuota(timeout_ms=90_000)
GATE = AdoptionGate(min_test_groups=5)


class Prompt(StrictModel):
    text: str


class Idea(StrictModel):
    decision: Literal["go", "nogo"]


class Crash(BaseException):
    """Death of the process: nothing after it is journaled."""


class Host:
    """What an instance provides, with a fake agent: a "lax" prompt always says go, a "strict" one nogo."""

    def __init__(self, proposal: str = "strict") -> None:
        self.proposal = proposal
        self.scored: list[tuple[str, str]] = []
        self.shown: set[str] = set()
        self.proposals = 0
        self.crash_after: int | None = None
        self.broken_case: str | None = None

    def improvement(self, gate: AdoptionGate = GATE) -> Improvement[Prompt, Idea]:
        async def score(trial: Trial[Prompt, Idea]) -> Score:
            if self.crash_after is not None and len(self.scored) >= self.crash_after:
                raise Crash
            if trial.case.id == self.broken_case:
                raise RuntimeError("scoring failed")
            self.scored.append((trial.candidate.text, trial.case.id))
            answer = "go" if trial.candidate.text == "lax" else "nogo"
            return Score(value=float(answer == trial.case.content.decision))

        async def evaluate(ctx: WorkflowContext[Trial[Prompt, Idea]]) -> Score:
            return await ctx.step.code("score", ctx.input, score, output_model=Score, max_attempts=2)

        async def propose(ctx: WorkflowContext[ProposalInput[Prompt, Idea]]) -> Prompt:
            async def write(given_input: ProposalInput[Prompt, Idea]) -> Prompt:
                self.proposals += 1
                self.shown |= {item.case.id for item in given_input.evidence}
                return Prompt(text=self.proposal)
            return await ctx.step.code("write", ctx.input, write, output_model=Prompt)

        return Improvement(
            id="improve", version="1", quota=QUOTA, candidate_model=Prompt, case_model=Idea,
            propose=WorkflowDefinition(
                id="propose", version="1", quota=QUOTA, handler=propose,
                input_model=ProposalInput[Prompt, Idea], output_model=Prompt),
            evaluate=WorkflowDefinition(
                id="evaluate", version="1", quota=QUOTA, handler=evaluate,
                input_model=Trial[Prompt, Idea], output_model=Score),
            gate=gate,
        )


def _cases(count: int, decision: str = "nogo") -> list[dict[str, Any]]:
    return [{"id": str(n), "origin": "defined", "content": {"decision": decision}} for n in range(count)]


def _submit(ledger: WorkflowLedger, cases: list[dict[str, Any]]) -> str:
    ledger.record_submission("improve", {"current": {"text": "lax"}, "cases": cases})
    run_id = ledger.resolve(ledger.due()[0], AdmittableWorkflow("improve", 90_000)).workflow_run_id
    assert run_id is not None
    return run_id


async def _run(tmp_path: Path, host: Host, cases: list[dict[str, Any]],
               gate: AdoptionGate = GATE) -> ImprovementReport[Prompt]:
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        return await execute_workflow_run(ledger, _submit(ledger, cases), improvement_workflow(host.improvement(gate)))


@pytest.mark.asyncio
async def test_better_candidate_is_reported_and_test_cases_stay_hidden(tmp_path: Path) -> None:
    host = Host()
    report = await _run(tmp_path, host, _cases(40))
    tested = {result.case_id for result in report.results}
    assert report.verdict == "improved" and report.candidate == Prompt(text="strict")
    assert report.p_value is not None and report.p_value <= 0.05
    assert all((r.before, r.after, r.origin) == (0, 1, "defined") for r in report.results)
    assert len(tested) == report.test_groups and host.shown
    assert not tested & host.shown and tested | host.shown == {str(n) for n in range(40)}


@pytest.mark.asyncio
async def test_worse_candidate_is_rejected(tmp_path: Path) -> None:
    report = await _run(tmp_path, Host(), _cases(40, "go"))
    assert report.verdict == "rejected" and report.p_value == 1.0
    assert report.candidate == Prompt(text="strict")  # kept, to show what was refused


@pytest.mark.asyncio
@pytest.mark.parametrize(("count", "gate"), [
    (0, GATE),
    (40, AdoptionGate(min_test_groups=100)),  # below what the host asks
    (4, AdoptionGate(min_test_groups=1)),     # even a perfect gain could not be proven
])
async def test_without_a_sufficient_bench_nothing_runs(tmp_path: Path, count: int, gate: AdoptionGate) -> None:
    host = Host()
    report = await _run(tmp_path, host, _cases(count), gate)
    assert report.verdict == "not_measurable" and report.candidate is None
    assert host.scored == [] and host.proposals == 0


@pytest.mark.asyncio
async def test_without_tuning_cases_nothing_runs(tmp_path: Path) -> None:
    host = Host()
    hidden = [case for case in _cases(40) if is_test(BenchCase[Idea].model_validate(case))]
    report = await _run(tmp_path, host, hidden)
    assert report.verdict == "not_measurable" and report.test_groups == len(hidden)
    assert host.scored == [] and host.proposals == 0


@pytest.mark.asyncio
async def test_unchanged_candidate_costs_no_test_evaluation(tmp_path: Path) -> None:
    host = Host(proposal="lax")
    report = await _run(tmp_path, host, _cases(40))
    assert report.verdict == "unchanged" and report.results == ()
    assert {case_id for _, case_id in host.scored} == host.shown


@pytest.mark.asyncio
async def test_resume_after_a_crash_scores_no_case_twice(tmp_path: Path) -> None:
    host = Host()
    host.crash_after = 30
    path = tmp_path / "db.sqlite"
    with WorkflowLedger(path) as ledger:
        run_id = _submit(ledger, _cases(40))
        with pytest.raises(Crash):
            await execute_workflow_run(ledger, run_id, improvement_workflow(host.improvement()))
    host.crash_after = None
    with WorkflowLedger(path) as ledger:
        report = await execute_workflow_run(ledger, run_id, improvement_workflow(host.improvement()))
    assert report.verdict == "improved" and host.proposals == 1
    assert len(host.scored) == len(set(host.scored)) == 40 + len(report.results)


@pytest.mark.asyncio
async def test_a_failed_evaluation_gives_no_verdict(tmp_path: Path) -> None:
    host = Host()
    host.broken_case = next(str(n) for n in range(40) if is_test(BenchCase[Idea].model_validate(_cases(40)[n])))
    with WorkflowLedger(tmp_path / "db.sqlite") as ledger:
        run_id = _submit(ledger, _cases(40))
        with pytest.raises(StepError, match="step_failed"):
            await execute_workflow_run(ledger, run_id, improvement_workflow(host.improvement()))
        run = ledger.get_run(run_id)
        assert run is not None and run.status == "failed"
    # The other evaluations settled first: nothing runs behind the finished run.
    before = [case_id for text, case_id in host.scored if text == "lax" and case_id not in host.shown]
    assert len(before) == 40 - len(host.shown) - 1


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [
    [*_cases(40), *_cases(1)],                    # duplicate id
    [{**_cases(1)[0], "id": "a/b"}],              # would leave its step scope
    [{**_cases(1)[0], "origin": "guessed"}],
])
async def test_invalid_bench_is_refused_before_any_call(tmp_path: Path, bad: list[dict[str, Any]]) -> None:
    host = Host()
    with pytest.raises(StepError, match="contract_invalid"):
        await _run(tmp_path, host, bad)
    assert host.scored == [] and host.proposals == 0


def test_mismatched_workflows_are_refused_at_definition() -> None:
    good = Host().improvement()
    with pytest.raises(TypeError, match="propose must"):
        replace(good, case_model=Prompt)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="evaluate must"):
        replace(good, evaluate=replace(good.evaluate, output_model=Prompt))  # type: ignore[arg-type]


@pytest.mark.parametrize(("gained", "lost", "passes"), [
    (5, 0, True), (4, 0, False), (7, 1, True), (6, 1, False), (9, 2, True), (8, 2, False), (0, 0, False),
])
def test_sign_test_thresholds(gained: int, lost: int, passes: bool) -> None:
    assert (sign_test(gained, lost) <= 0.05) is passes


def _bench(groups: list[str | None]) -> list[BenchCase[Idea]]:
    return [BenchCase[Idea](id=str(n), origin="historical", content=Idea(decision="go"), group=group)
            for n, group in enumerate(groups)]


def test_a_group_counts_for_one_vote() -> None:
    assert compare(_bench(["same"] * 6), [0] * 6, [1] * 6, GATE) == (False, 0.5)
    assert compare(_bench([None] * 6), [0] * 6, [1] * 6, GATE) == (True, 1 / 64)


def test_many_small_gains_do_not_hide_a_lower_total() -> None:
    proven, p_value = compare(_bench([None] * 8), [0.5] * 7 + [1], [0.51] * 7 + [0], GATE)
    assert p_value <= 0.05 and not proven


def test_gate_cannot_accept_a_draw() -> None:
    with pytest.raises(ValueError):
        AdoptionGate(min_test_groups=1, max_p_value=0.5)
    assert not measurable(4, AdoptionGate(min_test_groups=1)) and measurable(5, AdoptionGate(min_test_groups=1))


@given(st.lists(st.sampled_from([None, "a", "b", "c", "0", "1"]), max_size=30), st.integers(0, 30))
def test_split_is_stable_and_keeps_groups_together(groups: list[str | None], size: int) -> None:
    cases = _bench(groups)
    sides = {case.id: is_test(case) for case in cases}
    assert {case.id: is_test(case) for case in cases[:size]}.items() <= sides.items()
    for name in {group for group in groups if group is not None}:
        assert len({sides[case.id] for case in cases if case.group == name}) == 1


@pytest.mark.parametrize("wrong", [{"test_groups": -1}, {"p_value": 1.5}, {"p_value": float("nan")}])
def test_report_refuses_impossible_values(wrong: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        ImprovementReport[Prompt].model_validate({"verdict": "rejected", "test_groups": 5} | wrong)


@pytest.mark.parametrize("score", [-0.1, 1.1, float("inf")])
def test_case_result_refuses_an_impossible_score(score: float) -> None:
    for side in ({"before": score, "after": 1}, {"before": 1, "after": score}):
        with pytest.raises(ValueError):
            CaseResult.model_validate({"case_id": "1", "origin": "defined"} | side)
