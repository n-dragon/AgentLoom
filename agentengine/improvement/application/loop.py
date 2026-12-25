"""The measured improvement loop, an ordinary workflow made of awaited sub-workflows."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from ...workflow.domain.contracts import WorkflowContext, WorkflowDefinition
from ..domain.contracts import (
    BenchCase, CandidateT, CaseResult, CaseT, Evidence, Improvement, ImprovementInput, ImprovementReport,
    ProposalInput, Score, Trial,
)
from ..domain.proof import compare, is_test, measurable, count_test_groups


def improvement_workflow(
    improvement: Improvement[CandidateT, CaseT],
) -> WorkflowDefinition[ImprovementInput[CandidateT, CaseT], ImprovementReport[CandidateT]]:
    """Workflow that proposes one change, measures it on hidden cases and returns a verdict.

    Register and submit it like any other. It applies nothing.
    """
    candidate_model, case_model = improvement.candidate_model, improvement.case_model
    input_model = ImprovementInput[candidate_model, case_model]  # type: ignore[valid-type]
    report_model = ImprovementReport[candidate_model]  # type: ignore[valid-type]
    trial_model = Trial[candidate_model, case_model]  # type: ignore[valid-type]
    evidence_model = Evidence[case_model]  # type: ignore[valid-type]
    proposal_model = ProposalInput[candidate_model, case_model]  # type: ignore[valid-type]

    async def handler(
        ctx: WorkflowContext[ImprovementInput[CandidateT, CaseT]],
    ) -> ImprovementReport[CandidateT]:
        async def evaluate(
            label: str, candidate: CandidateT, cases: Sequence[BenchCase[CaseT]],
        ) -> list[Score]:
            # Every evaluation settles before a failure is raised: none is left
            # running behind a finished run.
            settled = await asyncio.gather(*(
                ctx.step.workflow(f"{label}:{case.id}", improvement.evaluate,
                                  trial_model(candidate=candidate, case=case))
                for case in cases
            ), return_exceptions=True)
            scores: list[Score] = []
            for outcome in settled:
                if isinstance(outcome, BaseException):
                    raise outcome
                scores.append(outcome)
            return scores

        current, cases = ctx.input.current, ctx.input.cases
        test = [case for case in cases if is_test(case)]
        tuning = [case for case in cases if not is_test(case)]
        test_groups = count_test_groups(cases)
        if not tuning or not measurable(test_groups, improvement.gate):
            return report_model(verdict="not_measurable", test_groups=test_groups)

        evidence = tuple(
            evidence_model(case=case, score=score)
            for case, score in zip(tuning, await evaluate("tuning", current, tuning), strict=True)
        )
        candidate = await ctx.step.workflow(
            "propose", improvement.propose, proposal_model(current=current, evidence=evidence),
        )
        if candidate == current:
            return report_model(verdict="unchanged", test_groups=test_groups)

        before = [score.value for score in await evaluate("before", current, test)]
        after = [score.value for score in await evaluate("after", candidate, test)]
        proven, p_value = compare(test, before, after, improvement.gate)
        return report_model(
            verdict="improved" if proven else "rejected", test_groups=test_groups, candidate=candidate,
            results=tuple(
                CaseResult(case_id=case.id, origin=case.origin, before=old, after=new)
                for case, old, new in zip(test, before, after, strict=True)
            ),
            p_value=p_value,
        )

    return WorkflowDefinition(
        id=improvement.id, version=improvement.version, quota=improvement.quota,
        input_model=input_model, output_model=report_model, handler=handler,
    )
