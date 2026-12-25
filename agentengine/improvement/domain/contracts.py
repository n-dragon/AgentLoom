"""Typed contracts of a measured improvement.

The host says what may change (the candidate type), how to propose and how to score.
The framework never passes the test cases to the proposer and decides whether the gain is proven.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, Literal, TypeVar

from pydantic import BaseModel, Field, field_validator

from ...kernel.models import StrictModel
from ...workflow.domain.contracts import WorkflowDefinition, WorkflowQuota

CandidateT = TypeVar("CandidateT", bound=BaseModel)
CaseT = TypeVar("CaseT", bound=BaseModel)

CaseOrigin = Literal["defined", "historical"]
Verdict = Literal["not_measurable", "unchanged", "rejected", "improved"]


class BenchCase(StrictModel, Generic[CaseT]):
    """One case of the bench: what to run and what is known of the right answer."""

    id: str = Field(max_length=128, pattern=r"^[^/]+$")  # part of a step key, where "/" is the scope
    origin: CaseOrigin
    content: CaseT
    # Related cases (same ticket, same conversation) share a group: they stay on the
    # same side of the split and count for one vote. None: the case is alone.
    # The proof assumes independent groups, which only the host can ensure.
    group: str | None = Field(default=None, min_length=1)


class Score(StrictModel):
    value: float = Field(ge=0, le=1, allow_inf_nan=False)
    feedback: str = ""  # shown to the proposer, for tuning cases only


class Trial(StrictModel, Generic[CandidateT, CaseT]):
    """Input of `Improvement.evaluate`: one candidate on one case."""

    candidate: CandidateT
    case: BenchCase[CaseT]


class Evidence(StrictModel, Generic[CaseT]):
    """A tuning case and what the current candidate scored on it."""

    case: BenchCase[CaseT]
    score: Score


class ProposalInput(StrictModel, Generic[CandidateT, CaseT]):
    """Input of `Improvement.propose`: never holds a test case."""

    current: CandidateT
    evidence: tuple[Evidence[CaseT], ...]


class ImprovementInput(StrictModel, Generic[CandidateT, CaseT]):
    current: CandidateT
    cases: tuple[BenchCase[CaseT], ...]

    @field_validator("cases")
    @classmethod
    def _unique_ids(cls, cases: tuple[BenchCase[CaseT], ...]) -> tuple[BenchCase[CaseT], ...]:
        if len({case.id for case in cases}) != len(cases):
            raise ValueError("case ids must be unique")
        return cases


class CaseResult(StrictModel):
    """A test case scored with the current candidate, then with the proposed one."""

    case_id: str
    origin: CaseOrigin
    before: float = Field(ge=0, le=1, allow_inf_nan=False)
    after: float = Field(ge=0, le=1, allow_inf_nan=False)


class ImprovementReport(StrictModel, Generic[CandidateT]):
    """The verdict. Adopting the candidate is up to the host."""

    verdict: Verdict
    test_groups: int = Field(ge=0)  # independent test groups found in the bench
    candidate: CandidateT | None = None
    results: tuple[CaseResult, ...] = ()
    p_value: float | None = Field(default=None, ge=0, le=1, allow_inf_nan=False)


class AdoptionGate(StrictModel):
    """What a gain must show to be called an improvement."""

    min_test_groups: int = Field(ge=1)
    # Below 0.5, so that `improved` always means more groups gained than lost.
    max_p_value: float = Field(default=0.05, gt=0, lt=0.5)


@dataclass(frozen=True, slots=True)
class Improvement(Generic[CandidateT, CaseT]):
    """What the host gives. Anything absent from `candidate_model` cannot be changed."""

    id: str
    version: str
    quota: WorkflowQuota
    candidate_model: type[CandidateT]
    case_model: type[CaseT]
    propose: WorkflowDefinition[ProposalInput[CandidateT, CaseT], CandidateT]
    evaluate: WorkflowDefinition[Trial[CandidateT, CaseT], Score]
    gate: AdoptionGate

    def __post_init__(self) -> None:
        # Checked here: at run time a mismatch would only show once the evaluations are paid.
        candidate, case = self.candidate_model, self.case_model
        if (self.propose.input_model is not ProposalInput[candidate, case]  # type: ignore[valid-type]
                or self.propose.output_model is not candidate):
            raise TypeError("propose must take ProposalInput[candidate_model, case_model] and return candidate_model")
        if (self.evaluate.input_model is not Trial[candidate, case]  # type: ignore[valid-type]
                or self.evaluate.output_model is not Score):
            raise TypeError("evaluate must take Trial[candidate_model, case_model] and return Score")
