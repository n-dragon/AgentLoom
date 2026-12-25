"""Pure rules of the proof: which cases are hidden, and when a gain is proven."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Sequence
from hashlib import sha256
from math import comb, fsum

from .contracts import AdoptionGate, BenchCase, CaseT


def group_of(case: BenchCase[CaseT]) -> tuple[str, str]:
    """Group of a case; a lone case never meets a named group of the same text."""
    return ("case", case.id) if case.group is None else ("group", case.group)


def is_test(case: BenchCase[CaseT]) -> bool:
    """True when the case is hidden from the proposer.

    Depends on the group alone, so a case never changes side when the bench grows.
    Changing this rule would show past test cases to the proposer.
    """
    return sha256(":".join(group_of(case)).encode()).digest()[0] % 2 == 0


def count_test_groups(cases: Iterable[BenchCase[CaseT]]) -> int:
    return len({group_of(case) for case in cases if is_test(case)})


def measurable(test_groups: int, gate: AdoptionGate) -> bool:
    """False when even a gain on every group could not pass the gate."""
    return test_groups >= gate.min_test_groups and sign_test(test_groups, 0) <= gate.max_p_value


def sign_test(gained: int, lost: int) -> float:
    """Exact one-sided sign test: chance of at least `gained` wins if both candidates were equal."""
    total = gained + lost
    return float(sum(comb(total, wins) for wins in range(gained, total + 1)) / 2**total)


def compare(
    cases: Sequence[BenchCase[CaseT]], before: Sequence[float], after: Sequence[float], gate: AdoptionGate,
) -> tuple[bool, float]:
    """(gain proven, p-value) of paired scores, one vote per group."""
    groups: dict[tuple[str, str], tuple[list[float], list[float]]] = defaultdict(lambda: ([], []))
    for case, old, new in zip(cases, before, after, strict=True):
        groups[group_of(case)][0].append(old)
        groups[group_of(case)][1].append(new)
    totals = [(fsum(old), fsum(new)) for old, new in groups.values()]
    p_value = sign_test(sum(new > old for old, new in totals), sum(new < old for old, new in totals))
    return p_value <= gate.max_p_value and fsum(after) > fsum(before), p_value
