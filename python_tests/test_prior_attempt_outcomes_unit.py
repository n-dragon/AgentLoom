"""Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise : analyse du journal (identité d'appel, empreinte, extrait masqué), transmission bornée
(plafond configurable, budget d'octets, requête worker de 64 Kio), collecte dans le worker et
compteurs du rapport distinguant appels hérités et appels nouveaux."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from agentengine import AttemptObservations, PriorAttemptOutcomes, ToolCallObservation, parse_observations
from agentengine.agent.application.execution import IsolatedAgentRunner
from agentengine.agent.domain.contracts import ModelDefinition
from agentengine.agent.application.ports import EngineContext
from agentengine.agent.domain.observations import (
    DEFAULT_PRIOR_TOOL_CALLS, MAX_CALL_ID, MAX_PRIOR_OUTCOMES_BYTES, MAX_PRIOR_TOOL_CALLS, MAX_RESULT_EXCERPT,
)
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, MAX_WORKER_REQUEST, WorkerRequest
from agentengine.agent.infrastructure.worker import _prompt, _tool_events, _tool_event_consumer
from agentengine.engine import EngineRuntimeConfig
from agentengine.workflow.infrastructure.reports import build_workflow_runs_report, render_workflow_runs_html

DIGEST = "sha256:" + "a" * 64
TOKEN = "ghp_" + "B" * 36


def _line(**fields: object) -> str:
    return json.dumps({"v": 1, **fields})


def _request(provider: str = "codex") -> WorkerRequest:
    fields: dict[str, object] = dict(
        run_id="r", attempt_id="a", provider=provider, executable=provider, expected_version="1",
        model="vendor/model", secret_env=("CURSOR_API_KEY" if provider == "cursor" else "CODEX_API_KEY",),
        input_payload={}, output_json_schema={"type": "object"},
    )
    if provider == "cursor":
        fields["mode"] = "ask"
    return WorkerRequest.model_validate(fields)


def test_parser_keeps_identity_digest_and_a_redacted_bounded_excerpt() -> None:
    secret = "s3cret-value-0123456789"
    raw = "\n".join((
        _line(kind="tool_started", at=1, seq=0, tool="Bash", callId="c-1", argsDigest=DIGEST),
        # The secret straddles the bound: redacted first, so no part of it survives the cut.
        _line(kind="tool_finished", at=2, seq=0, status="failed",
              resultExcerpt="x" * (MAX_RESULT_EXCERPT - 5) + secret),
        _line(kind="tool_started", at=3, seq=1, tool="Read", callId="bad\nid", argsDigest="md5:00"),
    ))
    observed = parse_observations(raw, (secret,))
    assert observed.status == "complete"
    first, second = observed.tool_calls
    assert (first.call_id, first.args_digest, first.status) == ("c-1", DIGEST, "failed")
    assert first.result_excerpt is not None and len(first.result_excerpt) == MAX_RESULT_EXCERPT
    assert "s3cret" not in first.result_excerpt
    # Invalid identity or digest: dropped, never copied as is.
    assert (second.call_id, second.args_digest, second.status) == (None, None, "unfinished")


def test_call_identity_touched_by_the_secret_policy_is_never_kept() -> None:
    secret = "s3cret-value-0123456789"
    raw = "\n".join((
        _line(kind="tool_started", at=1, seq=0, tool="Bash", callId=f"id-{secret}"),
        _line(kind="tool_started", at=2, seq=1, tool="Bash", callId=f"id-{TOKEN}"),
        _line(kind="tool_started", at=3, seq=2, tool="Bash", callId="id-plain"),
    ))
    calls = parse_observations(raw, (secret,)).tool_calls
    assert [call.call_id for call in calls] == [None, None, "id-plain"]
    # Also when handed over from an observation that would carry one.
    leaked = AttemptObservations(status="complete", tool_calls=(
        ToolCallObservation(tool="Bash", status="succeeded", started_at_ms=0, call_id=f"x-{TOKEN}"),
    ))
    assert PriorAttemptOutcomes.from_observations("a", leaked).tool_calls[0].call_id is None


def test_unknown_secret_values_keep_no_excerpt_and_no_call_identity() -> None:
    raw = "\n".join((
        _line(kind="tool_started", at=1, seq=0, tool="Read", callId="c-1"),
        _line(kind="tool_finished", at=2, seq=0, status="succeeded", resultExcerpt="maybe a rotated secret"),
        _line(kind="tool_started", at=3, seq=1, tool="Bash", callId="id-from-injected-value"),
    ))
    unknown = parse_observations(raw, None).tool_calls
    assert [(c.result_excerpt, c.call_id) for c in unknown] == [(None, None), (None, None)]
    # The call itself and its status stay: only the values the policy cannot check are dropped.
    assert [c.status for c in unknown] == ["succeeded", "unfinished"]
    known = parse_observations(raw, ()).tool_calls
    assert (known[0].result_excerpt, known[0].call_id) == ("maybe a rotated secret", "c-1")


@pytest.mark.asyncio
async def test_a_recovered_attempt_whose_secrets_are_unknown_exposes_no_excerpt() -> None:
    raw = "\n".join((
        _line(kind="tool_started", at=1, seq=0, tool="Read", callId="tok-injected-secret-value"),
        _line(kind="tool_finished", at=2, seq=0, status="succeeded", resultExcerpt="contenu"),
    ))

    class Backend:
        async def get_observations(self, attempt_id: str) -> str | None:
            return raw

    runner = IsolatedAgentRunner(Backend(), {}, {})  # type: ignore[arg-type]
    # Not started by this process (host restarted): its injected values are not known.
    recovered = (await runner.observations("recovered")).tool_calls[0]
    assert (recovered.result_excerpt, recovered.call_id) == (None, None)
    prior = PriorAttemptOutcomes.from_observations("recovered", await runner.observations("recovered"))
    assert (prior.tool_calls[0].call_id, prior.tool_calls[0].status) == (None, "done")
    runner._secret_values["started"] = ()
    started = (await runner.observations("started")).tool_calls[0]
    assert (started.result_excerpt, started.call_id) == ("contenu", "tok-injected-secret-value")


def test_a_malformed_end_keeps_the_call_in_doubt() -> None:
    raw = "\n".join((
        _line(kind="tool_started", at=1, seq=0, tool="Write", callId="c-1"),
        _line(kind="tool_finished", at=2, seq=0, status="done?"),
    ))
    observed = parse_observations(raw)
    assert observed.status == "invalid"
    assert [(c.call_id, c.status) for c in observed.tool_calls] == [("c-1", "unfinished")]
    prior = PriorAttemptOutcomes.from_observations("a", observed)
    assert [c.status for c in prior.tool_calls] == ["in_doubt"]


def test_outcomes_are_capped_keeping_in_doubt_then_most_recent_calls() -> None:
    calls = (ToolCallObservation(tool="Bash", status="unfinished", started_at_ms=0),) + tuple(
        ToolCallObservation(tool="Edit", status="succeeded", started_at_ms=n, result_excerpt="ok")
        for n in range(1, DEFAULT_PRIOR_TOOL_CALLS + 5)
    )
    observed = AttemptObservations(status="complete", tool_calls=calls)
    outcomes = PriorAttemptOutcomes.from_observations("a-1", observed)
    assert outcomes.observations == "truncated"  # Incomplete list, said so.
    assert len(outcomes.tool_calls) == DEFAULT_PRIOR_TOOL_CALLS
    assert outcomes.tool_calls[0].status == "in_doubt"  # Order of the journal preserved.
    assert all(c.status == "done" for c in outcomes.tool_calls[1:])

    three = PriorAttemptOutcomes.from_observations("a-1", observed, max_calls=3)
    assert [c.status for c in three.tool_calls] == ["in_doubt", "done", "done"]

    small = PriorAttemptOutcomes.from_observations("a-1", AttemptObservations(status="complete", tool_calls=(
        ToolCallObservation(tool="Edit", status="succeeded", started_at_ms=1, result_excerpt="ok"),
        ToolCallObservation(tool="Bash", status="unfinished", started_at_ms=2),
    )))
    assert small.observations == "complete"
    assert [(c.status, c.outcome, c.result_excerpt) for c in small.tool_calls] == [
        ("done", "succeeded", "ok"), ("in_doubt", None, None),
    ]


def _heavy(count: int) -> AttemptObservations:
    """Largest calls: identity and excerpt at their bound, 4-byte characters."""
    return AttemptObservations(status="complete", tool_calls=tuple(
        ToolCallObservation(
            tool="T" * 64, status="unfinished" if n == count - 1 else "succeeded", started_at_ms=n,
            call_id=("\U0001F600" * MAX_CALL_ID)[:MAX_CALL_ID - 4] + f"{n:04d}", args_digest=DIGEST,
            result_excerpt=None if n == count - 1 else "\U0001F600" * MAX_RESULT_EXCERPT,
        ) for n in range(count)
    ))


def test_outcomes_respect_their_serialized_budget() -> None:
    outcomes = PriorAttemptOutcomes.from_observations("a", _heavy(MAX_PRIOR_TOOL_CALLS), max_calls=MAX_PRIOR_TOOL_CALLS)
    assert outcomes.size() <= MAX_PRIOR_OUTCOMES_BYTES
    assert outcomes.observations == "truncated"
    assert 0 < len(outcomes.tool_calls) < MAX_PRIOR_TOOL_CALLS
    assert outcomes.tool_calls[-1].status == "in_doubt"
    assert outcomes.within(100).tool_calls == ()


def test_worker_request_stays_within_64_kib_with_inherited_calls() -> None:
    engine = CLIEngine(EngineConfig(id="codex", provider="codex", expected_version="1", secret_env=("CODEX_API_KEY",)))
    outcomes = PriorAttemptOutcomes.from_observations("a", _heavy(60), max_calls=60)
    assert outcomes.size() > 20_000
    # A large input leaves less room than the outcomes' own budget.
    payload: dict[str, object] = {"text": "x" * 40_000}
    argv = engine.command(EngineContext(
        run_id="r", attempt_id="a2", input_payload=payload, output_json_schema={"type": "object"},
        model=ModelDefinition(id="m", provider="codex", options={"model": "vendor/model"}),
        options={}, prior_attempt_outcomes=outcomes,
    ))
    encoded = argv[3]
    assert len(encoded.encode("utf-8")) <= MAX_WORKER_REQUEST
    sent = WorkerRequest.model_validate_json(encoded, strict=True).prior_attempt_outcomes
    assert sent is not None and sent.observations == "truncated"
    assert 0 < len(sent.tool_calls) < len(outcomes.tool_calls)
    assert sent.tool_calls[-1].status == "in_doubt"


def test_prior_tool_calls_cap_is_configurable_and_bounded(tmp_path: Path) -> None:
    assert EngineRuntimeConfig(storage_path=tmp_path / "s", max_prior_tool_calls=10).max_prior_tool_calls == 10
    for invalid in (-1, MAX_PRIOR_TOOL_CALLS + 1):
        with pytest.raises(ValueError):
            EngineRuntimeConfig(storage_path=tmp_path / "s", max_prior_tool_calls=invalid)
    with pytest.raises(ValueError):
        IsolatedAgentRunner(object(), {}, {}, max_prior_tool_calls=MAX_PRIOR_TOOL_CALLS + 1)  # type: ignore[arg-type]


def test_worker_journals_identity_digest_and_redacted_excerpt_never_the_arguments() -> None:
    secret = "s3cret-value-0123456789"
    raw = b"\n".join(json.dumps(event).encode() for event in (
        {"type": "item.started", "item": {"id": "item_7", "type": "command_execution", "command": f"rm -rf /x {secret}"}},
        {"type": "item.completed", "item": {"id": "item_7", "type": "command_execution", "status": "completed",
                                            "aggregated_output": f"removed {secret} {TOKEN} " + "y" * 400}},
        {"type": "item.started", "item": {"id": "item_8", "type": "command_execution", "command": "rm -rf /y"}},
    ))
    events: list[dict[str, object]] = []
    consume = _tool_event_consumer(_request(), events.append, (secret,))
    for line in raw.splitlines():
        consume(json.loads(line))
    started, finished, other = events
    assert started["callId"] == "item_7"
    digest = started["argsDigest"]
    assert isinstance(digest, str) and digest.startswith("sha256:") and len(digest) == 71
    assert other["argsDigest"] != digest  # Different arguments, distinct digests.
    excerpt = finished["resultExcerpt"]
    assert isinstance(excerpt, str) and len(excerpt) == MAX_RESULT_EXCERPT
    assert excerpt.startswith("removed [REDACTED] [REDACTED]")
    dumped = json.dumps(events)
    assert "rm -rf" not in dumped and secret not in dumped and TOKEN not in dumped
    # Parsed by the host: kept as is.
    journal = "\n".join(json.dumps(e) for e in events)
    parsed = parse_observations(journal, (secret,)).tool_calls
    assert (parsed[0].args_digest, parsed[0].result_excerpt) == (digest, excerpt)

    # First attempt: no inherited outcomes in the prompt.
    assert "priorAttemptOutcomes" not in json.loads(_prompt(_request()))


@pytest.mark.parametrize(("provider", "records"), [
    ("opencode", [
        {"type": "tool_use", "part": {"callID": "c1", "tool": "bash", "state": {
            "status": "completed", "input": {"command": "ls"}, "output": "a.txt"}}},
    ]),
    ("cursor", [
        {"type": "tool_call", "subtype": "started", "call_id": "c1",
         "tool_call": {"shellToolCall": {"args": {"command": "ls"}}}},
        {"type": "tool_call", "subtype": "completed", "call_id": "c1",
         "tool_call": {"shellToolCall": {"args": {"command": "ls"}, "result": {"stdout": "a.txt"}}}},
    ]),
    ("acp", [
        {"sessionUpdate": "tool_call", "toolCallId": "c1", "kind": "execute", "rawInput": {"command": "ls"}},
        {"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed", "rawOutput": "a.txt"},
    ]),
])
def test_each_provider_exposing_arguments_and_results_yields_digest_and_excerpt(
    provider: str, records: list[dict[str, object]],
) -> None:
    raw = b"\n".join(json.dumps(record).encode() for record in records)
    events = _tool_events(_request(provider), raw)
    assert [e["kind"] for e in events] == ["tool_started", "tool_finished"]
    assert str(events[0]["argsDigest"]).startswith("sha256:")
    assert "a.txt" in str(events[1]["resultExcerpt"])
    assert "ls" not in json.dumps(events[0])


def test_report_counts_inherited_calls_apart_from_new_ones(tmp_path: Path) -> None:
    import asyncio

    from test_prior_attempt_outcomes import (
        INTERRUPTED_JOURNAL, RETRY_JOURNAL, Plan, SimulatedBackend, _completed, _engine, _run_id,
    )

    path = tmp_path / "state.sqlite"
    backend = SimulatedBackend([Plan(hang=True, journal=INTERRUPTED_JOURNAL), Plan(journal=RETRY_JOURNAL)])

    async def scenario() -> None:
        engine = _engine(path, backend)
        await engine.start()
        try:
            run_id = await _run_id(engine, await engine.submit_workflow("w", {"prompt": "agir"}))
            await _completed(engine, run_id)
        finally:
            await engine.stop()

    asyncio.run(scenario())
    report = build_workflow_runs_report(path)
    (step,) = report.runs[0].steps
    # Attempt 1: 3 own calls; attempt 2: 1 own call, 3 inherited.
    assert (step.attempts, step.tool_calls, step.inherited_tool_calls) == (2, 4, 3)
    assert "<th>Inherited calls</th>" in render_workflow_runs_html(report)
    assert report.as_json_data()["runs"][0]["steps"][0]["inherited_tool_calls"] == 3  # type: ignore[index]
