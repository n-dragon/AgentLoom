"""Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise : appels d'outils terminés d'une tentative d'agent interrompue, conservés et exposés à la reprise.

Recettes d'acceptation, au comportement observable :

- moteur simulé tué (délai de tentative dépassé) après deux appels d'outils terminés et un
  troisième en cours : la tentative 2 de la même étape reçoit en entrée typée
  (`PriorAttemptOutcomes`, champ `prior_attempt_outcomes` de la requête worker) deux appels
  `done` et un `in_doubt`, avec nom, identifiant d'appel et empreinte des arguments ;
- l'extrait de résultat exposé est masqué selon la politique de secrets (valeurs de secrets
  connues et formes de jetons usuelles), jamais transmis en clair ;
- un moteur sans flux d'observations donne une absence signalée (`unavailable`), pas
  « aucun effet » ;
- les appels hérités restent distincts des appels nouveaux de la tentative 2, durablement
  dans le journal (relus après redémarrage de l'hôte) ;
- un rejeu après commit de l'étape ne relance rien et ne retransmet pas ces données comme un
  effet nouveau à une autre étape.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from agentengine import (
    AgentDefinition, AgentQuota, ModelDefinition, SecretRef, StrictModel,
    WorkflowContext, WorkflowDefinition, WorkflowQuota,
)
from agentengine.agent.domain.observations import AttemptSessionSnapshot
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure.engines import CLIEngine, EngineConfig, WorkerRequest
from agentengine.agent.infrastructure.worker import _prompt
from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine

SECRET = "valeur-secrete-de-test-0123456789"
TOKEN = "ghp_" + "A" * 36
DIGEST_READ = "sha256:" + "1" * 64
DIGEST_WRITE = "sha256:" + "2" * 64
DIGEST_BASH = "sha256:" + "3" * 64


class Req(StrictModel):
    prompt: str


class Res(StrictModel):
    accepted: bool


def _event(kind: str, at: int, **fields: object) -> str:
    return json.dumps({"v": 1, "kind": kind, "at": at, **fields})


# Tentative tuée : deux appels terminés, un troisième commencé sans résultat observé.
INTERRUPTED_JOURNAL = "\n".join((
    _event("tool_started", 1_000, seq=0, tool="Read", callId="call-1", argsDigest=DIGEST_READ),
    _event("tool_finished", 1_010, seq=0, status="succeeded",
           resultExcerpt=f"contenu lu {SECRET} et jeton {TOKEN}"),
    _event("tool_started", 1_020, seq=1, tool="Write", callId="call-2", argsDigest=DIGEST_WRITE),
    _event("tool_finished", 1_030, seq=1, status="succeeded", resultExcerpt="fichier écrit"),
    _event("tool_started", 1_040, seq=2, tool="Bash", callId="call-3", argsDigest=DIGEST_BASH),
))

# Tentative 2 : un seul appel nouveau, le sien.
RETRY_JOURNAL = "\n".join((
    _event("tool_started", 2_000, seq=0, tool="Grep", callId="call-9", argsDigest="sha256:" + "9" * 64),
    _event("tool_finished", 2_005, seq=0, status="succeeded", resultExcerpt="rien"),
    _event("session", 2_100, durationMs=100),
))


@dataclass
class Plan:
    """Comportement d'une tentative simulée, dans l'ordre des démarrages."""
    hang: bool = False  # Reste « running » : tuée par le délai de la tentative.
    journal: str | None = None
    payload: dict[str, object] | None = field(default_factory=lambda: dict[str, object](accepted=True))
    release: asyncio.Event | None = None  # Termine une tentative restée en cours quand l'événement est levé.


@dataclass
class SimulatedBackend:
    plans: list[Plan]
    starts: list[StartAttempt] = field(default_factory=list)
    by_attempt: dict[str, Plan] = field(default_factory=dict)
    cleaned: set[str] = field(default_factory=set)
    stopped: set[str] = field(default_factory=set)

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        plan = self.plans[len(self.starts)]
        self.starts.append(request)
        self.by_attempt[request.attempt_id] = plan
        return ExecutionInstance("container", request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        plan = self.by_attempt[attempt_id]
        if plan.hang or (plan.release is not None and not plan.release.is_set()):
            return AttemptStatus(attempt_id, "running")
        return AttemptStatus(attempt_id, "completed")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        run_id = self.starts[0].run_id
        return BackendResult(run_id, attempt_id, self.by_attempt[attempt_id].payload, 0)

    async def get_observations(self, attempt_id: str) -> str | None:
        if attempt_id in self.cleaned:
            return None
        return self.by_attempt[attempt_id].journal

    async def stop(self, attempt_id: str, mode: str) -> None:
        self.stopped.add(attempt_id)

    async def cleanup(self, attempt_id: str) -> None:
        self.cleaned.add(attempt_id)

    def worker_request(self, index: int) -> dict[str, object]:
        """Requête worker (JSON en argv) reçue par la tentative démarrée en position `index`."""
        value: object = json.loads(self.starts[index].argv[3])
        assert isinstance(value, dict)
        return value


class Secrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        return SECRET


ACT = AgentDefinition[Req, Res](
    id="actor", engine="codex", model="m", input_model=Req, output_model=Res,
    quota=AgentQuota(timeout_ms=300, max_attempts=2),
    allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
)
NEXT = AgentDefinition[Req, Res](
    id="follower", engine="codex", model="m", input_model=Req, output_model=Res,
    quota=AgentQuota(timeout_ms=60_000),
    allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
)


def _engine(path: Path, backend: SimulatedBackend, *, two_steps: bool = False) -> WorkflowAgentEngine:
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.01, stop_grace_s=0.05),
        backend, Secrets(),
    )
    engine.register_model(ModelDefinition(id="m", provider="codex", options={"model": "test/model"}))
    engine.register_engine(CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="test", secret_env=("CODEX_API_KEY",),
    )))
    engine.register_agent(ACT)
    engine.register_agent(NEXT)

    async def handler(ctx: WorkflowContext[Req]) -> Res:
        acted = await ctx.step.agent("act", ACT, ctx.input)
        if two_steps:
            return await ctx.step.agent("next", NEXT, ctx.input)
        return acted

    engine.register_workflow(WorkflowDefinition[Req, Res](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Req, output_model=Res, handler=handler,
    ))
    return engine


async def _run_id(engine: WorkflowAgentEngine, submission: str) -> str:
    async with asyncio.timeout(5):
        while True:
            snap = engine.ledger.get_submission("w", submission)
            if snap is not None and snap.admission.workflow_run_id:
                return snap.admission.workflow_run_id
            await asyncio.sleep(0.01)


async def _until(predicate: object, seconds: float = 5) -> None:
    assert callable(predicate)
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(0.01)


async def _completed(engine: WorkflowAgentEngine, run_id: str) -> None:
    def done() -> bool:
        run = engine.ledger.get_run(run_id)
        assert run is None or run.status not in ("failed", "indeterminate", "timed_out"), run
        return run is not None and run.status == "completed"
    await _until(done)


def _calls(prior: dict[str, object]) -> list[tuple[object, object, object, object]]:
    calls = prior["tool_calls"]
    assert isinstance(calls, list)
    return [(c["tool"], c["call_id"], c["args_digest"], c["status"]) for c in calls]


@pytest.mark.asyncio
async def test_killed_attempt_hands_done_and_in_doubt_calls_to_the_next_attempt(tmp_path: Path) -> None:
    from agentengine import PriorAttemptOutcomes

    backend = SimulatedBackend([Plan(hang=True, journal=INTERRUPTED_JOURNAL), Plan(journal=RETRY_JOURNAL)])
    engine = _engine(tmp_path / "state.sqlite", backend)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"prompt": "agir"})
        run_id = await _run_id(engine, submission)
        await _completed(engine, run_id)
    finally:
        await engine.stop()

    assert len(backend.starts) == 2
    first, second = backend.starts[0].attempt_id, backend.starts[1].attempt_id
    assert first in backend.stopped  # Tentative 1 tuée par son délai.
    # Première tentative : rien à hériter, champ omis (image worker antérieure compatible).
    assert "prior_attempt_outcomes" not in backend.worker_request(0)

    prior = backend.worker_request(1)["prior_attempt_outcomes"]
    assert isinstance(prior, dict)
    assert prior["attempt_id"] == first
    assert prior["observations"] == "complete"
    assert _calls(prior) == [
        ("Read", "call-1", DIGEST_READ, "done"),
        ("Write", "call-2", DIGEST_WRITE, "done"),
        ("Bash", "call-3", DIGEST_BASH, "in_doubt"),
    ]
    calls = prior["tool_calls"]
    assert isinstance(calls, list)
    assert calls[1]["result_excerpt"] == "fichier écrit"
    assert calls[2]["result_excerpt"] is None  # Commencé sans résultat observé : jamais `done`.
    # Entrée typée publique.
    typed = PriorAttemptOutcomes.model_validate(prior)
    assert [call.status for call in typed.tool_calls] == ["done", "done", "in_doubt"]

    # L'agent de la tentative 2 les voit dans son prompt.
    request = WorkerRequest.model_validate_json(backend.starts[1].argv[3], strict=True)
    assert "priorAttemptOutcomes" in json.loads(_prompt(request))


@pytest.mark.asyncio
async def test_exposed_result_excerpts_are_masked_by_the_secret_policy(tmp_path: Path) -> None:
    backend = SimulatedBackend([Plan(hang=True, journal=INTERRUPTED_JOURNAL), Plan(journal=RETRY_JOURNAL)])
    engine = _engine(tmp_path / "state.sqlite", backend)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"prompt": "agir"})
        run_id = await _run_id(engine, submission)
        await _completed(engine, run_id)
        session = await engine.get_attempt_session(run_id, backend.starts[1].attempt_id)
    finally:
        await engine.stop()

    raw = backend.starts[1].argv[3]
    assert "prior_attempt_outcomes" in json.loads(raw)
    assert SECRET not in raw and TOKEN not in raw
    calls = json.loads(raw)["prior_attempt_outcomes"]["tool_calls"]
    excerpt = calls[0]["result_excerpt"]
    assert isinstance(excerpt, str)
    assert "contenu lu" in excerpt and "[REDACTED]" in excerpt
    assert SECRET not in excerpt and TOKEN not in excerpt
    request = WorkerRequest.model_validate_json(raw, strict=True)
    assert SECRET not in _prompt(request) and TOKEN not in _prompt(request)
    # Ni le journal relu ni la session exposée ne contiennent la valeur en clair.
    assert isinstance(session, AttemptSessionSnapshot)
    assert session.prior_attempt_outcomes is not None
    dumped = session.prior_attempt_outcomes.model_dump_json()
    assert SECRET not in dumped and TOKEN not in dumped


@pytest.mark.asyncio
async def test_engine_without_observation_stream_reports_absence_not_no_effect(tmp_path: Path) -> None:
    backend = SimulatedBackend([Plan(hang=True, journal=None), Plan(journal=None)])
    engine = _engine(tmp_path / "state.sqlite", backend)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"prompt": "agir"})
        run_id = await _run_id(engine, submission)
        await _completed(engine, run_id)
    finally:
        await engine.stop()

    prior = backend.worker_request(1).get("prior_attempt_outcomes")
    assert isinstance(prior, dict), "l'absence d'observations doit être transmise, pas omise"
    assert prior["attempt_id"] == backend.starts[0].attempt_id
    assert prior["observations"] == "unavailable"
    assert prior["tool_calls"] == []


@pytest.mark.asyncio
async def test_inherited_calls_stay_distinct_from_new_ones_and_survive_a_host_restart(tmp_path: Path) -> None:
    from agentengine import PriorAttemptOutcomes

    path = tmp_path / "state.sqlite"
    backend = SimulatedBackend([Plan(hang=True, journal=INTERRUPTED_JOURNAL), Plan(journal=RETRY_JOURNAL)])
    engine = _engine(path, backend)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"prompt": "agir"})
        run_id = await _run_id(engine, submission)
        await _completed(engine, run_id)
        first_session = await engine.get_attempt_session(run_id, backend.starts[0].attempt_id)
    finally:
        await engine.stop()

    assert isinstance(first_session, AttemptSessionSnapshot)
    assert first_session.prior_attempt_outcomes is None  # La première tentative n'hérite de rien.

    # Hôte redémarré : relu depuis le journal durable, pas depuis la mémoire du processus.
    restarted = _engine(path, backend)
    await restarted.start()
    try:
        session = await restarted.get_attempt_session(run_id, backend.starts[1].attempt_id)
    finally:
        await restarted.stop()
    assert isinstance(session, AttemptSessionSnapshot)
    # Appels nouveaux de la tentative 2 : seulement les siens.
    assert [(c.tool, c.status) for c in session.observations.tool_calls] == [("Grep", "succeeded")]
    # Appels hérités : à part, avec leur tentative d'origine.
    inherited = session.prior_attempt_outcomes
    assert isinstance(inherited, PriorAttemptOutcomes)
    assert inherited.attempt_id == backend.starts[0].attempt_id
    assert [(c.tool, c.status) for c in inherited.tool_calls] == [
        ("Read", "done"), ("Write", "done"), ("Bash", "in_doubt"),
    ]


@pytest.mark.asyncio
async def test_replay_after_step_commit_does_not_redeliver_outcomes_as_new_effects(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite"
    release = asyncio.Event()
    backend = SimulatedBackend([
        Plan(hang=True, journal=INTERRUPTED_JOURNAL),  # act, tentative 1 : tuée.
        Plan(journal=RETRY_JOURNAL),  # act, tentative 2 : commit de l'étape.
        Plan(release=release),  # next, tentative 1 : en cours pendant le crash de l'hôte.
    ])
    engine = _engine(path, backend, two_steps=True)
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"prompt": "agir"})
        run_id = await _run_id(engine, submission)
        await _until(lambda: len(backend.starts) == 3)
    finally:
        await engine.stop()  # Hôte arrêté pendant l'étape suivante : le run sera rejoué.

    assert "prior_attempt_outcomes" in backend.worker_request(1)
    # Une autre étape n'hérite pas des appels de l'étape « act ».
    assert "prior_attempt_outcomes" not in backend.worker_request(2)

    release.set()
    replay = _engine(path, backend, two_steps=True)
    await replay.start()
    try:
        await _completed(replay, run_id)
        act_session = await replay.get_attempt_session(run_id, backend.starts[1].attempt_id)
    finally:
        await replay.stop()

    # Le rejeu relit la sortie commitée de « act » : aucune tentative nouvelle, aucun héritage retransmis.
    assert len(backend.starts) == 3
    assert isinstance(act_session, AttemptSessionSnapshot)
    assert act_session.status == "committed"
    assert act_session.prior_attempt_outcomes is not None
    assert [c.status for c in act_session.prior_attempt_outcomes.tool_calls] == ["done", "done", "in_doubt"]
