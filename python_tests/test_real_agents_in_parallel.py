"""Passage à l'échelle en largeur, sans simulation : 10 vrais agents ensemble.

Scénario : « la meilleure entreprise de 10 pays ». Un agent Claude Code par pays, chacun dans
son Pod Kubernetes, lancés en parallèle par `asyncio.gather` ; une étape de code agrège leurs
réponses typées et désigne la plus grosse capitalisation.

Rien n'est simulé : vrai moteur, vrai backend Kubernetes, vrai CLI Claude Code, vrai modèle.
Le backend est seulement enveloppé pour compter les Pods actifs (création -> nettoyage).

Opt-in, payant (environ 10 tours d'agent) :
    AGENT_ENGINE_PY_REAL_CLAUDE=1
    AGENT_ENGINE_REAL_NAMESPACE=<namespace des tentatives, quota >= 10 Pods>
    AGENT_ENGINE_REAL_IMAGE=<image des tentatives : worker AgentEngine + claude>
    AGENT_ENGINE_REAL_CLAUDE_VERSION=<sortie de `claude --version` dans l'image>
    AGENT_ENGINE_REAL_MODEL=<modèle Claude, défaut sonnet>
    CLAUDE_CODE_OAUTH_TOKEN=<jeton, injecté par tentative, jamais sur argv>
KUBECONFIG désigne le cluster cible.
"""
from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass
from typing import Literal
from pathlib import Path

import pytest

from agentengine import (
    AgentDefinition, AgentQuota, CLIEngine, DurableSteps, EngineConfig, EngineRuntimeConfig, ModelDefinition,
    SecretRef, StrictModel, WorkflowAgentEngine, WorkflowContext, WorkflowDefinition, WorkflowQuota,
)
from agentengine.agent.application.ports import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure.backends import KubernetesBackend
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig
from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.environ.get("AGENT_ENGINE_PY_REAL_CLAUDE") != "1",
        reason="Opt-in : cluster Kubernetes, image Claude Code et jeton réels (payant)",
    ),
]

COUNTRIES = (
    "France", "Allemagne", "Japon", "États-Unis", "Chine",
    "Inde", "Brésil", "Royaume-Uni", "Corée du Sud", "Suisse",
)
TOKEN = "CLAUDE_CODE_OAUTH_TOKEN"


class Country(StrictModel):
    country: str


class Company(StrictModel):
    country: str
    name: str
    market_cap_usd_bn: float


class Countries(StrictModel):
    countries: list[str]


class Ranking(StrictModel):
    companies: list[Company]
    champion: Company


class EnvSecrets:
    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        assert ref.id == TOKEN
        return os.environ[TOKEN]


@dataclass
class CountingBackend:
    """Le vrai backend, plus le nombre de Pods actifs : instrumentation, pas simulation."""
    inner: KubernetesBackend
    active: int = 0
    peak: int = 0
    started: int = 0

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        instance = await self.inner.start(request)
        self.started += 1
        self.active += 1
        self.peak = max(self.peak, self.active)
        return instance

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        return await self.inner.get_status(attempt_id)

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        return await self.inner.get_result(attempt_id)

    async def get_observations(self, attempt_id: str) -> str | None:
        return await self.inner.get_observations(attempt_id)

    async def stop(self, attempt_id: str, mode: Literal["graceful", "force"]) -> None:
        await self.inner.stop(attempt_id, mode)

    async def cleanup(self, attempt_id: str) -> None:
        await self.inner.cleanup(attempt_id)
        self.active -= 1


RESEARCHER = AgentDefinition[Country, Company](
    id="researcher", engine="claude", model="claude", input_model=Country, output_model=Company,
    quota=AgentQuota(timeout_ms=300_000, max_attempts=2),
    allowed_secrets=(SecretRef(id=TOKEN),),
    prompt=(
        "Tu reçois un pays. Réponds avec l'entreprise cotée dont le siège est dans ce pays et qui a "
        "la plus grosse capitalisation boursière selon tes connaissances, et cette capitalisation "
        "approximative en milliards de dollars US. Recopie le pays reçu tel quel dans `country`. "
        "N'utilise aucun outil."
    ),
)


async def test_ten_real_agents_one_per_country_work_together(tmp_path: Path) -> None:
    rankings: list[Ranking] = []

    async def best_company_per_country(ctx: WorkflowContext[Countries]) -> Ranking:
        companies = await asyncio.gather(*(
            ctx.step.agent(f"best/{country}", RESEARCHER, Country(country=country))
            for country in ctx.input.countries
        ))

        async def rank(found: Ranking) -> Ranking:
            champion = max(found.companies, key=lambda c: c.market_cap_usd_bn)
            ranked = found.model_copy(update={"champion": champion})
            rankings.append(ranked)
            return ranked
        return await ctx.step.code(
            "rank", Ranking(companies=list(companies), champion=companies[0]), rank, output_model=Ranking,
        )

    backend = CountingBackend(KubernetesBackend(KubernetesBackendConfig(
        namespace=os.environ["AGENT_ENGINE_REAL_NAMESPACE"], image=os.environ["AGENT_ENGINE_REAL_IMAGE"],
    )))
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "db.sqlite", max_active_attempts=len(COUNTRIES),
                            poll_interval_s=0.5),
        backend, EnvSecrets(),
    )
    engine.register_engine(CLIEngine(EngineConfig(
        id="claude", provider="claude-code", expected_version=os.environ["AGENT_ENGINE_REAL_CLAUDE_VERSION"],
        secret_env=(TOKEN,),
    )))
    engine.register_model(ModelDefinition(
        id="claude", provider="claude-code", options={"model": os.environ.get("AGENT_ENGINE_REAL_MODEL", "sonnet")},
    ))
    engine.register_agent(RESEARCHER)
    engine.register_workflow(WorkflowDefinition[Countries, Ranking](
        id="best-companies", version="1", quota=WorkflowQuota(timeout_ms=900_000),
        input_model=Countries, output_model=Ranking, handler=best_company_per_country,
    ))

    began = time.monotonic()
    await engine.start()
    try:
        submission = await engine.submit_workflow("best-companies", {"countries": list(COUNTRIES)})
        async with asyncio.timeout(900):
            while True:
                snap = engine.ledger.get_submission("best-companies", submission)
                assert isinstance(snap, SubmissionSnapshot)
                run_id = snap.admission.workflow_run_id
                run = engine.ledger.get_run(run_id) if run_id is not None else None
                if run is not None and run.status not in ("queued", "running"):
                    break
                await asyncio.sleep(1)
        elapsed = time.monotonic() - began
        assert run_id is not None
        steps = DurableSteps(engine.ledger, run_id).snapshots()
    finally:
        await engine.stop()

    report = "\n".join(f"  {s.key}: {s.status} {s.attempts}" for s in steps)
    assert run.status == "completed", f"run {run.status}\n{report}"
    ranking = rankings[-1]
    for company in ranking.companies:
        print(f"{company.country:>14} : {company.name} ({company.market_cap_usd_bn:.0f} G$)")
    print(f"Champion : {ranking.champion.name} ({ranking.champion.country}). "
          f"Pods simultanés : {backend.peak}, lancés : {backend.started}, durée : {elapsed:.0f} s")

    # Un agent par pays, dans l'ordre, avec une réponse typée plausible.
    assert [c.country for c in ranking.companies] == list(COUNTRIES)
    assert all(c.name.strip() and c.market_cap_usd_bn > 0 for c in ranking.companies)
    assert ranking.champion == max(ranking.companies, key=lambda c: c.market_cap_usd_bn)
    assert [s.kind for s in steps].count("agent") == len(COUNTRIES)
    assert all(s.status == "completed" for s in steps)
    # Ensemble, pas l'un après l'autre : les 10 Pods ont tourné en même temps.
    assert backend.peak == len(COUNTRIES)
    assert backend.active == 0
