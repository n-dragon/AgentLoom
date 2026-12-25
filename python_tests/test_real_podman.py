"""Run only in the explicit GitHub Actions rootless Podman integration job."""
from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import pytest

from agentengine import (
    AgentQuota, WorkflowQuota,
    DurableSteps,
    AgentDefinition, CLIEngine, EngineConfig, EngineRuntimeConfig, ModelDefinition,
    PodmanBackend, SecretRef, StrictModel, WorkflowAgentEngine, WorkflowContext,
    WorkflowDefinition,
)
from agentengine.agent.application.ports import StartAttempt
from agentengine.agent.infrastructure.engines import WorkerRequest
from agentengine.agent.infrastructure.mounts import PodmanBackendConfig, PodmanConnection


IMAGE = "localhost/agentengine-python-fixture:test"


def _require_local_fixture() -> None:
    # PY-PODMAN-TEST-PREFLIGHT: fail before the workflow can start a container.
    cmd = ("podman", "--remote=false")
    try:
        info = subprocess.run(
            (*cmd, "info", "--format", "{{.Host.Security.Rootless}}"),
            capture_output=True, text=True, timeout=20, check=False,
        )
        if info.returncode != 0 or info.stdout.strip() != "true":
            pytest.fail("Local rootless Podman is required for this recipe", pytrace=False)
        image = subprocess.run(
            (*cmd, "image", "exists", IMAGE), capture_output=True,
            timeout=20, check=False,
        )
        if image.returncode != 0:
            pytest.fail("The Podman fixture image must already be available locally", pytrace=False)
    except (OSError, subprocess.SubprocessError):
        pytest.fail("Cannot verify the local Podman test prerequisites", pytrace=False)


class Input(StrictModel):
    source: str


class Review(StrictModel):
    approved: bool


class Output(StrictModel):
    accepted: bool


class FixtureSecrets:
    async def resolve(
        self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str,
    ) -> str:
        assert ref.id == "CODEX_API_KEY"
        return "fixture_secret_never_log_or_persist"


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.environ.get("AGENT_ENGINE_PY_PODMAN") != "1",
    reason="Requires opt-in real Podman fixture image",
)
async def test_real_podman_isolated_python_agent_step(tmp_path: Path) -> None:
    _require_local_fixture()
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"),
        image=IMAGE,
    ))
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(
            storage_path=tmp_path / "isolated.sqlite",
            poll_interval_s=0.03, max_active_attempts=2,
        ),
        backend,
        FixtureSecrets(),
    )
    engine.register_engine(CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="fixture-1.0",
        secret_env=("CODEX_API_KEY",),
    )))
    engine.register_model(ModelDefinition(
        id="fixture-model", provider="codex", options={"model": "fixture/model"},
    ))
    reviewer = AgentDefinition[Input, Review](
        id="reviewer", engine="codex", model="fixture-model",
        input_model=Input, output_model=Review, quota=AgentQuota(timeout_ms=30_000),
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
    )
    engine.register_agent(reviewer)

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.agent("review", reviewer, ctx.input)
        return Output(accepted=answer.approved)

    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="real-podman", version="1", quota=WorkflowQuota(timeout_ms=30_000),
        input_model=Input, output_model=Output, handler=handler,
    ))
    await engine.start()
    try:
        sub = await engine.submit_workflow("real-podman", {"source": "fixed"})
        async with asyncio.timeout(25):
            while True:
                from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot
                snap = engine.ledger.get_submission("real-podman", sub)
                assert isinstance(snap, SubmissionSnapshot)
                rid = snap.admission.workflow_run_id
                if rid is not None:
                    run = engine.ledger.get_run(rid)
                    if run is not None and run.status in (
                        "completed", "failed", "cancelled", "timed_out", "indeterminate",
                    ):
                        assert run.status == "completed"
                        steps = DurableSteps(engine.ledger, rid).snapshots()
                        assert len(steps) == 1
                        assert steps[0].kind == "agent"
                        assert steps[0].attempts == ("committed",)
                        break
                await asyncio.sleep(0.05)
    finally:
        await engine.stop()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.environ.get("AGENT_ENGINE_PY_PODMAN") != "1",
    reason="Requires opt-in real Podman fixture image",
)
async def test_real_podman_agent_environment_without_bind_mount(tmp_path: Path) -> None:
    """Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur: same environment contract as Kubernetes, without `allowed_mount_roots`."""
    from agentengine.agent.domain.environment import AgentEnvironment, EnvironmentFile, EnvironmentRef, PrepareCommand
    from agentengine.agent.infrastructure.host_catalog import HostCatalog
    from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot

    _require_local_fixture()
    root = tmp_path.resolve() / "inputs"
    (root / "skills" / "review").mkdir(parents=True)
    (root / "skills" / "review" / "SKILL.md").write_text("review", encoding="utf-8")
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "environment.sqlite", poll_interval_s=0.03),
        PodmanBackend(PodmanBackendConfig(
            connection=PodmanConnection(mode="local"), image=IMAGE, allowed_input_roots=(str(root),),
        )),
        FixtureSecrets(),
        environment_resolver=HostCatalog({"review": AgentEnvironment(
            files=(EnvironmentFile(source=str(root / "skills"), destination="skills"),),
            prepare=(PrepareCommand(argv=("cp", "skills/review/SKILL.md", "prepared.txt"), timeout_s=30),),
        )}),
    )
    engine.register_engine(CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="fixture-1.0", secret_env=("CODEX_API_KEY",),
    )))
    engine.register_model(ModelDefinition(
        id="fixture-model", provider="codex", options={"model": "fixture/model"},
    ))
    reviewer = AgentDefinition[Input, Review](
        id="reviewer", engine="codex", model="fixture-model",
        input_model=Input, output_model=Review, quota=AgentQuota(timeout_ms=60_000),
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
        environment=EnvironmentRef(id="review"),
    )
    engine.register_agent(reviewer)

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        return Output(accepted=(await ctx.step.agent("review", reviewer, ctx.input)).approved)

    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="real-podman-environment", version="1", quota=WorkflowQuota(timeout_ms=60_000),
        input_model=Input, output_model=Output, handler=handler,
    ))
    await engine.start()
    try:
        sub = await engine.submit_workflow("real-podman-environment", {"source": "workspace"})
        async with asyncio.timeout(60):
            while True:
                snap = engine.ledger.get_submission("real-podman-environment", sub)
                assert isinstance(snap, SubmissionSnapshot)
                rid = snap.admission.workflow_run_id
                run = engine.ledger.get_run(rid) if rid is not None else None
                if run is not None and run.status in (
                    "completed", "failed", "cancelled", "timed_out", "indeterminate",
                ):
                    assert run.status == "completed"
                    break
                await asyncio.sleep(0.05)
    finally:
        await engine.stop()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.environ.get("AGENT_ENGINE_PY_PODMAN") != "1",
    reason="Requires opt-in real Podman fixture image",
)
async def test_real_podman_request_refused_by_the_worker_leaves_a_readable_result() -> None:
    """Request of another version: the worker exits 1, and its code 31 is still read from the stopped container."""
    import json
    import uuid

    _require_local_fixture()
    backend = PodmanBackend(PodmanBackendConfig(connection=PodmanConnection(mode="local"), image=IMAGE))
    attempt_id = str(uuid.uuid4())
    valid = WorkerRequest(
        provider="codex", executable="codex", expected_version="fixture-1.0", model="fixture/model",
        run_id="run-refused", attempt_id=attempt_id, secret_env=("CODEX_API_KEY",),
        input_payload={}, output_json_schema={"type": "object"},
    )
    # A valid request plus one unknown field only: the refusal comes from that field.
    request = json.dumps({**json.loads(valid.model_dump_json()), "field_of_a_newer_host": True})
    await backend.start(StartAttempt(
        run_id="run-refused", attempt_id=attempt_id, agent_id="reviewer",
        argv=("python", "-m", "agentengine.agent.infrastructure.worker", request),
    ))
    try:
        async with asyncio.timeout(25):
            while (await backend.get_status(attempt_id)).status not in ("completed", "failed"):
                await asyncio.sleep(0.05)
        assert (await backend.get_status(attempt_id)).status == "failed"
        result = await backend.get_result(attempt_id)
        assert result is not None
        assert (result.run_id, result.payload, result.technical_exit_code) == ("run-refused", None, 31)
    finally:
        await backend.cleanup(attempt_id)
