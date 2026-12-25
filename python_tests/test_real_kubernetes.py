"""Integration on an ephemeral kind cluster with an actual Kubernetes Pod.

Opt-in via AGENT_ENGINE_PY_K8S=1; uses a local deterministic Codex fixture,
never credentials, provider APIs, or any production cluster.
"""
from __future__ import annotations

import asyncio
from typing import cast
import os
import subprocess
from pathlib import Path

import pytest

from agentengine import (
    AgentQuota, WorkflowQuota,
    DurableSteps,
    AgentDefinition, CLIEngine, EngineConfig, EngineRuntimeConfig, ModelDefinition,
    SecretRef, StrictModel, WorkflowAgentEngine, WorkflowContext, WorkflowDefinition,
)
from agentengine.agent.infrastructure.backends import KubernetesBackend
from agentengine.agent.domain.environment import AgentEnvironment, EnvironmentFile, EnvironmentRef, PrepareCommand
from agentengine.agent.infrastructure.host_catalog import HostCatalog
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig
from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot, WorkflowLedger

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.environ.get("AGENT_ENGINE_PY_K8S") != "1",
        reason="Requires opt-in local kind cluster and preloaded fixture image",
    ),
]

NAMESPACE = "agentengine-tests"
IMAGE = "agentengine-python-fixture:test"
# Optional kubeconfig of a restricted account (examples/kubernetes/orchestrator-access.yaml):
# the backend then runs with that Role only, while the test's own checks keep the kind admin.
BACKEND_KUBECONFIG = os.environ.get("AGENT_ENGINE_PY_K8S_KUBECONFIG")


@pytest.fixture(autouse=True)
def isolated_kind_kubeconfig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # PY-KIND-CONFIG: replace (do not merge with) the operator's kubeconfig.
    try:
        config = subprocess.run(
            ("kind", "get", "kubeconfig", "--name", "agentengine-test"),
            capture_output=True, text=True, check=True, timeout=20,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        pytest.fail("A local kind cluster named agentengine-test is required", pytrace=False)
    if not config.strip():
        pytest.fail("kind returned no kubeconfig for agentengine-test", pytrace=False)
    path = tmp_path / "kind-kubeconfig"
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(config, encoding="utf-8")
    monkeypatch.setenv("KUBECONFIG", str(path))


class Input(StrictModel):
    source: str


class Review(StrictModel):
    approved: bool


class Output(StrictModel):
    accepted: bool


class AcpReview(StrictModel):
    approved: bool
    permission: str | None
    model: str
    cwd: str


class FixtureSecrets:
    async def resolve(
        self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str,
    ) -> str:
        assert ref.id == "CODEX_API_KEY"
        return "fixture_token_not_for_provider"


def _engine(
    path: Path, *, environment: AgentEnvironment | None = None, input_root: Path | None = None,
) -> WorkflowAgentEngine:
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace=NAMESPACE, image=IMAGE, kubeconfig=BACKEND_KUBECONFIG,
        allowed_input_roots=(str(input_root),) if input_root is not None else (),
    ))
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=path, poll_interval_s=0.05),
        backend, FixtureSecrets(),
        environment_resolver=HostCatalog({"fixture": environment} if environment is not None else {}),
    )
    engine.register_engine(CLIEngine(EngineConfig(
        id="codex", provider="codex", expected_version="fixture-1.0",
        secret_env=("CODEX_API_KEY",),
    )))
    engine.register_model(ModelDefinition(
        id="fixture-model", provider="codex", options={"model": "fixture/model"},
    ))
    agent = AgentDefinition[Input, Review](
        id="reviewer", engine="codex", model="fixture-model",
        input_model=Input, output_model=Review, quota=AgentQuota(timeout_ms=50_000),
        allowed_secrets=(SecretRef(id="CODEX_API_KEY"),),
        environment=EnvironmentRef(id="fixture") if environment is not None else None,
    )
    engine.register_agent(agent)

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.agent("review", agent, ctx.input)
        return Output(accepted=answer.approved)

    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="kube-fixture", version="1", quota=WorkflowQuota(timeout_ms=50_000),
        input_model=Input, output_model=Output, handler=handler,
    ))
    return engine


async def _run_id(engine: WorkflowAgentEngine, submission_id: str) -> str:
    async with asyncio.timeout(25):
        while True:
            snap = engine.ledger.get_submission("kube-fixture", submission_id)
            assert isinstance(snap, SubmissionSnapshot)
            if snap.admission.workflow_run_id is not None:
                return snap.admission.workflow_run_id
            await asyncio.sleep(0.05)


def _kubectl(*args: str) -> str:
    cmd = subprocess.run(
        ("kubectl", "--namespace", NAMESPACE, *args),
        capture_output=True, text=True, check=True, timeout=20,
    )
    return cmd.stdout


async def _no_remote_objects(attempt_id: str) -> None:
    """Wait for asynchronous Kube deletion; do not mistake --wait=false for completion."""
    async with asyncio.timeout(20):
        while True:
            pod = _kubectl("get", "pod", "-l", f"agentengine.attempt={attempt_id}",
                           "-o", "name")
            secret = _kubectl("get", "secret", f"agentengine-{attempt_id}",
                              "--ignore-not-found", "-o", "name")
            if not pod.strip() and not secret.strip():
                return
            await asyncio.sleep(0.2)


async def test_real_kubernetes_pod_secret_result_and_cleanup(tmp_path: Path) -> None:
    engine = _engine(tmp_path / "workflow.sqlite")
    await engine.start()
    try:
        sub = await engine.submit_workflow("kube-fixture", {"source": "fast"})
        rid = await _run_id(engine, sub)
        async with asyncio.timeout(40):
            while True:
                run = engine.ledger.get_run(rid)
                assert run is not None
                if run.status in ("completed", "failed", "timed_out", "indeterminate"):
                    assert run.status == "completed"
                    break
                await asyncio.sleep(0.1)
        step = DurableSteps(engine.ledger, rid).snapshots()
        assert len(step) == 1 and step[0].kind == "agent"
        assert step[0].attempts == ("committed",)
        # Verify the Secret and Pod are really cleaned on Kubernetes.
        # Attempt ID is read from the Python SQLite journal only.
        attempt = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT id FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()["id"]
        await _no_remote_objects(attempt)
    finally:
        await engine.stop()


async def test_real_kubernetes_cancel_terminates_running_pod(tmp_path: Path) -> None:
    engine = _engine(tmp_path / "cancel.sqlite")
    await engine.start()
    try:
        sub = await engine.submit_workflow("kube-fixture", {"source": "slow"})
        rid = await _run_id(engine, sub)
        # Wait for the actual remote attempt registration (not merely admission).
        async with asyncio.timeout(20):
            while True:
                row = cast(WorkflowLedger, engine._require_ledger())._db.execute(
                    "SELECT id FROM wf_imperative_attempts WHERE run_id=?", (rid,),
                ).fetchone()
                if row is not None:
                    attempt_id = row["id"]
                    break
                await asyncio.sleep(0.05)
        # Cancellation must be durable: no late business success may commit.
        assert await engine.cancel_run(rid) == "cancelled"
        assert engine.ledger.get_run(rid).status == "cancelled"  # type: ignore[union-attr]
        await _no_remote_objects(attempt_id)
        assert engine.ledger.get_run(rid).status == "cancelled"  # type: ignore[union-attr]
    finally:
        await engine.stop()



async def test_real_kubernetes_reattaches_after_runner_restart(tmp_path: Path) -> None:
    """One remote attempt, two successive Python orchestrators, no duplicate Pod."""
    path = tmp_path / "resume.sqlite"
    first = _engine(path)
    await first.start()
    try:
        sub = await first.submit_workflow("kube-fixture", {"source": "resume"})
        rid = await _run_id(first, sub)
        attempt_id: str
        async with asyncio.timeout(20):
            while True:
                row = cast(WorkflowLedger, first._require_ledger())._db.execute(
                    "SELECT id FROM wf_imperative_attempts WHERE run_id=?", (rid,),
                ).fetchone()
                if row is not None:
                    attempt_id = row["id"]
                    pod = _kubectl(
                        "get", "pod", "-l",
                        f"agentengine.attempt={attempt_id}", "-o", "name",
                    )
                    if pod.strip():
                        break
                await asyncio.sleep(0.05)
    finally:
        # Process exit leaves running attempts for replay, not deletion.
        await first.stop()

    second = _engine(path)
    await second.start()
    try:
        async with asyncio.timeout(35):
            while True:
                run = second.ledger.get_run(rid)
                assert run is not None
                if run.status in ("completed", "failed", "timed_out", "indeterminate"):
                    assert run.status == "completed"
                    break
                await asyncio.sleep(0.1)
        attempts = cast(WorkflowLedger, second._require_ledger())._db.execute(
            "SELECT id,status FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchall()
        assert len(attempts) == 1
        assert attempts[0]["id"] == attempt_id
        assert attempts[0]["status"] == "committed"
        await _no_remote_objects(attempt_id)
    finally:
        await second.stop()


def _skills(tmp_path: Path) -> Path:
    root = tmp_path.resolve() / "inputs"
    (root / "skills" / "review").mkdir(parents=True)
    (root / "skills" / "review" / "SKILL.md").write_text("review", encoding="utf-8")
    return root


async def _finished(engine: WorkflowAgentEngine, rid: str) -> str:
    async with asyncio.timeout(90):
        while True:
            run = engine.ledger.get_run(rid)
            assert run is not None
            if run.status in ("completed", "failed", "timed_out", "indeterminate"):
                return run.status
            await asyncio.sleep(0.1)


async def test_real_kubernetes_inputs_and_preparation_precede_the_engine(tmp_path: Path) -> None:
    """Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur: no host mount; files copied into the Pod, preparation run, then the engine."""
    root = _skills(tmp_path)
    engine = _engine(tmp_path / "environment.sqlite", input_root=root, environment=AgentEnvironment(
        image=IMAGE,
        files=(EnvironmentFile(source=str(root / "skills"), destination="skills"),),
        prepare=(PrepareCommand(argv=("cp", "skills/review/SKILL.md", "prepared.txt"), timeout_s=30),),
    ))
    await engine.start()
    try:
        rid = await _run_id(engine, await engine.submit_workflow("kube-fixture", {"source": "workspace"}))
        assert await _finished(engine, rid) == "completed"
        attempt = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT id FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()["id"]
        await _no_remote_objects(attempt)
    finally:
        await engine.stop()


async def test_real_kubernetes_failed_preparation_is_a_certain_failure(tmp_path: Path) -> None:
    root = _skills(tmp_path)
    engine = _engine(tmp_path / "prepare-failed.sqlite", input_root=root, environment=AgentEnvironment(
        files=(EnvironmentFile(source=str(root / "skills"), destination="skills"),),
        prepare=(PrepareCommand(argv=("false",), timeout_s=30),),
    ))
    await engine.start()
    try:
        rid = await _run_id(engine, await engine.submit_workflow("kube-fixture", {"source": "workspace"}))
        assert await _finished(engine, rid) == "failed"
        rows = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT id,status,failure_reason FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchall()
        assert rows and all(row["status"] == "failed" for row in rows)
        assert all(row["failure_reason"] == "environment_prepare_failed" for row in rows)
        for row in rows:
            await _no_remote_objects(row["id"])
    finally:
        await engine.stop()


async def test_real_kubernetes_acp_agent_in_a_pod(tmp_path: Path) -> None:
    """Moteur ACP (Agent Client Protocol) : le worker devient client ACP: the worker speaks ACP to the agent inside the Pod; permission granted by policy."""
    from agentengine import AcpEngine, AcpEngineConfig

    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "acp.sqlite", poll_interval_s=0.05),
        KubernetesBackend(KubernetesBackendConfig(namespace=NAMESPACE, image=IMAGE, kubeconfig=BACKEND_KUBECONFIG)),
        FixtureSecrets(),
    )
    engine.register_engine(AcpEngine(AcpEngineConfig(
        id="acp", executable="acp-agent", expected_version="fixture-1.0",
    )))
    engine.register_model(ModelDefinition(id="acp-default", provider="acp", options={"model": "default"}))
    agent = AgentDefinition[Input, AcpReview](
        id="acp-reviewer", engine="acp", model="acp-default", input_model=Input, output_model=AcpReview,
        quota=AgentQuota(timeout_ms=50_000), engine_options={"permissionPolicy": "allow"},
    )
    engine.register_agent(agent)

    async def handler(ctx: WorkflowContext[Input]) -> Output:
        answer = await ctx.step.agent("review", agent, ctx.input)
        return Output(accepted=answer.approved and answer.permission == "yes")

    engine.register_workflow(WorkflowDefinition[Input, Output](
        id="kube-fixture", version="1", quota=WorkflowQuota(timeout_ms=50_000),
        input_model=Input, output_model=Output, handler=handler,
    ))
    await engine.start()
    try:
        rid = await _run_id(engine, await engine.submit_workflow("kube-fixture", {"source": "tool"}))
        assert await _finished(engine, rid) == "completed"
        attempt = cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT id FROM wf_imperative_attempts WHERE run_id=?", (rid,),
        ).fetchone()["id"]
        session = await engine.get_attempt_session(rid, attempt)
        assert session is not None
        assert [(call.tool, call.status) for call in session.observations.tool_calls] == [("execute", "succeeded")]
        await _no_remote_objects(attempt)
    finally:
        await engine.stop()
