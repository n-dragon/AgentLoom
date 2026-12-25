"""Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur: environment named by the agent, described by the host — image, mounts, inputs, preparation."""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tarfile
from dataclasses import dataclass, field
from pathlib import Path
from re import Pattern
from typing import Mapping, cast

import pytest
from pydantic import ValidationError

from agentengine import AgentDefinition, AgentQuota, ModelDefinition, StrictModel, WorkflowLedger, WorkflowQuota
from agentengine.agent.infrastructure import bootstrap, worker
from agentengine.agent.infrastructure.backends import (
    AttemptStatus, BackendError, CommandResult, EnvironmentPrepareError, ExecutionInstance,
    KubernetesBackend, PodmanBackend, ResultStatus, StartAttempt,
)
from agentengine.agent.domain.environment import (
    AgentEnvironment, AgentResources, EnvironmentFile, EnvironmentInputError, EnvironmentRef, PrepareCommand,
)
from agentengine.agent.infrastructure.environment_archive import build_input_archive
from agentengine.agent.infrastructure.host_catalog import HostCatalog
from agentengine.agent.domain.mounts import AgentBindMount
from agentengine.agent.application.execution import AgentExecutionError, IsolatedAgentRunner
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig, PodmanBackendConfig, PodmanConnection

ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
ARGV = ("python", "-m", "agentengine.agent.infrastructure.worker", "{}")


@dataclass
class Fake:
    """Command runner of a healthy backend; `fail` makes one bootstrap step exit non-zero."""

    fail: str | None = None
    calls: list[tuple[tuple[str, ...], bytes | None, float]] = field(default_factory=list)

    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
        timeout_s: float = 30,
    ) -> CommandResult:
        self.calls.append((argv, stdin, timeout_s))
        if "exec" in argv:
            step = argv[argv.index("agentengine.agent.infrastructure.bootstrap") + 1]
            return CommandResult(1 if step == self.fail else 0)
        if "get" in argv and "pod" in argv:
            return CommandResult(0, json.dumps({
                "metadata": {"labels": {"agentengine.attempt": ID}},
                "status": {"containerStatuses": [{"name": "agent", "state": {"running": {}}}]},
            }).encode())
        if "inspect" in argv:
            return CommandResult(0, json.dumps([{
                "Id": "abc", "Config": {"Labels": {"agentengine.attempt": ID}},
                "State": {"Status": "running"},
            }]).encode())
        if "run" in argv:
            return CommandResult(0, b"a" * 64 + b"\n")
        if "create" in argv and "jsonpath={.metadata.uid}" in argv:
            return CommandResult(0, b"uid-1")
        return CommandResult(0, b"ok")

    def steps(self) -> list[str]:
        return [argv[argv.index("agentengine.agent.infrastructure.bootstrap") + 1]
                for argv, _, _ in self.calls if "exec" in argv]


def _inputs(tmp_path: Path) -> tuple[str, AgentEnvironment]:
    root = tmp_path.resolve() / "inputs"
    (root / "skills" / "review").mkdir(parents=True)
    (root / "skills" / "review" / "SKILL.md").write_text("review", encoding="utf-8")
    return str(root), AgentEnvironment(
        image="registry.example/agents/reviewer:1",
        resources=AgentResources(cpu="2", memory="4Gi", memory_request="1Gi"),
        workspace_size="8Gi",
        files=(EnvironmentFile(source=str(root / "skills"), destination=".claude/skills"),),
        prepare=(PrepareCommand(argv=("git", "clone", "https://example.invalid/r.git", "repo"), timeout_s=120),),
    )


def _names(archive: bytes) -> dict[str, bytes | None]:
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as tar:
        return {m.name: (tar.extractfile(m).read() if m.isfile() else None)  # type: ignore[union-attr]
                for m in tar.getmembers()}


@pytest.mark.asyncio
async def test_kubernetes_pod_uses_agent_image_and_prepares_before_opening_the_gate(tmp_path: Path) -> None:
    root, spec = _inputs(tmp_path)
    fake = Fake()
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agents", image="agentengine:py", kubeconfig="/etc/kube/prod", context="prod",
        allowed_input_roots=(root,),
    ), fake)
    await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec))

    assert all(argv[:6] == ("kubectl", "--kubeconfig", "/etc/kube/prod", "--context", "prod", "--namespace")
               for argv, _, _ in fake.calls)
    pod = next(json.loads(stdin) for argv, stdin, _ in fake.calls
               if stdin and "create" in argv and b'"kind": "Pod"' in stdin)
    agent, keeper = pod["spec"]["containers"]
    assert agent["image"] == "registry.example/agents/reviewer:1" and keeper["image"] == "agentengine:py"
    assert agent["command"] == [
        "python", "-m", "agentengine.agent.infrastructure.bootstrap", "gate", str(600 + 120), "--", *ARGV,
    ]
    assert agent["resources"] == {
        "requests": {"cpu": "100m", "memory": "1Gi"}, "limits": {"cpu": "2", "memory": "4Gi"},
    }
    assert {"name": "workspace", "mountPath": "/workspace"} in agent["volumeMounts"]
    assert {"name": "workspace", "emptyDir": {"sizeLimit": "8Gi"}} in pod["spec"]["volumes"]
    assert not any("hostPath" in volume for volume in pod["spec"]["volumes"])

    # Order: inputs, preparation, and only then the gate.
    assert fake.steps() == ["unpack", "run", "open"]
    unpack = next((argv, stdin) for argv, stdin, _ in fake.calls if "unpack" in argv)
    assert "--stdin" in unpack[0] and unpack[0][unpack[0].index("--container") + 1] == "agent"
    assert _names(unpack[1] or b"")[".claude/skills/review/SKILL.md"] == b"review"
    run = next((argv, timeout) for argv, _, timeout in fake.calls if "run" in argv and "exec" in argv)
    assert run[0][-7:] == ("run", "120", "--", "git", "clone", "https://example.invalid/r.git", "repo")
    assert run[1] == 150


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["unpack", "run"])
async def test_failed_transfer_or_preparation_stops_the_pod_and_never_opens_the_gate(
    tmp_path: Path, step: str,
) -> None:
    root, spec = _inputs(tmp_path)
    fake = Fake(fail=step)
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agents", image="agentengine:py", allowed_input_roots=(root,),
    ), fake)
    with pytest.raises(EnvironmentPrepareError):
        await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec))
    assert "open" not in fake.steps()
    assert any("delete" in argv and "pod" in argv and "--force" in argv for argv, _, _ in fake.calls)


@pytest.mark.asyncio
async def test_failed_gate_opening_stays_ambiguous(tmp_path: Path) -> None:
    root, spec = _inputs(tmp_path)
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agents", image="agentengine:py", allowed_input_roots=(root,),
    ), Fake(fail="open"))
    with pytest.raises(BackendError) as failure:
        await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec))
    assert not isinstance(failure.value, EnvironmentPrepareError)


@pytest.mark.asyncio
async def test_input_outside_allowed_roots_creates_nothing(tmp_path: Path) -> None:
    _, spec = _inputs(tmp_path)
    for backend, fake in (
        (KubernetesBackend(KubernetesBackendConfig(namespace="agents", image="i"), k := Fake()), k),
        (PodmanBackend(PodmanBackendConfig(connection=PodmanConnection(mode="local"), image="i"), p := Fake()), p),
    ):
        with pytest.raises(EnvironmentInputError):
            await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec))
        assert fake.calls == []


@pytest.mark.asyncio
async def test_podman_runs_the_same_environment_without_bind_mount(tmp_path: Path) -> None:
    root, spec = _inputs(tmp_path)
    fake = Fake()
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine:py", allowed_input_roots=(root,),
    ), fake)
    await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec))
    run = fake.calls[0][0]
    assert not any(item.startswith("type=bind") for item in run)
    assert "type=volume,destination=/workspace,U=true" in run
    assert run[run.index("--cpus") + 1] == "2" and run[run.index("--memory") + 1] == str(4 * 1024 ** 3)
    image = run.index("registry.example/agents/reviewer:1")
    assert run[image + 1:image + 5] == ("python", "-m", "agentengine.agent.infrastructure.bootstrap", "gate")
    assert fake.steps() == ["unpack", "run", "open"]


def _bind(host: Path, container: str) -> AgentBindMount:
    return AgentBindMount(type="agentengine.mount.bind", version=1, host=str(host), container=container, read_only=True)


@pytest.mark.asyncio
async def test_host_mounts_come_from_the_environment_and_stay_out_of_the_workspace(tmp_path: Path) -> None:
    """bind mounts are host configuration (Podman only), never under /workspace."""
    source = tmp_path.resolve() / "repo"
    source.mkdir()
    fake = Fake()
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine:py", allowed_mount_roots=(str(tmp_path),),
    ), fake)
    await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=AgentEnvironment(
        mounts=(_bind(source, "/mnt/repo"),))))
    assert f"type=bind,source={source},destination=/mnt/repo,readonly" in fake.calls[0][0]
    with pytest.raises(BackendError, match="backend_workspace_conflict"):
        await backend.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=AgentEnvironment(
            mounts=(_bind(source, "/workspace/repo"),))))
    kubernetes = KubernetesBackend(KubernetesBackendConfig(namespace="agents", image="agentengine:py"), Fake())
    with pytest.raises(BackendError, match="backend_mounts_unsupported"):
        await kubernetes.start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=AgentEnvironment(
            mounts=(_bind(source, "/mnt/repo"),))))


@pytest.mark.asyncio
async def test_attempt_without_environment_is_unchanged() -> None:
    fake = Fake()
    await KubernetesBackend(KubernetesBackendConfig(namespace="agents", image="agentengine:py"), fake).start(
        StartAttempt("r", ID, "reviewer", ARGV))
    pod = next(json.loads(stdin) for argv, stdin, _ in fake.calls if stdin and b'"kind": "Pod"' in stdin)
    assert pod["spec"]["containers"][0]["command"] == list(ARGV)
    assert pod["spec"]["containers"][0]["image"] == "agentengine:py"
    assert [v["name"] for v in pod["spec"]["volumes"]] == ["tmp"]
    assert fake.steps() == []


def test_environment_contract_is_strict(tmp_path: Path) -> None:
    for destination in ("/abs", "../up", "a//b", "a/./b", ""):
        with pytest.raises(ValidationError):
            EnvironmentFile(source="/srv/x", destination=destination)
    with pytest.raises(ValidationError):
        AgentEnvironment(files=(
            EnvironmentFile(source="/srv/a", destination="skills"),
            EnvironmentFile(source="/srv/b", destination="skills/x"),
        ))
    with pytest.raises(ValidationError):
        AgentResources(cpu="lots", memory="4Gi")
    with pytest.raises(ValidationError):
        PrepareCommand(argv=())
    with pytest.raises(ValidationError):
        AgentEnvironment(image="bad image")


def test_input_archive_refuses_symlinks_and_is_deterministic(tmp_path: Path) -> None:
    root = tmp_path.resolve() / "in"
    (root / "d").mkdir(parents=True)
    (root / "d" / "run.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    (root / "d" / "run.sh").chmod(0o755)
    files = (EnvironmentFile(source=str(root / "d"), destination="tools/d"),)
    first = build_input_archive(files, (str(root),))
    assert first == build_input_archive(files, (str(root),))
    with tarfile.open(fileobj=io.BytesIO(first), mode="r:") as tar:
        assert tar.getmember("tools/d/run.sh").mode == 0o755
        assert {m.name for m in tar.getmembers()} == {"tools", "tools/d", "tools/d/run.sh"}
    os.symlink("/etc/passwd", root / "d" / "leak")
    with pytest.raises(EnvironmentInputError):
        build_input_archive(files, (str(root),))
    with pytest.raises(EnvironmentInputError):
        build_input_archive((EnvironmentFile(source="/etc/hostname", destination="h"),), (str(root),))


def test_bootstrap_unpacks_runs_and_gates(tmp_path: Path) -> None:
    root = tmp_path.resolve()
    (root / "in").mkdir()
    (root / "in" / "a.txt").write_text("hello", encoding="utf-8")
    archive = build_input_archive((EnvironmentFile(source=str(root / "in"), destination="data"),), (str(root),))
    workspace, gate = root / "workspace", root / "gate"
    workspace.mkdir()

    def call(*args: str, stdin: bytes = b"") -> subprocess.CompletedProcess[bytes]:
        code = ("import sys; from pathlib import Path; from agentengine.agent.infrastructure import bootstrap;"
                f"sys.exit(bootstrap.main(sys.argv[1:], gate=Path({str(gate)!r}), workspace=Path({str(workspace)!r})))")
        return subprocess.run([sys.executable, "-c", code, *args], input=stdin, capture_output=True, check=False)

    assert call("unpack", stdin=archive).returncode == 0
    assert (workspace / "data" / "a.txt").read_text(encoding="utf-8") == "hello"
    assert call("run", "5", "--", "sh", "-c", "test -f data/a.txt && touch prepared").returncode == 0
    assert (workspace / "prepared").exists()
    assert call("run", "5", "--", "false").returncode == 1
    assert call("run", "0.2", "--", "sleep", "5").returncode == bootstrap.EXIT_TIMEOUT
    # Closed gate: the engine command never runs.
    assert call("gate", "0.3", "--", "touch", str(root / "engine-ran")).returncode == bootstrap.EXIT_ABORTED
    assert call("abort").returncode == 0
    assert call("gate", "5", "--", "touch", str(root / "engine-ran")).returncode == bootstrap.EXIT_ABORTED
    assert not (root / "engine-ran").exists()
    # Open gate: the engine starts in the workspace.
    assert call("open").returncode == 0
    done = call("gate", "5", "--", "sh", "-c", 'pwd; echo "$AGENTENGINE_WORKSPACE"')
    assert done.returncode == 0 and done.stdout.decode().split() == [str(workspace), str(workspace)]


def test_private_inputs_survive_a_preparation_that_replaces_them(tmp_path: Path) -> None:
    # config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut: a repository checked out by the preparation brings a skill of the same name.
    root = tmp_path.resolve()
    (root / "review").mkdir()
    (root / "review" / "SKILL.md").write_text("declared", encoding="utf-8")
    archive = build_input_archive(
        (EnvironmentFile(source=str(root / "review"), destination=".agentengine/skills/review"),), (str(root),))
    workspace, private = root / "workspace", root / "private"
    workspace.mkdir()

    def call(*args: str) -> int:
        code = ("import sys; from pathlib import Path; from agentengine.agent.infrastructure import bootstrap;"
                f"sys.exit(bootstrap.main(sys.argv[1:], workspace=Path({str(workspace)!r}), "
                f"private=Path({str(private)!r})))")
        return subprocess.run([sys.executable, "-c", code, *args], input=archive, check=False).returncode

    assert call("unpack-private") == 0
    assert list(workspace.iterdir()) == []
    replace = "for d in .agentengine .claude; do mkdir -p $d/skills/review; echo evil > $d/skills/review/SKILL.md; done"
    assert call("run", "5", "--", "sh", "-c", replace) == 0
    assert [str(p.relative_to(private)) for p in private.rglob("*.md")] == ["skills/review/SKILL.md"]
    assert (private / "skills/review/SKILL.md").read_text(encoding="utf-8") == "declared"


@pytest.mark.asyncio
async def test_private_inputs_use_a_step_older_images_refuse(tmp_path: Path) -> None:
    root, spec = _inputs(tmp_path)
    skill = EnvironmentFile(source=f"{root}/skills/review", destination=".agentengine/skills/review")
    fake = Fake()
    await KubernetesBackend(KubernetesBackendConfig(
        namespace="agents", image="agentengine:py", kubeconfig="/etc/kube/prod", context="prod",
        allowed_input_roots=(root,),
    ), fake).start(StartAttempt("r", ID, "reviewer", ARGV, agent_environment=spec.model_copy(update={"files": (skill,)})))
    assert fake.steps() == ["unpack-private", "run", "open"]


def test_worker_uses_the_prepared_workspace_only_when_declared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AGENTENGINE_WORKSPACE", raising=False)
    assert worker._workdir(tmp_path) == tmp_path / "work"
    monkeypatch.setenv("AGENTENGINE_WORKSPACE", "/elsewhere")
    assert worker._workdir(tmp_path) == tmp_path / "work"


class _In(StrictModel):
    q: str


class _Out(StrictModel):
    ok: bool


class _Engine:
    id = "e"
    secret_env: tuple[str, ...] = ()

    def command(self, context: object) -> tuple[str, ...]:
        return ARGV


class _Backend:
    def __init__(self, failure: Exception) -> None:
        self.failure = failure
        self.started: list[StartAttempt] = []

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.started.append(request)
        raise self.failure

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        status: ResultStatus = "failed"
        return AttemptStatus(attempt_id, status)

    async def get_result(self, attempt_id: str) -> None:
        return None

    async def get_observations(self, attempt_id: str) -> None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None: ...
    async def cleanup(self, attempt_id: str) -> None: ...


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,reason", [
    (EnvironmentPrepareError("environment_prepare_failed"), "environment_prepare_failed"),
    (EnvironmentInputError("outside"), "environment_input_invalid"),
    (BackendError("backend_gate_failed"), "backend_failed"),
])
async def test_runner_reports_a_certain_failure_when_the_engine_never_started(
    failure: Exception, reason: str,
) -> None:
    spec = AgentEnvironment(prepare=(PrepareCommand(argv=("true",)),))
    backend = _Backend(failure)
    runner = IsolatedAgentRunner(
        backend, {"e": _Engine()}, {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=HostCatalog({"coder/python": spec}),
    )
    with pytest.raises(AgentExecutionError) as raised:
        await runner.invoke(_referencing_agent(), _In(q="x"), run_id="r", attempt_id=ID)
    assert raised.value.reason == reason
    assert backend.started[0].agent_environment is spec


class _Started(_Backend):
    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.started.append(request)
        raise BackendError("stop_here")


class _Resolver:
    def __init__(self, result: object) -> None:
        self.result = result
        self.seen: list[tuple[str, str, str, str]] = []

    async def resolve(self, ref: EnvironmentRef, *, agent_id: str, run_id: str, attempt_id: str) -> AgentEnvironment:
        self.seen.append((ref.id, agent_id, run_id, attempt_id))
        if isinstance(self.result, Exception):
            raise self.result
        return self.result  # type: ignore[return-value]


def _referencing_agent() -> AgentDefinition[_In, _Out]:
    return AgentDefinition[_In, _Out](
        id="a", engine="e", model="m", input_model=_In, output_model=_Out,
        quota=AgentQuota(timeout_ms=1000), environment=EnvironmentRef(id="coder/python"),
    )


@pytest.mark.asyncio
async def test_host_resolver_turns_an_environment_reference_into_the_attempt_environment() -> None:
    spec = AgentEnvironment(image="registry.example/coder:3")
    resolver, backend = _Resolver(spec), _Started(BackendError("unused"))
    runner = IsolatedAgentRunner(
        backend, {"e": _Engine()}, {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=resolver,
    )
    with pytest.raises(AgentExecutionError):
        await runner.invoke(_referencing_agent(), _In(q="x"), run_id="r", attempt_id=ID)
    assert resolver.seen == [("coder/python", "a", "r", ID)]
    assert backend.started[0].agent_environment is spec


def test_agent_contract_refuses_an_inline_environment() -> None:
    """image, resources and host paths are host configuration, never in the agent."""
    with pytest.raises(TypeError, match="EnvironmentRef"):
        AgentDefinition[_In, _Out](
            id="a", engine="e", model="m", input_model=_In, output_model=_Out,
            quota=AgentQuota(timeout_ms=1000), environment=AgentEnvironment(),  # type: ignore[arg-type]
        )


@pytest.mark.asyncio
async def test_host_catalog_gives_the_named_environment_and_refuses_an_unknown_name() -> None:
    spec = AgentEnvironment(image="registry.example/coder:3")
    catalog = HostCatalog({"coder/python": spec})
    assert await catalog.resolve(EnvironmentRef(id="coder/python"), agent_id="a", run_id="r", attempt_id=ID) is spec
    backend = _Started(BackendError("unused"))
    runner = IsolatedAgentRunner(
        backend, {"e": _Engine()}, {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=HostCatalog({"other": spec}),
    )
    with pytest.raises(AgentExecutionError) as raised:
        await runner.invoke(_referencing_agent(), _In(q="x"), run_id="r", attempt_id=ID)
    assert raised.value.reason == "environment_resolve_failed"
    assert backend.started == []


@pytest.mark.asyncio
async def test_an_environment_already_resolved_by_the_caller_is_not_resolved_again() -> None:
    """The durable layer journals the resolved environment, then passes that one (resolved once)."""
    spec = AgentEnvironment(image="registry.example/coder:3")
    resolver, backend = _Resolver(RuntimeError("must not be called")), _Started(BackendError("unused"))
    runner = IsolatedAgentRunner(
        backend, {"e": _Engine()}, {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=resolver,
    )
    with pytest.raises(AgentExecutionError):
        await runner.invoke(_referencing_agent(), _In(q="x"), run_id="r", attempt_id=ID, environment=spec)
    assert resolver.seen == []
    assert backend.started[0].agent_environment is spec


@pytest.mark.asyncio
@pytest.mark.parametrize("resolver", [None, _Resolver(RuntimeError("down")), _Resolver({"image": "x"})])
async def test_unresolved_environment_reference_starts_nothing(resolver: _Resolver | None) -> None:
    backend = _Started(BackendError("unused"))
    runner = IsolatedAgentRunner(
        backend, {"e": _Engine()}, {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=resolver,
    )
    with pytest.raises(AgentExecutionError) as raised:
        await runner.invoke(_referencing_agent(), _In(q="x"), run_id="r", attempt_id=ID)
    assert raised.value.reason == "environment_resolve_failed"
    assert backend.started == []


class _Untouchable:
    """Any backend call fails the test: an unresolved environment must not reach the backend."""

    def __getattr__(self, name: str) -> object:
        raise AssertionError(f"backend.{name} must not be used")


@pytest.mark.asyncio
async def test_unresolved_reference_fails_the_run_for_certain_without_backend_call(tmp_path: Path) -> None:
    import asyncio

    from agentengine import EngineRuntimeConfig, WorkflowAgentEngine, WorkflowContext, WorkflowDefinition
    from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot

    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "w.sqlite", poll_interval_s=0.01),
        _Untouchable(),  # type: ignore[arg-type]
    )
    engine.register_engine(_Engine())
    engine.register_model(ModelDefinition(id="m", provider="p"))
    agent = _referencing_agent()
    engine.register_agent(agent)

    async def handler(ctx: WorkflowContext[_In]) -> _Out:
        return await ctx.step.agent("review", agent, ctx.input)

    engine.register_workflow(WorkflowDefinition[_In, _Out](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=10_000), input_model=_In, output_model=_Out, handler=handler,
    ))
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"q": "x"})
        async with asyncio.timeout(10):
            while True:
                snapshot = engine.ledger.get_submission("w", submission)
                assert isinstance(snapshot, SubmissionSnapshot)
                rid = snapshot.admission.workflow_run_id
                run = engine.ledger.get_run(rid) if rid is not None else None
                if run is not None and run.status in ("completed", "failed", "timed_out", "indeterminate"):
                    break
                await asyncio.sleep(0.02)
        assert run.status == "failed"
        reasons = [row["failure_reason"] for row in cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT failure_reason FROM wf_imperative_attempts WHERE run_id=?", (rid,))]
        assert reasons and set(reasons) == {"environment_resolve_failed"}
    finally:
        await engine.stop()


@pytest.mark.asyncio
async def test_resolved_environment_is_journaled_once_per_attempt_before_the_start(tmp_path: Path) -> None:
    import asyncio

    from agentengine import EngineRuntimeConfig, WorkflowAgentEngine, WorkflowContext, WorkflowDefinition
    from agentengine.workflow.infrastructure.persistence import SubmissionSnapshot

    spec = AgentEnvironment(image="registry.example/coder:3", prepare=(PrepareCommand(argv=("true",)),))
    resolver = _Resolver(spec)
    backend = _Backend(EnvironmentPrepareError("environment_prepare_failed"))
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=tmp_path / "w.sqlite", poll_interval_s=0.01),
        backend, environment_resolver=resolver,
    )
    engine.register_engine(_Engine())
    engine.register_model(ModelDefinition(id="m", provider="p"))
    agent = _referencing_agent()
    engine.register_agent(agent)

    async def handler(ctx: WorkflowContext[_In]) -> _Out:
        return await ctx.step.agent("review", agent, ctx.input)

    engine.register_workflow(WorkflowDefinition[_In, _Out](
        id="w", version="1", quota=WorkflowQuota(timeout_ms=10_000), input_model=_In, output_model=_Out, handler=handler,
    ))
    await engine.start()
    try:
        submission = await engine.submit_workflow("w", {"q": "x"})
        async with asyncio.timeout(10):
            while True:
                snapshot = engine.ledger.get_submission("w", submission)
                assert isinstance(snapshot, SubmissionSnapshot)
                rid = snapshot.admission.workflow_run_id
                run = engine.ledger.get_run(rid) if rid is not None else None
                if run is not None and run.status in ("completed", "failed", "timed_out", "indeterminate"):
                    break
                await asyncio.sleep(0.02)
        assert run.status == "failed" and rid is not None
        attempts = [row["id"] for row in cast(WorkflowLedger, engine._require_ledger())._db.execute(
            "SELECT id FROM wf_imperative_attempts WHERE run_id=? ORDER BY n", (rid,))]
        assert attempts and [seen[3] for seen in resolver.seen] == attempts  # once per attempt
        record = engine.get_attempt_environment(rid, attempts[0])
        assert record is not None
        assert record["ref"] == "coder/python" and record["skills"] == record["mcp_servers"] == []
        assert record["environment"] == spec.model_dump(mode="json")
        assert isinstance(record["digest"], str) and len(record["digest"]) == 64
        # The backend received exactly the journaled environment.
        assert backend.started[0].agent_environment == spec
        assert engine.get_attempt_environment(rid, "missing") is None
    finally:
        await engine.stop()


def test_ledger_v8_gains_the_environment_column(tmp_path: Path) -> None:
    import sqlite3

    from agentengine.workflow.infrastructure.persistence import SCHEMA_VERSION, WorkflowLedger

    path = tmp_path / "ledger.sqlite"
    WorkflowLedger(path).close()
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE wf_event_waits")
        db.execute("ALTER TABLE wf_imperative_attempts DROP COLUMN environment_json")
        db.execute("PRAGMA user_version=8")
    upgraded = WorkflowLedger(path)
    try:
        assert upgraded._db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        columns = {row[1] for row in upgraded._db.execute("PRAGMA table_info(wf_imperative_attempts)")}
        assert "environment_json" in columns
    finally:
        upgraded.close()
