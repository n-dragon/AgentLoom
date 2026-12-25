"""skills named by the agent, folders given by the host, placed where the engine loads them."""
from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from agentengine import (
    AgentQuota,
    AcpEngineConfig, AgentDefinition, CLIEngine, EngineConfig, EngineRuntimeConfig, HostCatalog,
    ModelDefinition, StrictModel, WorkflowAgentEngine,
)
from agentengine.agent.application.execution import AgentExecutionError, IsolatedAgentRunner
from agentengine.agent.application.ports import (
    BackendError, EngineError, EnvironmentResolver, ExecutionInstance, SkillResolver, StartAttempt,
)
from agentengine.agent.domain.environment import AgentEnvironment, EnvironmentFile, EnvironmentRef
from agentengine.agent.domain.skills import SkillRef

ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"


class _In(StrictModel):
    q: str


class _Out(StrictModel):
    ok: bool


class _Engine:
    """A fake engine; `skills_dir` None means it cannot load skills."""

    secret_env: tuple[str, ...] = ()

    def __init__(self, skills_dir: str | None = ".claude/skills") -> None:
        self.id = "e"
        self._skills_dir = skills_dir

    @property
    def skills_dir(self) -> str | None:
        return self._skills_dir

    def command(self, context: object) -> tuple[str, ...]:
        return ("worker",)


class _Backend:
    """Records the start, then refuses it: enough to see what would run."""

    def __init__(self) -> None:
        self.started: list[StartAttempt] = []

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.started.append(request)
        raise BackendError("stop_here")

    async def stop(self, attempt_id: str, mode: str) -> None: ...
    async def cleanup(self, attempt_id: str) -> None: ...


def _agent(*skills: str, environment: str | None = None) -> AgentDefinition[_In, _Out]:
    return AgentDefinition[_In, _Out](
        id="a", engine="e", model="m", input_model=_In, output_model=_Out, quota=AgentQuota(timeout_ms=1000),
        environment=EnvironmentRef(id=environment) if environment else None,
        skills=tuple(SkillRef(id=name) for name in skills),
    )


def _runner(backend: _Backend, catalog: HostCatalog, engine: _Engine | None = None) -> IsolatedAgentRunner:
    return IsolatedAgentRunner(
        backend, {"e": engine or _Engine()},  # type: ignore[arg-type]
        {"m": ModelDefinition(id="m", provider="p")},
        environment_resolver=catalog, skill_resolver=catalog,
    )


async def _run(runner: IsolatedAgentRunner, agent: AgentDefinition[_In, _Out]) -> AgentExecutionError:
    with pytest.raises(AgentExecutionError) as raised:
        await runner.invoke(agent, _In(q="x"), run_id="r", attempt_id=ID)
    return raised.value


def test_skill_names_follow_agent_skills_and_are_unique() -> None:
    for name in ("Review", "-x", "a/b", "a" * 65, ""):
        with pytest.raises(ValidationError):
            SkillRef(id=name)
    with pytest.raises(ValueError, match="unique"):
        _agent("review", "review")
    with pytest.raises(TypeError):
        AgentDefinition[_In, _Out](
            id="a", engine="e", input_model=_In, output_model=_Out, quota=AgentQuota(timeout_ms=1),
            skills=("review",),  # type: ignore[arg-type]
        )


def test_host_catalog_implements_both_host_ports() -> None:
    catalog = HostCatalog()
    environments: EnvironmentResolver = catalog
    skills: SkillResolver = catalog
    assert environments is catalog and skills is catalog


@pytest.mark.asyncio
async def test_skill_folders_join_the_named_environment_under_the_engine_skills_dir() -> None:
    backend = _Backend()
    base = EnvironmentFile(source="/srv/repo", destination="repo")
    catalog = HostCatalog(
        environments={"coder": AgentEnvironment(image="registry.example/coder:3", files=(base,))},
        skills={"review": "/srv/skills/review", "pr-body": "/srv/skills/pr-body"},
    )
    await _run(_runner(backend, catalog), _agent("review", "pr-body", environment="coder"))
    spec = backend.started[0].agent_environment
    assert spec is not None and spec.image == "registry.example/coder:3"
    assert spec.files == (
        base,
        EnvironmentFile(source="/srv/skills/review", destination=".claude/skills/review"),
        EnvironmentFile(source="/srv/skills/pr-body", destination=".claude/skills/pr-body"),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("skills", ((), ("review",)))
async def test_an_environment_cannot_add_an_undeclared_skill(skills: tuple[str, ...]) -> None:
    # config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut: the folder the engine loads skills from holds only what a SkillRef names.
    smuggled = AgentEnvironment(files=(EnvironmentFile(source="/srv/x", destination=".agentengine/skills/x"),))
    backend = _Backend()
    catalog = HostCatalog(environments={"env": smuggled}, skills={"review": "/srv/skills/review"})
    refused = await _run(_runner(backend, catalog), _agent(*skills, environment="env"))
    assert (refused.reason, refused.detail) == ("environment_resolve_failed", "reserved_destination")
    assert backend.started == []


@pytest.mark.asyncio
async def test_skills_without_named_environment_get_a_default_one() -> None:
    backend = _Backend()
    await _run(_runner(backend, HostCatalog(skills={"review": "/srv/skills/review"})), _agent("review"))
    spec = backend.started[0].agent_environment
    assert spec is not None and spec.image is None
    assert [f.destination for f in spec.files] == [".claude/skills/review"]


@pytest.mark.asyncio
async def test_skills_fail_for_certain_before_any_start() -> None:
    unsupported, unknown, conflict = _Backend(), _Backend(), _Backend()
    catalog = HostCatalog(
        environments={"coder": AgentEnvironment(files=(EnvironmentFile(source="/s", destination=".claude"),))},
        skills={"review": "/srv/skills/review"},
    )
    error = await _run(_runner(unsupported, catalog, _Engine(None)), _agent("review"))
    assert (error.reason, error.detail) == ("definition_unavailable", "skills_unsupported")
    error = await _run(_runner(unknown, catalog), _agent("missing"))
    assert (error.reason, error.detail) == ("environment_resolve_failed", "skill_resolve_failed")
    error = await _run(_runner(conflict, catalog), _agent("review", environment="coder"))
    assert (error.reason, error.detail) == ("environment_resolve_failed", "skill_destination_conflict")
    assert unsupported.started == unknown.started == conflict.started == []


@pytest.mark.asyncio
async def test_engine_start_refuses_skills_on_an_engine_that_cannot_load_them(tmp_path: Path) -> None:
    engine = WorkflowAgentEngine(EngineRuntimeConfig(storage_path=tmp_path / "w.sqlite"), _Backend())  # type: ignore[arg-type]
    engine.register_model(ModelDefinition(id="m", provider="codex"))
    engine.register_engine(_Engine(None))
    engine.register_agent(_agent("review"))
    with pytest.raises(ValueError, match="workflow_definition_unavailable"):
        await engine.start()


def test_engines_declare_where_they_load_skills() -> None:
    def cli(provider: str) -> CLIEngine:
        return CLIEngine(EngineConfig(id=provider, provider=provider, expected_version="1",  # type: ignore[arg-type]
                                      secret_env=("CODEX_API_KEY",)))

    assert cli("claude-code").skills_dir == ".agentengine/skills"  # outside the workspace (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut)
    assert cli("codex").skills_dir is None and cli("opencode").skills_dir is None
    assert AcpEngineConfig(id="x", executable="agent", expected_version="1").skills_dir is None
    assert AcpEngineConfig(id="x", executable="agent", expected_version="1", skills_dir=".agents/skills").skills_dir
    for bad in ("/abs", "../up", ""):
        with pytest.raises(EngineError):
            AcpEngineConfig(id="x", executable="agent", expected_version="1", skills_dir=bad)
