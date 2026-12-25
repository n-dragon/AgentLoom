"""Agent attempts executing only through an isolated backend.

The caller (durable journal) owns attempt identity, retries, commit and cleanup.
Recovering a remote attempt NEVER issues a second backend.start().
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, replace
from typing import Mapping, Protocol, TypeVar, Generic
from pydantic import BaseModel

from ..domain.contracts import (
    AgentDefinition, AgentRequest, AgentTransport, ModelDefinition, SecretRef,
)
from ..domain.environment import PRIVATE_PREFIX, AgentEnvironment, EnvironmentFile, EnvironmentInputError
from ..domain.mcp import ResolvedMcpServer
from ..domain.skills import ResolvedSkill
from ..domain.observations import (
    DEFAULT_PRIOR_TOOL_CALLS, MAX_PRIOR_TOOL_CALLS, AttemptObservations, PriorAttemptOutcomes, parse_observations,
)
from .boundary import ContractViolation, invoke_agent
from .ports import (
    AttemptNotStartedError, BackendError, EngineContext, EngineError, EnvironmentPrepareError,
    ExecutionBackend, ExecutionEngine, ExecutionInstance, McpCapable, McpResolver, SkillCapable, SkillResolver, UsageCapable,
    StartAttempt, SteerableBackend, SteerRefused,
)
# Re-exported as before the move (old path `agent.execution`, ARCHITECTURE rule 7).
from .ports import EnvironmentResolver as EnvironmentResolver
from .ports import SecretResolver as SecretResolver

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)


# Failures raised before any instance exists: nothing to stop or clean up.
NOT_STARTED_REASONS = frozenset((
    "secret_resolve_failed", "definition_unavailable",
    "environment_resolve_failed", "environment_input_invalid", "backend_start_refused",
))


# Precise causes of `definition_unavailable` journaled on the attempt (definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…)).
ENGINE_DEFINITION_REASONS = frozenset((
    "engine_command_invalid", "engine_config_invalid", "engine_input_oversized",
    "engine_model_invalid", "engine_model_provider_invalid", "engine_options_invalid",
    "engine_secret_names_invalid", "engine_request_invalid",
))


def _engine_code(error: EngineError) -> str:
    code = str(error)
    return code if code in ENGINE_DEFINITION_REASONS else "engine_config_invalid"


class AgentExecutionError(RuntimeError):
    """``reason`` is the step contract; ``detail`` is the precise cause, journaled
    on the attempt only (definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…)), such as the code of an ``EngineError``."""

    def __init__(self, reason: str, *, technical_exit_code: int | None = None,
                 detail: str | None = None):
        self.reason = reason
        self.technical_exit_code = technical_exit_code
        self.detail = detail
        super().__init__(reason)


class BackendTransport(Generic[InputT, OutputT]):
    """Transport receives *validated* AgentRequest, returns *untrusted* result."""

    def __init__(
        self, runner: IsolatedAgentRunner, definition: AgentDefinition[InputT, OutputT],
        *, recover: bool, environment: AgentEnvironment | None = None,
        prior_attempt_outcomes: PriorAttemptOutcomes | None = None,
    ):
        self.runner = runner
        self.definition = definition
        self.recover = recover
        self.environment = environment
        self.prior_attempt_outcomes = prior_attempt_outcomes

    async def execute(self, request: AgentRequest) -> object:
        if not self.recover:
            await self.runner._start(self.definition, request, self.environment, self.prior_attempt_outcomes)
        payload = await self.runner._wait(request, self.definition.quota.timeout_ms)
        # The backend already decoded the worker's JSON envelope. Preserve JSON
        # validation semantics (e.g. ISO dates) instead of treating it as native input.
        try:
            return json.dumps(payload, allow_nan=False, separators=(",", ":"))
        except (ValueError, TypeError):
            raise ContractViolation() from None


class IsolatedAgentRunner:
    def __init__(
        self, backend: ExecutionBackend,
        engines: Mapping[str, ExecutionEngine],
        models: Mapping[str, ModelDefinition],
        secret_resolver: SecretResolver | None = None,
        *,
        poll_interval_s: float = 0.2, result_recovery_s: float = 30,
        environment_resolver: EnvironmentResolver | None = None,
        skill_resolver: SkillResolver | None = None,
        mcp_resolver: McpResolver | None = None,
        max_prior_tool_calls: int = DEFAULT_PRIOR_TOOL_CALLS,
    ):
        if not 0.01 <= poll_interval_s <= 60 or not 0.01 <= result_recovery_s <= 3600:
            raise ValueError("agent_poll_config_invalid")
        if type(max_prior_tool_calls) is not int or not 0 <= max_prior_tool_calls <= MAX_PRIOR_TOOL_CALLS:
            raise ValueError("agent_prior_tool_calls_invalid")
        # Cap on the tool calls a new attempt inherits from the previous one (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise).
        self.max_prior_tool_calls = max_prior_tool_calls
        self.backend = backend
        self.engines = engines
        self.models = models
        self.secret_resolver = secret_resolver
        self.environment_resolver = environment_resolver
        self.skill_resolver = skill_resolver
        self.mcp_resolver = mcp_resolver
        self.poll_interval_s = poll_interval_s
        self.result_recovery_s = result_recovery_s
        self._starting: dict[str, asyncio.Task[ExecutionInstance]] = {}
        # Secret values injected in each live attempt, to redact what is read of its journal
        # (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise). In memory only, never re-resolved: an attempt absent from it (recovered
        # after a host restart) keeps no result excerpt, its values may have rotated.
        self._secret_values: dict[str, tuple[str, ...]] = {}

    async def resolve_environment(
        self, definition: AgentDefinition[InputT, OutputT], *, run_id: str, attempt_id: str,
    ) -> AgentEnvironment | None:
        """Concrete environment of one attempt, resolved by the host: the named
        environment, plus the files of each named skill under the engine's `skills_dir`.

        The durable layer calls it before the start to journal the result, then
        passes it to `invoke(environment=...)`, so it is resolved once.
        """
        if definition.environment is None and not definition.skills:
            return None
        environment = AgentEnvironment()
        try:
            if definition.environment is not None:
                if self.environment_resolver is None:
                    raise ValueError()
                environment = await self.environment_resolver.resolve(
                    definition.environment, agent_id=definition.id, run_id=run_id, attempt_id=attempt_id,
                )
                if not isinstance(environment, AgentEnvironment):
                    raise ValueError()
        except Exception:
            raise AgentExecutionError("environment_resolve_failed") from None
        # Reserved for what the runtime places itself, such as the agent's skills (config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut).
        if any(item.destination.split("/")[0] == PRIVATE_PREFIX for item in environment.files):
            raise AgentExecutionError("environment_resolve_failed", detail="reserved_destination")
        if not definition.skills:
            return environment
        skills_dir = self.skills_dir(definition.engine)
        if skills_dir is None:
            raise AgentExecutionError("definition_unavailable", detail="skills_unsupported")
        files: list[EnvironmentFile] = []
        for ref in definition.skills:
            try:
                if self.skill_resolver is None:
                    raise ValueError()
                skill = await self.skill_resolver.resolve(
                    ref, agent_id=definition.id, run_id=run_id, attempt_id=attempt_id,
                )
                if not isinstance(skill, ResolvedSkill) or skill.id != ref.id:
                    raise ValueError()
            except Exception:
                raise AgentExecutionError("environment_resolve_failed", detail="skill_resolve_failed") from None
            files.append(EnvironmentFile(source=skill.source, destination=f"{skills_dir}/{skill.id}"))
        try:
            return AgentEnvironment.model_validate(
                {**environment.model_dump(), "files": (*environment.files, *files)},
            )
        except ValueError:  # a skill folder overlaps a file of the environment
            raise AgentExecutionError("environment_resolve_failed", detail="skill_destination_conflict") from None

    def accepts_mcp_servers(self, engine_id: str) -> bool:
        """Whether the engine starts `stdio` MCP servers."""
        engine = self.engines.get(engine_id)
        transports = engine.mcp_transports if isinstance(engine, McpCapable) else frozenset[str]()
        return "stdio" in transports

    async def _resolve_mcp_servers(
        self, definition: AgentDefinition[InputT, OutputT], request: AgentRequest,
    ) -> dict[str, ResolvedMcpServer]:
        if not definition.mcp_servers:
            return {}
        if not self.accepts_mcp_servers(definition.engine):
            raise AgentExecutionError("definition_unavailable", detail="mcp_unsupported")
        servers: dict[str, ResolvedMcpServer] = {}
        for ref in definition.mcp_servers:
            try:
                if self.mcp_resolver is None:
                    raise ValueError()
                server = await self.mcp_resolver.resolve(
                    ref, agent_id=definition.id, run_id=request.run_id, attempt_id=request.attempt_id,
                )
                if not isinstance(server, ResolvedMcpServer):
                    raise ValueError()
            except Exception:
                raise AgentExecutionError("environment_resolve_failed", detail="mcp_resolve_failed") from None
            servers[ref.id] = server
        return servers

    def usage_measures(self, engine_id: str) -> frozenset[str]:
        """What the engine's attempts report of their consumption."""
        engine = self.engines.get(engine_id)
        return engine.usage_measures if isinstance(engine, UsageCapable) else frozenset()

    def skills_dir(self, engine_id: str) -> str | None:
        """Where the engine loads skills, or None when it cannot."""
        engine = self.engines.get(engine_id)
        return engine.skills_dir if isinstance(engine, SkillCapable) else None

    def accepts_steer(self, engine_id: str) -> bool:
        """Whether attempts of this engine can be steered while running (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn))."""
        engine = self.engines.get(engine_id)
        # `SteerCapable`, read by attribute: an engine written before Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn) has none.
        return getattr(engine, "supports_steer", False) is True and isinstance(self.backend, SteerableBackend)

    async def steer(self, attempt_id: str, message: str) -> None:
        """Hand a steering message to the running session of `attempt_id` (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn))."""
        if not isinstance(self.backend, SteerableBackend):
            raise SteerRefused("unsupported")
        await self.await_start_settled(attempt_id)
        await self.backend.steer(attempt_id, message)

    async def await_start_settled(self, attempt_id: str) -> None:
        """Do not stop/cleanup an attempt before its remote start RPC settles."""
        pending = self._starting.get(attempt_id)
        if pending is not None:
            try:
                await asyncio.shield(pending)
            except Exception:
                # Start may have been acknowledged remotely despite a transport
                # error. The caller must still attempt remote stop/cleanup.
                pass

    async def _start(
        self, definition: AgentDefinition[InputT, OutputT], request: AgentRequest,
        resolved: AgentEnvironment | None,
        prior_attempt_outcomes: PriorAttemptOutcomes | None = None,
    ) -> None:
        engine = self.engines.get(definition.engine)
        model = self.models.get(definition.model or "")
        if engine is None or model is None:
            raise AgentExecutionError("definition_unavailable")
        mcp_servers = await self._resolve_mcp_servers(definition, request)
        agent_secrets = {ref.id: ref for ref in definition.allowed_secrets}
        # A stdio server runs in the agent's instance: its secrets are the agent's too.
        mcp_secrets = tuple(dict.fromkeys(name for server in mcp_servers.values() for name in server.secrets))
        # The engine's `secret_env` is a pool (Inject worker secrets from agent allowed_secrets (engine secret_env as pool)): only what the agent allows is injected.
        # A secret the agent allows must be in the pool or needed by one of its MCP servers.
        pool = set(engine.secret_env) | set(mcp_secrets)
        if set(mcp_secrets) - set(agent_secrets) or set(agent_secrets) - pool:
            raise AgentExecutionError("secret_resolve_failed")
        engine_secrets = tuple(name for name in engine.secret_env if name in agent_secrets)
        secret_names = tuple(dict.fromkeys((*engine_secrets, *mcp_secrets)))
        secret_values: dict[str, str] = {}
        for name in secret_names:
            ref = agent_secrets[name]
            if self.secret_resolver is None:
                raise AgentExecutionError("secret_resolve_failed")
            try:
                value = await self.secret_resolver.resolve(
                    ref, agent_id=definition.id,
                    run_id=request.run_id, attempt_id=request.attempt_id,
                )
                if not isinstance(value, str) or not value.strip():
                    raise ValueError()
                secret_values[name] = value
            except Exception:
                raise AgentExecutionError("secret_resolve_failed") from None
        try:
            argv = engine.command(EngineContext(
                run_id=request.run_id,
                attempt_id=request.attempt_id,
                input_payload=request.input_payload,
                output_json_schema=request.output_json_schema,
                model=model,
                options=definition.engine_options or {},
                agent_prompt=definition.prompt,
                validation_errors=request.validation_errors,
                mcp_servers=mcp_servers,
                secret_env=engine_secrets,
                prior_attempt_outcomes=prior_attempt_outcomes,
            ))
        except EngineError as error:
            # Nothing was started: an invalid engine configuration is a
            # definition error, never an ambiguous backend failure. Keep the
            # stable engine code (never a value) for the attempt journal (definition_unavailable masque la raison précise de l'EngineError (engine_input_oversized…)).
            raise AgentExecutionError("definition_unavailable", detail=_engine_code(error)) from None
        except ValueError:  # invalid WorkerRequest
            raise AgentExecutionError("definition_unavailable", detail="engine_request_invalid") from None
        environment = resolved if resolved is not None else await self.resolve_environment(
            definition, run_id=request.run_id, attempt_id=request.attempt_id,
        )
        self._secret_values[request.attempt_id] = tuple(secret_values.values())
        try:
            started = asyncio.create_task(self.backend.start(StartAttempt(
                run_id=request.run_id, attempt_id=request.attempt_id,
                agent_id=definition.id, argv=argv, environment=secret_values,
                agent_environment=environment,
            )))
            self._starting[request.attempt_id] = started
            try:
                try:
                    await asyncio.shield(started)
                except asyncio.CancelledError:
                    # Cancellation must not abandon an in-progress remote
                    # creation. The cancelling orchestration task awaits its
                    # settlement, then the owner can perform stop/cleanup.
                    try:
                        await asyncio.shield(started)
                    except Exception:
                        pass
                    raise
            finally:
                self._starting.pop(request.attempt_id, None)
        except AgentExecutionError:
            raise
        except EnvironmentInputError:
            self.forget(request.attempt_id)
            # A declared input is unreadable or refused: nothing was created.
            raise AgentExecutionError("environment_input_invalid") from None
        except AttemptNotStartedError:
            self.forget(request.attempt_id)
            # The backend refused the instance and confirmed its absence (quota,
            # admission): nothing ran, a certain and retryable failure (Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain).
            raise AgentExecutionError("backend_start_refused") from None
        except EnvironmentPrepareError:
            # Inputs or preparation failed and the instance is confirmed stopped
            # before the engine could start: a certain failure, never ambiguous.
            raise AgentExecutionError("environment_prepare_failed") from None
        except Exception:
            # Backend may have started a remote container before connection loss.
            # The durable layer MUST treat an unknown start as indeterminate.
            raise AgentExecutionError("backend_failed") from None

    async def _wait(self, request: AgentRequest, timeout_ms: int) -> object:
        """Wait for a terminal attempt, bounded by the agent's run timeout.

        Two distinct clocks. ``timeout_ms`` bounds a *running* attempt: once
        exceeded the instance is force-stopped (confirmed) and the attempt fails
        with ``agent_timeout``. ``result_recovery_s`` only bounds the window in
        which the backend can be read: after the attempt terminated without a
        readable result, or while status reads keep failing. Exceeding it is
        ambiguous (``result_unavailable``): effects may have been applied.
        """
        loop = asyncio.get_running_loop()
        run_deadline = loop.time() + timeout_ms / 1000
        unreadable_since: float | None = None
        while True:
            readable = False
            try:
                status = await self.backend.get_status(request.attempt_id)
                readable = True
                if status.status in ("completed", "failed"):
                    readable = False  # Terminal: only a result read clears the window.
                    result = await self.backend.get_result(request.attempt_id)
                    if result is not None:
                        if result.attempt_id != request.attempt_id or result.run_id != request.run_id:
                            raise AgentExecutionError("backend_result_invalid")
                        if result.technical_exit_code != 0:
                            raise AgentExecutionError(
                                "engine_failed", technical_exit_code=result.technical_exit_code,
                            )
                        if result.output_format_error is not None:
                            # Schema-derived hint for the next attempt, as for any rejected output (Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement).
                            raise ContractViolation(("/: invalid_json",))
                        return result.payload
            except (AgentExecutionError, ContractViolation):
                raise
            except Exception:
                # A transient backend status/read failure may recover; never
                # assume an attempt is safe to restart because poll failed.
                pass
            now = loop.time()
            if readable:
                unreadable_since = None
                if now >= run_deadline:
                    try:
                        await self.backend.stop(request.attempt_id, "force")
                    except Exception:
                        # Unconfirmed stop: the instance may still apply effects.
                        raise AgentExecutionError("result_unavailable") from None
                    raise AgentExecutionError("agent_timeout")
            else:
                if unreadable_since is None:
                    unreadable_since = now
                if now - unreadable_since >= self.result_recovery_s:
                    raise AgentExecutionError("result_unavailable")
            await asyncio.sleep(self.poll_interval_s)

    async def invoke(
        self, definition: AgentDefinition[InputT, OutputT], payload: object,
        *, run_id: str, attempt_id: str, recover: bool = False,
        validation_errors: tuple[str, ...] = (), environment: AgentEnvironment | None = None,
        prior_attempt_outcomes: PriorAttemptOutcomes | None = None,
    ) -> OutputT:
        """Run one attempt. `environment` is the one already resolved (and journaled)
        by the caller; without it, the runner resolves `definition.environment` itself.
        `prior_attempt_outcomes` (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise) reaches the worker of a new attempt."""
        return await invoke_agent(
            definition, BackendTransport(
                self, definition, recover=recover, environment=environment,
                prior_attempt_outcomes=prior_attempt_outcomes,
            ),
            payload, run_id=run_id, attempt_id=attempt_id,
            validation_errors=validation_errors,
        )

    async def observations(self, attempt_id: str) -> AttemptObservations:
        try:
            return parse_observations(
                await self.backend.get_observations(attempt_id), self._secret_values.get(attempt_id),
            )
        except Exception:
            return AttemptObservations(status="unavailable")

    async def cleanup(self, attempt_id: str) -> None:
        await self.backend.cleanup(attempt_id)
        self.forget(attempt_id)

    def forget(self, attempt_id: str) -> None:
        """Drop the secret values kept for an attempt whose instance is gone."""
        self._secret_values.pop(attempt_id, None)

    async def stop(self, attempt_id: str) -> None:
        await self.backend.stop(attempt_id, "force")
