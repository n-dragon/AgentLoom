"""`python -m ui.assistant`: see ui/README.md for the ASSISTANT_* variables."""
from __future__ import annotations

import asyncio
import os
import signal
import threading
from collections.abc import Mapping
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Literal, cast, get_args

from agentengine import (
    CLIEngine, EngineConfig, EngineRuntimeConfig, KubernetesBackend, ModelDefinition, PodmanBackend, SecretRef,
    WorkflowAgentEngine,
)
from agentengine.agent.application.ports import ExecutionBackend
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig, PodmanBackendConfig, PodmanConnection

from ui.server.instances import Instances, parse_instances

from .app import AssistantApp, make_handler
from .observe import Observer
from .workflow import ENGINE_ID, MODEL_ID, assistant_workflow

CliProvider = Literal["claude-code", "codex", "cursor", "opencode"]  # ACP needs its own configuration


class HostSecrets:
    """A file of `ASSISTANT_SECRETS_DIR`, read again for each attempt, else the environment."""

    def __init__(self, env: Mapping[str, str]):
        self._env = env

    async def resolve(self, ref: SecretRef, *, agent_id: str, run_id: str, attempt_id: str) -> str:
        folder = self._env.get("ASSISTANT_SECRETS_DIR")
        file = Path(folder) / ref.id if folder else None
        value = file.read_text(encoding="utf-8").strip() if file and file.is_file() else ""
        return value or self._env[ref.id]


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} is missing")
    return value


def make_backend(env: Mapping[str, str]) -> ExecutionBackend:
    kind, image = env.get("ASSISTANT_BACKEND", "podman"), _required(env, "ASSISTANT_IMAGE")
    if kind == "kubernetes":
        return KubernetesBackend(KubernetesBackendConfig(namespace=_required(env, "ASSISTANT_NAMESPACE"), image=image))
    if kind == "podman":
        return PodmanBackend(PodmanBackendConfig(connection=PodmanConnection(mode="local"), image=image))
    raise ValueError("ASSISTANT_BACKEND must be podman or kubernetes")


def build(env: Mapping[str, str], backend: ExecutionBackend) -> WorkflowAgentEngine:
    provider = cast(CliProvider, env.get("ASSISTANT_PROVIDER", "claude-code"))
    if provider not in get_args(CliProvider):
        raise ValueError("ASSISTANT_PROVIDER must be one of " + ", ".join(get_args(CliProvider)))
    secrets = tuple(name.strip() for name in _required(env, "ASSISTANT_SECRETS").split(",") if name.strip())
    for name in secrets:
        _required(env, name)
    engine = WorkflowAgentEngine(
        EngineRuntimeConfig(storage_path=Path(_required(env, "ASSISTANT_DB")), max_active_attempts=2),
        backend, HostSecrets(env))
    engine.register_engine(CLIEngine(EngineConfig(
        id=ENGINE_ID, provider=provider,
        expected_version=_required(env, "ASSISTANT_ENGINE_VERSION"), secret_env=secrets)))
    engine.register_model(ModelDefinition(id=MODEL_ID, provider=provider, options={"model": _required(env, "ASSISTANT_MODEL")}))
    observed = env.get("ASSISTANT_INSTANCES", "")
    engine.register_workflow(assistant_workflow(
        secrets, Observer(Instances(parse_instances(observed))) if observed else None))
    return engine


async def serve(env: Mapping[str, str]) -> None:
    engine = build(env, make_backend(env))
    app = AssistantApp(engine, _required(env, "ASSISTANT_TOKEN"))
    stop, loop = asyncio.Event(), asyncio.get_running_loop()
    for number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(number, stop.set)
    await engine.start()
    address = env.get("ASSISTANT_HOST", "127.0.0.1"), int(env.get("ASSISTANT_PORT", "8091"))
    server = ThreadingHTTPServer(address, make_handler(app, loop))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        await stop.wait()
    finally:
        await asyncio.to_thread(server.shutdown)
        await engine.stop()


def main() -> None:
    try:
        asyncio.run(serve(os.environ))
    except ValueError as error:
        raise SystemExit(f"assistant: {error}") from None


if __name__ == "__main__":
    main()
