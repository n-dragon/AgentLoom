"""Isolated execution backends. No host execution of agent commands.

Podman uses its API CLI (optionally SSH service connection), Kubernetes
uses kubectl with credentials provided by the operator. Both enforce ownership
labels before reading results. Secret values never appear in argv or logs.
"""
from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import re
import tarfile
from dataclasses import dataclass, field
from typing import Mapping, Protocol, Literal, cast
from uuid import UUID

# Re-exported as before the move (old path `agent.backends`, ARCHITECTURE rule 7).
from ..application.ports import AttemptNotStartedError as AttemptNotStartedError
from ..application.ports import AttemptStatus as AttemptStatus
from ..application.ports import BackendError as BackendError
from ..application.ports import BackendResult as BackendResult
from ..application.ports import EnvironmentPrepareError as EnvironmentPrepareError
from ..application.ports import ExecutionBackend as ExecutionBackend
from ..application.ports import ExecutionInstance as ExecutionInstance
from ..application.ports import ResultStatus as ResultStatus
from ..application.ports import StartAttempt as StartAttempt
from ..application.ports import SteerRefused
from ..domain.environment import PRIVATE_PREFIX, WORKSPACE, AgentEnvironment
from .environment_archive import build_input_archive, cpu_cores, memory_bytes
from . import steering
from .mounts import (
    KubernetesBackendConfig, PodmanBackendConfig, resolved_agent_mounts, validate_agent_mounts,
)
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
ENV_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RESULT_MAX = 1_048_576
OBSERVATIONS_MAX = 524_288
UID_MAX = 256  # `kubectl create --output jsonpath={.metadata.uid}`: a UUID, never the Pod
UID_RE = re.compile(r"[A-Za-z0-9-]{1,128}")


_BOOTSTRAP = ("python", "-m", "agentengine.agent.infrastructure.bootstrap")
START_DEADLINE_S = 300.0


@dataclass(frozen=True, slots=True)
class CommandResult:
    code: int
    stdout: bytes = b""
    # True when stderr matched the caller's `refusal` pattern. The stderr text itself
    # never leaves `subprocess_command`, so no secret can leak through it (Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain).
    refused: bool = False


class CommandRunner(Protocol):
    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: re.Pattern[bytes] | None = None,
    ) -> CommandResult: ...


# The API server answered with a definitive refusal: nothing was created. Timeouts,
# 5xx and throttling (`Timeout`, `InternalError`, `ServiceUnavailable`…) stay ambiguous.
KUBERNETES_REFUSAL = re.compile(
    rb"^Error from server \((?:Forbidden|Invalid|BadRequest|RequestEntityTooLarge)\)", re.M,
)
_STDERR_SCAN = 65_536
SECRET_GONE_CHECKS = 10
SECRET_GONE_INTERVAL_S = 0.5


def _accepts_refusal(runner: object) -> bool:
    """Whether an injected command runner takes the `refusal` keyword (Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain)."""
    try:
        parameters = inspect.signature(runner).parameters.values()  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    return any(p.name == "refusal" or p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters)


class PlainCommandRunner(Protocol):
    """Command runner without refusal detection (signature before Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain): still accepted."""

    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
    ) -> CommandResult: ...


class TimedCommandRunner(Protocol):
    """Runner of the long commands of an agent environment (input copy, preparation)."""

    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        timeout_s: float = 30,
    ) -> CommandResult: ...


def _exit_code(proc: asyncio.subprocess.Process) -> int | None:
    # Read through a call: the event loop sets returncode behind mypy's narrowing.
    return proc.returncode


async def subprocess_command(
    argv: tuple[str, ...], *, stdin: bytes | None = None,
    environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
    timeout_s: float = 30, refusal: re.Pattern[bytes] | None = None,
) -> CommandResult:
    """Bound output and duration; never return stderr, to prevent secret leakage.

    With ``refusal``, the first 64 KiB of stderr are only matched against it.
    """
    if not argv:
        raise BackendError("backend_command_invalid")
    proc = await asyncio.create_subprocess_exec(
        *argv, stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE if refusal is not None else asyncio.subprocess.DEVNULL,
        env={**os.environ, **environment} if environment else None,
    )
    assert proc.stdout is not None
    errors = asyncio.ensure_future(_scan_stderr(proc.stderr)) if refusal is not None else None
    stdout = proc.stdout
    chunks: list[bytes] = []
    size = 0

    async def drain() -> None:
        # Read in a loop: one read() returns only what is buffered. Read at most one byte
        # beyond the limit so oversized output cannot allocate unbounded memory.
        nonlocal size
        while chunk := await stdout.read(min(65_536, output_limit + 1 - size)):
            chunks.append(chunk)
            size += len(chunk)
            if size > output_limit:
                raise BackendError("backend_output_oversized")

    async def feed() -> None:
        if stdin is None:
            return
        assert proc.stdin is not None
        proc.stdin.write(stdin)
        try:
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError):
            pass  # The child exited or closed its stdin: its exit code tells the outcome.

    # Writing and reading run together under the same deadline: a child that writes
    # before reading its input, or past the output limit, never blocks the call.
    reader = asyncio.ensure_future(drain())
    writer = asyncio.ensure_future(feed())
    try:
        async with asyncio.timeout(timeout_s):
            # proc.wait() also waits for stdout to close, which a detached descendant
            # (conmon behind `podman run --detach`) may hold open: poll the exit status.
            while proc.returncode is None and not reader.done():
                await asyncio.wait((reader, writer), timeout=0.05,
                                   return_when=asyncio.FIRST_EXCEPTION)
                if writer.done():
                    writer.result()
            if reader.done():
                reader.result()
                code = await proc.wait()
            else:
                code = cast(int, _exit_code(proc))
                await asyncio.wait((reader,), timeout=1)
                if reader.done():
                    reader.result()
            if writer.done():
                writer.result()
            refused = False
            if errors is not None and refusal is not None and code != 0:
                # Bounded like stdout: a descendant may hold stderr open too.
                await asyncio.wait((errors,), timeout=1)
                refused = errors.done() and refusal.search(errors.result()) is not None
        return CommandResult(code=code, stdout=b"".join(chunks), refused=refused)
    except BaseException:
        if proc.returncode is None:
            proc.kill()
            # Bounded: proc.wait() would also wait for a descendant holding stdout open.
            for _ in range(100):
                if _exit_code(proc) is not None:
                    break
                await asyncio.sleep(0.05)
        raise
    finally:
        reader.cancel()
        writer.cancel()
        if errors is not None:
            errors.cancel()
        # Close our end of the pipes: a descendant may keep stdout open long after
        # the call returned, which would otherwise hold a descriptor per call.
        transport = getattr(proc, "_transport", None)
        if transport is not None:
            transport.close()


async def _scan_stderr(stream: asyncio.StreamReader | None) -> bytes:
    """Keep the head of stderr for matching; drain the rest so the child never blocks."""
    head = b""
    if stream is None:
        return head
    while chunk := await stream.read(65_536):
        if len(head) < _STDERR_SCAN:
            head += chunk[:_STDERR_SCAN - len(head)]
    return head


def _name(attempt_id: str) -> str:
    try:
        if not UUID_RE.fullmatch(attempt_id) or str(UUID(attempt_id)) != attempt_id:
            raise ValueError()
    except (ValueError, TypeError):
        raise BackendError("attempt_identity_invalid") from None
    return "agentengine-" + attempt_id


def _result(raw: bytes, attempt_id: str) -> BackendResult:
    try:
        value: object = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError()
        if value.get("attemptId") != attempt_id:
            raise ValueError()
        run_id = value.get("runId")
        exit_code = value.get("technicalExitCode")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError()
        if exit_code is not None and (not isinstance(exit_code, int) or isinstance(exit_code, bool)):
            raise ValueError()
        format_error = value.get("outputFormatError")
        if format_error is not None and format_error != "invalid_json":
            raise ValueError()
        return BackendResult(
            run_id, attempt_id, value.get("payload"), exit_code, format_error,
        )
    except (ValueError, TypeError, UnicodeError):
        raise BackendError("backend_result_invalid") from None


def _object(data: bytes) -> dict[str, object]:
    try:
        value: object = json.loads(data)
        if not isinstance(value, dict):
            raise ValueError()
        return value
    except (ValueError, TypeError, UnicodeError):
        raise BackendError("backend_response_invalid") from None


def _tar_file(data: bytes, expected: str, limit: int) -> bytes:
    """Never unpack. Reject links, wrong filenames, oversized or ambiguous entries."""
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            members = archive.getmembers()
            if len(members) != 1:
                raise ValueError()
            member = members[0]
            if not member.isfile() or member.name.split("/")[-1] != expected or member.size > limit:
                raise ValueError()
            source = archive.extractfile(member)
            if source is None:
                raise ValueError()
            content = source.read(limit + 1)
            if len(content) != member.size or len(content) > limit:
                raise ValueError()
            return content
    except (tarfile.TarError, OSError, ValueError, EOFError):
        raise BackendError("backend_result_archive_invalid") from None


def _gated(spec: AgentEnvironment, argv: tuple[str, ...]) -> tuple[str, ...]:
    return (*_BOOTSTRAP, "gate", str(spec.gate_deadline_s), "--", *argv)


class _Preparing(Protocol):
    async def get_status(self, attempt_id: str) -> AttemptStatus: ...
    async def stop(self, attempt_id: str, mode: Literal["graceful", "force"]) -> None: ...
    async def _exec(
        self, attempt_id: str, argv: tuple[str, ...], *, stdin: bytes | None, timeout_s: float,
    ) -> int: ...


async def _prepare(backend: _Preparing, attempt_id: str, spec: AgentEnvironment, archive: bytes | None) -> None:
    """Copy inputs, run the preparation, then open the gate. Any failure before
    the gate opens stops the instance: a certain failure, without engine start."""
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + START_DEADLINE_S
        while (status := (await backend.get_status(attempt_id)).status) != "running":
            if status != "pending" or loop.time() >= deadline:
                raise EnvironmentPrepareError("environment_start_failed")
            await asyncio.sleep(0.5)
        private = any(item.destination.startswith(f"{PRIVATE_PREFIX}/") for item in spec.files)
        if archive is not None and await backend._exec(
            attempt_id, (*_BOOTSTRAP, "unpack-private" if private else "unpack"), stdin=archive, timeout_s=300,
        ) != 0:
            raise EnvironmentPrepareError("environment_input_transfer_failed")
        for command in spec.prepare:
            if await backend._exec(
                attempt_id, (*_BOOTSTRAP, "run", str(command.timeout_s), "--", *command.argv),
                stdin=None, timeout_s=command.timeout_s + 30,
            ) != 0:
                raise EnvironmentPrepareError("environment_prepare_failed")
    except BaseException as failure:
        # The gate is still closed: stopping the instance guarantees no engine call.
        # An unconfirmed stop stays ambiguous for the caller (plain BackendError).
        try:
            if (await backend.get_status(attempt_id)).status in ("pending", "running"):
                await backend.stop(attempt_id, "force")
        except Exception:
            raise BackendError("backend_stop_failed") from None
        if isinstance(failure, (EnvironmentPrepareError, asyncio.CancelledError)):
            raise
        raise EnvironmentPrepareError("environment_prepare_failed") from None
    # Past this point the engine may start: a failed `open` is ambiguous.
    if await backend._exec(attempt_id, (*_BOOTSTRAP, "open"), stdin=None, timeout_s=30) != 0:
        raise BackendError("backend_gate_failed")


class _Steering(Protocol):
    async def get_status(self, attempt_id: str) -> AttemptStatus: ...
    async def _exec(
        self, attempt_id: str, argv: tuple[str, ...], *, stdin: bytes | None, timeout_s: float,
    ) -> int: ...


async def _steer(backend: _Steering, attempt_id: str, message: str) -> None:
    """Hand one steering message to the worker's inbox (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)), through `exec`.

    Certain refusals, nothing delivered: an instance that is not running, a closed or
    absent inbox (`not_active`), or a worker image that cannot steer (`unsupported`).
    Any other failure leaves the delivery unknown (`BackendError`).
    """
    data = message.encode("utf-8")
    if not data.strip() or len(data) > steering.MAX_MESSAGE_BYTES:
        raise SteerRefused("unsupported")
    if (await backend.get_status(attempt_id)).status != "running":
        raise SteerRefused("not_active")
    code = await backend._exec(attempt_id, (*_BOOTSTRAP, "steer"), stdin=data, timeout_s=30)
    if code == steering.EXIT_CLOSED:
        raise SteerRefused("not_active")
    if code == steering.EXIT_INVALID:
        raise SteerRefused("unsupported")
    if code != 0:
        raise BackendError("backend_steer_failed")


def _input_archive(spec: AgentEnvironment | None, roots: tuple[str, ...]) -> bytes | None:
    """Built before anything is created: an unreadable input starts no instance."""
    if spec is None or not spec.files:
        return None
    return build_input_archive(spec.files, roots)


class PodmanBackend:
    def __init__(self, config: PodmanBackendConfig, runner: CommandRunner = subprocess_command):
        self.config = config
        self._run = runner

    async def _exec(
        self, attempt_id: str, argv: tuple[str, ...], *, stdin: bytes | None, timeout_s: float,
    ) -> int:
        args = self._prefix() + ("exec", *(("--interactive",) if stdin is not None else ()),
                                 _name(attempt_id), *argv)
        return (await cast(TimedCommandRunner, self._run)(
            args, stdin=stdin, output_limit=4096, timeout_s=timeout_s,
        )).code

    def _prefix(self) -> tuple[str, ...]:
        if self.config.connection.mode == "local":
            return ("podman", "--remote=false")
        uri = self.config.connection.uri
        if uri is None or not uri.startswith("ssh://"):
            raise BackendError("backend_connection_invalid")
        return ("podman", "--remote", "--url", uri)

    async def _command(
        self, args: tuple[str, ...], *, env: Mapping[str, str] | None = None,
        limit: int = 2_100_000,
    ) -> CommandResult:
        return await self._run(self._prefix() + args, environment=env, output_limit=limit)

    async def _absent(self, name: str) -> bool:
        """True only when Podman answers that the container does not exist (exit 1)."""
        try:
            result = await self._command(("container", "exists", name), limit=1024)
        except Exception:
            return False
        return result.code == 1

    async def _inspect(self, attempt_id: str) -> dict[str, object]:
        response = await self._command(("container", "inspect", _name(attempt_id)), limit=65_536)
        if response.code != 0:
            raise BackendError("backend_instance_unavailable")
        try:
            value: object = json.loads(response.stdout)
            if not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], dict):
                raise ValueError()
            obj = cast(dict[str, object], value[0])
            config = obj.get("Config")
            labels = config.get("Labels") if isinstance(config, dict) else None
            if (not isinstance(labels, dict) or
                    labels.get("agentengine.attempt") != attempt_id or
                    not isinstance(obj.get("Id"), str)):
                raise BackendError("backend_ownership_mismatch")
            return obj
        except (ValueError, TypeError):
            raise BackendError("backend_response_invalid") from None

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        name = _name(request.attempt_id)
        if not request.argv:
            raise BackendError("backend_command_invalid")
        if any(not ENV_RE.fullmatch(key) for key in request.environment):
            raise BackendError("backend_secret_name_invalid")
        spec = request.agent_environment
        mounts = resolved_agent_mounts(spec.mounts if spec is not None else (), self.config)
        if spec is not None and any(
            os.path.commonpath((WORKSPACE, m.destination)) == WORKSPACE for m in mounts
        ):
            raise BackendError("backend_workspace_conflict")
        archive = _input_archive(spec, self.config.allowed_input_roots)
        args: tuple[str, ...] = (
            "run", "--detach", "--name", name,
            "--label", f"agentengine.attempt={request.attempt_id}",
            "--label", f"agentengine.run={request.run_id}",
            "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--read-only", "--read-only-tmpfs=false",
            "--mount", "type=volume,destination=/tmp",
        )
        for mount in mounts:
            args += (
                "--mount",
                f"type=bind,source={mount.source},destination={mount.destination}"
                + (",readonly" if mount.read_only else ""),
            )
        for key in request.environment:
            args += ("--env", key)
        image, argv = self.config.image, request.argv
        if spec is not None:
            # U=true: the volume belongs to the container user, whatever the image.
            args += ("--mount", f"type=volume,destination={WORKSPACE},U=true")
            if spec.resources is not None:
                args += ("--cpus", cpu_cores(spec.resources.cpu),
                         "--memory", str(memory_bytes(spec.resources.memory)))
            image, argv = spec.image or image, _gated(spec, argv)
        args += (image,) + argv
        response = await self._command(args, env=request.environment, limit=256)
        # Local only: `podman run` is the process creating the container, so once it
        # exited nothing is in flight. Over SSH a lost connection may leave the
        # remote creation running: the absence then proves nothing.
        if (response.code != 0 and self.config.connection.mode == "local"
                and await self._absent(name)):
            raise AttemptNotStartedError("backend_start_refused")
        if response.code != 0 or not re.fullmatch(rb"[a-f0-9]{64}\s*", response.stdout):
            raise BackendError("backend_start_failed")
        if spec is not None:
            await _prepare(self, request.attempt_id, spec, archive)
        return ExecutionInstance(response.stdout.decode("ascii").strip(), request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        info = await self._inspect(attempt_id)
        state = info.get("State")
        state = state if isinstance(state, dict) else {}
        status = state.get("Status")
        if status == "running":
            result: ResultStatus = "running"
        elif status in ("created", "configured", "initialized"):
            result = "pending"
        elif status in ("exited", "stopped"):
            result = "completed" if state.get("ExitCode") == 0 else "failed"
        else:
            result = "failed"
        return AttemptStatus(attempt_id, result)

    async def _copy(self, attempt_id: str, filename: str, limit: int) -> bytes | None:
        await self._inspect(attempt_id)
        response = await self._command(
            ("cp", f"{_name(attempt_id)}:/tmp/{filename}", "-"),
            limit=limit + 64_000,
        )
        if response.code != 0:
            return None
        return _tar_file(response.stdout, filename, limit)

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        data = await self._copy(attempt_id, "agentengine-result.json", RESULT_MAX)
        return _result(data, attempt_id) if data is not None else None

    async def get_observations(self, attempt_id: str) -> str | None:
        data = await self._copy(attempt_id, "agentengine-observations.jsonl", OBSERVATIONS_MAX)
        if data is None:
            return None
        try:
            return data.decode("utf-8")
        except UnicodeError:
            raise BackendError("backend_observation_invalid") from None

    async def steer(self, attempt_id: str, message: str) -> None:
        await _steer(self, attempt_id, message)

    async def stop(self, attempt_id: str, mode: Literal["graceful", "force"]) -> None:
        await self._inspect(attempt_id)
        args = ("kill", _name(attempt_id)) if mode == "force" else (
            "stop", "--time", "5", _name(attempt_id),
        )
        if (await self._command(args, limit=256)).code != 0:
            raise BackendError("backend_stop_failed")

    async def cleanup(self, attempt_id: str) -> None:
        await self._inspect(attempt_id)
        if (await self._command(
            ("rm", "--force", "--volumes", _name(attempt_id)), limit=256,
        )).code != 0:
            raise BackendError("backend_cleanup_failed")


class KubernetesBackend:
    def __init__(
        self, config: KubernetesBackendConfig,
        runner: CommandRunner | PlainCommandRunner = subprocess_command,
    ):
        if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?", config.namespace):
            raise ValueError("backend_namespace_invalid")
        self.config = config
        # Every call but the Pod creation uses the plain signature.
        self._run: PlainCommandRunner = runner
        self._refusing: CommandRunner | None = (
            cast(CommandRunner, runner) if _accepts_refusal(runner) else None
        )

    def _prefix(self) -> tuple[str, ...]:
        target: tuple[str, ...] = ()
        if self.config.kubeconfig is not None:
            target += ("--kubeconfig", self.config.kubeconfig)
        if self.config.context is not None:
            target += ("--context", self.config.context)
        return ("kubectl", *target, "--namespace", self.config.namespace)

    async def _exec(
        self, attempt_id: str, argv: tuple[str, ...], *, stdin: bytes | None, timeout_s: float,
    ) -> int:
        args = self._prefix() + ("exec", *(("--stdin",) if stdin is not None else ()),
                                 _name(attempt_id), "--container", "agent", "--", *argv)
        return (await cast(TimedCommandRunner, self._run)(
            args, stdin=stdin, output_limit=4096, timeout_s=timeout_s,
        )).code

    async def _command(
        self, args: tuple[str, ...], *, stdin: bytes | None = None, limit: int = 2_100_000,
    ) -> CommandResult:
        return await self._run(self._prefix() + args, stdin=stdin, output_limit=limit)

    async def _delete_secret(self, name: str) -> bool:
        """True only once the API answers that the Secret no longer exists.

        With ``--wait=false`` a 0 exit only means the deletion was accepted: a
        finalizer may keep the Secret, so its absence is checked, for at most 5 s.
        """
        for _ in range(2):
            try:
                if (await self._command(
                    ("delete", "secret", name, "--ignore-not-found", "--wait=false"), limit=1024,
                )).code == 0:
                    break
            except Exception:
                pass
        else:
            return False
        for attempt in range(SECRET_GONE_CHECKS):
            try:
                probe = await self._command(
                    ("get", "secret", name, "--ignore-not-found", "--output", "name"), limit=1024,
                )
                if probe.code == 0 and not probe.stdout.strip():
                    return True
            except Exception:
                pass
            if attempt + 1 < SECRET_GONE_CHECKS:
                await asyncio.sleep(SECRET_GONE_INTERVAL_S)
        return False

    async def _absent(self, name: str) -> bool:
        """True only when the API answers that the Pod does not exist."""
        try:
            result = await self._command(
                ("get", "pod", name, "--ignore-not-found", "--output", "name"), limit=1024,
            )
        except Exception:
            return False
        return result.code == 0 and not result.stdout.strip()

    async def _pod(self, attempt_id: str) -> dict[str, object]:
        result = await self._command(
            ("get", "pod", _name(attempt_id), "--output", "json"), limit=200_000,
        )
        if result.code != 0:
            raise BackendError("backend_instance_unavailable")
        pod = _object(result.stdout)
        metadata = pod.get("metadata")
        labels = metadata.get("labels") if isinstance(metadata, dict) else None
        if not isinstance(labels, dict) or labels.get("agentengine.attempt") != attempt_id:
            raise BackendError("backend_ownership_mismatch")
        return pod

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        name = _name(request.attempt_id)
        if not request.argv:
            raise BackendError("backend_command_invalid")
        if request.agent_environment is not None and request.agent_environment.mounts:
            raise BackendError("backend_mounts_unsupported")
        if any(not ENV_RE.fullmatch(key) for key in request.environment):
            raise BackendError("backend_secret_name_invalid")
        spec = request.agent_environment
        archive = _input_archive(spec, self.config.allowed_input_roots)
        resources = spec.resources if spec is not None else None
        agent_mounts: list[dict[str, object]] = [{"name": "tmp", "mountPath": "/tmp"}]
        volumes: list[dict[str, object]] = [{"name": "tmp", "emptyDir": {"sizeLimit": "512Mi"}}]
        if spec is not None:
            agent_mounts.append({"name": "workspace", "mountPath": WORKSPACE})
            volumes.append({"name": "workspace", "emptyDir": {"sizeLimit": spec.workspace_size}})
        labels = {
            "app.kubernetes.io/managed-by": "agentengine",
            "agentengine.attempt": request.attempt_id,
            "agentengine.run": request.run_id,
        }
        security = {
            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
            "privileged": False, "capabilities": {"drop": ["ALL"]},
        }
        env = [{"name": k, "valueFrom": {"secretKeyRef": {"name": name, "key": k}}}
               for k in request.environment]
        pod = {
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": name, "labels": labels,
                         "annotations": {"agentengine.agent": request.agent_id}},
            "spec": {
                "restartPolicy": "Never", "automountServiceAccountToken": False,
                "enableServiceLinks": False, "terminationGracePeriodSeconds": 5,
                "securityContext": {
                    "runAsNonRoot": True, "runAsUser": 1000, "runAsGroup": 1000,
                    "fsGroup": 1000, "seccompProfile": {"type": "RuntimeDefault"},
                },
                "volumes": volumes,
                "containers": [
                    {
                        "name": "agent",
                        "image": (spec.image if spec is not None else None) or self.config.image,
                        "command": list(_gated(spec, request.argv) if spec is not None else request.argv),
                        "env": env,
                        "volumeMounts": agent_mounts,
                        "securityContext": security,
                        "resources": {
                            "requests": {
                                "cpu": (resources.cpu_request if resources else None) or "100m",
                                "memory": (resources.memory_request if resources else None) or "256Mi",
                            },
                            "limits": {
                                "cpu": resources.cpu if resources else "1",
                                "memory": resources.memory if resources else "1Gi",
                            },
                        },
                    },
                    {
                        "name": "keeper", "image": self.config.image,
                        "command": ["sleep", "infinity"],
                        "volumeMounts": [{"name": "tmp", "mountPath": "/tmp", "readOnly": True}],
                        "securityContext": security,
                        "resources": {
                            "requests": {"cpu": "5m", "memory": "8Mi"},
                            "limits": {"cpu": "50m", "memory": "32Mi"},
                        },
                    },
                ],
            },
        }
        secret = {
            "apiVersion": "v1", "kind": "Secret", "type": "Opaque",
            "metadata": {"name": name, "labels": labels},
            "stringData": dict(request.environment),
        }
        created = await self._command(
            ("create", "--filename", "-", "--output", "name"),
            stdin=json.dumps(secret).encode(), limit=1024,
        )
        if created.code != 0:
            raise BackendError("backend_secret_create_failed")
        # Only the UID comes back: the full Pod echoes argv (a worker request of up to
        # 64 KiB), which would overflow any output bound once the Pod already exists.
        create = self._prefix() + ("create", "--filename", "-", "--output", "jsonpath={.metadata.uid}")
        result = await (
            self._refusing(create, stdin=json.dumps(pod).encode(), output_limit=UID_MAX,
                           refusal=KUBERNETES_REFUSAL)
            if self._refusing is not None
            # A runner without refusal detection never reports a certain refusal.
            else self._run(create, stdin=json.dumps(pod).encode(), output_limit=UID_MAX)
        )
        if result.code != 0:
            # Certain only if the API refused explicitly AND the Pod does not exist:
            # a lost response or a timeout may still create it later.
            refused = result.refused and await self._absent(name)
            if not await self._delete_secret(name):
                # The attempt's secret may remain: report an unknown start, never a
                # certain one, so that the durable layer keeps the attempt to clean up.
                raise BackendError("backend_start_failed")
            if refused:
                raise AttemptNotStartedError("backend_start_refused")
            raise BackendError("backend_start_failed")
        uid = result.stdout.decode("ascii", errors="replace").strip()
        if not UID_RE.fullmatch(uid):
            raise BackendError("backend_instance_identity_invalid")
        owner = {"metadata": {"ownerReferences": [
            {"apiVersion": "v1", "kind": "Pod", "name": name, "uid": uid},
        ]}}
        # No secrets in argv here: patch contains only Pod UID metadata.
        await self._command(
            ("patch", "secret", name, "--type", "merge", "--patch", json.dumps(owner)),
            limit=1024,
        )
        if spec is not None:
            await _prepare(self, request.attempt_id, spec, archive)
        return ExecutionInstance(uid, request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        pod = await self._pod(attempt_id)
        status = pod.get("status")
        status = status if isinstance(status, dict) else {}
        containers = status.get("containerStatuses")
        agent: dict[str, object] = {}
        if isinstance(containers, list):
            for item in containers:
                if isinstance(item, dict) and item.get("name") == "agent":
                    agent = item
        state = agent.get("state")
        state = state if isinstance(state, dict) else {}
        if isinstance(state.get("terminated"), dict):
            outcome: ResultStatus = (
                "completed" if state["terminated"].get("exitCode") == 0 else "failed"
            )
        elif status.get("phase") == "Failed":
            outcome = "failed"
        elif isinstance(state.get("running"), dict):
            outcome = "running"
        elif state.get("waiting") == {"reason": "InvalidImageName"}:
            outcome = "failed"
        else:
            outcome = "pending"
        return AttemptStatus(attempt_id, outcome)

    async def _read(self, attempt_id: str, path: str, limit: int) -> bytes | None:
        await self._pod(attempt_id)
        result = await self._command(
            ("exec", _name(attempt_id), "--container", "keeper", "--",
             "head", "--bytes", str(limit + 1), path), limit=limit + 1,
        )
        if result.code != 0:
            return None
        if len(result.stdout) > limit:
            raise BackendError("backend_result_oversized")
        return result.stdout

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        data = await self._read(attempt_id, "/tmp/agentengine-result.json", RESULT_MAX)
        return _result(data, attempt_id) if data is not None else None

    async def get_observations(self, attempt_id: str) -> str | None:
        data = await self._read(attempt_id, "/tmp/agentengine-observations.jsonl", OBSERVATIONS_MAX)
        return data.decode("utf-8") if data is not None else None

    async def steer(self, attempt_id: str, message: str) -> None:
        await _steer(self, attempt_id, message)

    async def stop(self, attempt_id: str, mode: Literal["graceful", "force"]) -> None:
        selector = "agentengine.attempt=" + _name(attempt_id).removeprefix("agentengine-")
        args: tuple[str, ...] = ("delete", "pod", "--selector", selector, "--ignore-not-found", "--wait=false")
        args += ("--grace-period=0", "--force") if mode == "force" else ("--grace-period=5",)
        if (await self._command(args, limit=1024)).code != 0:
            raise BackendError("backend_stop_failed")

    async def cleanup(self, attempt_id: str) -> None:
        name = _name(attempt_id)
        selector = "agentengine.attempt=" + attempt_id
        pod = await self._command(
            ("delete", "pod", "--selector", selector, "--ignore-not-found", "--wait=false",
             "--grace-period=0"), limit=1024,
        )
        secret = await self._command(
            ("delete", "secret", name, "--ignore-not-found", "--wait=false"), limit=1024,
        )
        if pod.code != 0 or secret.code != 0:
            raise BackendError("backend_cleanup_failed")
