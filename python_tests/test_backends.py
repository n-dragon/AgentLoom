"""Isolated backend contract tests; fake command runners, no real Podman/Kube."""

from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import tarfile
from dataclasses import dataclass, field
from re import Pattern
from typing import Mapping
from uuid import uuid4

import pytest

from agentengine.agent.infrastructure.backends import (
    KUBERNETES_REFUSAL, AttemptNotStartedError, BackendError, CommandResult, KubernetesBackend,
    PodmanBackend,
    StartAttempt, subprocess_command,
)
from agentengine.agent.infrastructure.mounts import KubernetesBackendConfig, PodmanBackendConfig, PodmanConnection


ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"


def _archive(name: str, text: str) -> bytes:
    output = io.BytesIO()
    payload = text.encode()
    with tarfile.open(fileobj=output, mode="w") as tar:
        info = tarfile.TarInfo(name)
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    return output.getvalue()


@dataclass
class Fake:
    calls: list[tuple[tuple[str, ...], bytes | None, Mapping[str, str] | None]] = field(
        default_factory=list
    )

    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
    ) -> CommandResult:
        self.calls.append((argv, stdin, environment))
        if "container" in argv and "inspect" in argv:
            return CommandResult(0, json.dumps([{
                "Id": "abc",
                "Config": {"Labels": {"agentengine.attempt": ID}},
                "State": {"Status": "exited", "ExitCode": 0},
            }]).encode())
        if "cp" in argv:
            return CommandResult(0, _archive("agentengine-result.json", json.dumps({
                "runId": "r", "attemptId": ID, "payload": {"ok": True},
                "technicalExitCode": 0,
            })))
        if "run" in argv:
            return CommandResult(0, b"a" * 64 + b"\n")
        if "get" in argv and "pod" in argv:
            return CommandResult(0, json.dumps({
                "metadata": {"labels": {"agentengine.attempt": ID}},
                "status": {"containerStatuses": [
                    {"name": "agent", "state": {"terminated": {"exitCode": 0}}}
                ]},
            }).encode())
        if "create" in argv and "jsonpath={.metadata.uid}" in argv:
            return CommandResult(0, b"uid-1")
        if "exec" in argv:
            return CommandResult(0, json.dumps({
                "runId": "r", "attemptId": ID, "payload": {"ok": True},
                "technicalExitCode": 0,
            }).encode())
        return CommandResult(0, b"secret/agentengine-abc" if "create" in argv else b"ok")


@pytest.mark.asyncio
async def test_podman_start_secrets_only_in_environment() -> None:
    fake = Fake()
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine:py",
    ), fake)
    result = await backend.start(StartAttempt(
        run_id="r", attempt_id=ID, agent_id="agent",
        argv=("python", "-m", "agentengine.agent.infrastructure.worker"),
        environment={"SECRET_TOKEN": "never-in-argv"},
    ))
    assert result.id == "a" * 64
    argv, _stdin, env = fake.calls[0]
    assert "SECRET_TOKEN" in argv
    assert "never-in-argv" not in " ".join(argv)
    assert env == {"SECRET_TOKEN": "never-in-argv"}
    status = await backend.get_status(ID)
    assert status.status == "completed"
    output = await backend.get_result(ID)
    assert output is not None and output.payload == {"ok": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("remote", [False, True])
async def test_podman_transport_honors_connection_mode(
    monkeypatch: pytest.MonkeyPatch, remote: bool,
) -> None:
    # PY-PODMAN-LOCAL-TRANSPORT: no Podman process or remote service is contacted.
    monkeypatch.setenv("CONTAINER_HOST", "ssh://operator.invalid")
    monkeypatch.setenv("CONTAINER_CONNECTION", "ambient")
    fake = Fake()
    connection = (
        PodmanConnection(mode="ssh", uri="ssh://explicit.invalid")
        if remote else PodmanConnection(mode="local")
    )
    backend = PodmanBackend(PodmanBackendConfig(connection=connection, image="fixture:py"), fake)
    await backend.start(StartAttempt("r", ID, "a", ("python",)))
    await backend.get_result(ID)
    expected = (
        ("podman", "--remote", "--url", "ssh://explicit.invalid")
        if remote else ("podman", "--remote=false")
    )
    assert fake.calls
    assert all(argv[:len(expected)] == expected for argv, _, _ in fake.calls)


@pytest.mark.asyncio
async def test_podman_rejects_wrong_owner() -> None:
    class Foreign(Fake):
        async def __call__(
            self, argv: tuple[str, ...], *, stdin: bytes | None = None,
            environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
        ) -> CommandResult:
            if "inspect" in argv:
                return CommandResult(0, b'[{"Id":"abc","Config":{"Labels":{"agentengine.attempt":"other"}}}]')
            return await super().__call__(
                argv, stdin=stdin, environment=environment, output_limit=output_limit,
            )

    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine:py",
    ), Foreign())
    with pytest.raises(BackendError, match="backend_ownership_mismatch"):
        await backend.get_result(ID)


@pytest.mark.asyncio
async def test_podman_rejects_invalid_attempt_identity_before_runner() -> None:
    fake = Fake()
    backend = PodmanBackend(PodmanBackendConfig(
        connection=PodmanConnection(mode="local"), image="agentengine:py",
    ), fake)
    with pytest.raises(BackendError, match="attempt_identity_invalid"):
        await backend.start(StartAttempt("r", "not-uuid", "a", ("python",)))
    assert fake.calls == []


@pytest.mark.asyncio
async def test_kubernetes_secrets_by_stdin_and_keeper_is_readonly() -> None:
    fake = Fake()
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agentengine", image="agentengine:py",
    ), fake)
    started = await backend.start(StartAttempt(
        "r", ID, "reviewer", ("python", "-m", "agentengine.agent.infrastructure.worker"),
        environment={"CODEX_API_KEY": "secretvalue"},
    ))
    assert started.id == "uid-1"
    all_argv = "\n".join(" ".join(args) for args, _, _ in fake.calls)
    assert "secretvalue" not in all_argv
    secret = json.loads(fake.calls[0][1] or b"")
    assert secret["stringData"]["CODEX_API_KEY"] == "secretvalue"
    pod = json.loads(fake.calls[1][1] or b"")
    assert pod["spec"]["automountServiceAccountToken"] is False
    assert pod["spec"]["containers"][1]["volumeMounts"][0]["readOnly"] is True
    assert pod["spec"]["containers"][0]["securityContext"]["privileged"] is False
    status = await backend.get_status(ID)
    assert status.status == "completed"
    result = await backend.get_result(ID)
    assert result is not None and result.payload == {"ok": True}


@pytest.mark.asyncio
async def test_kubernetes_start_with_maximal_worker_request_returns_only_the_uid() -> None:
    # Regression: `--output json` echoed the Pod, argv included. A worker request near
    # 64 KiB overflowed the output bound after the Pod existed: an ambiguous start that
    # left an orphan Pod (keeper running) holding the namespace quota.
    class Bounded(Fake):
        async def __call__(
            self, argv: tuple[str, ...], *, stdin: bytes | None = None,
            environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
            refusal: Pattern[bytes] | None = None,
        ) -> CommandResult:
            if "create" in argv and "--output" in argv and "pod" in (stdin or b"").decode().lower():
                self.calls.append((argv, stdin, environment))
                out = argv[argv.index("--output") + 1]
                stdout = b"uid-1" if out == "jsonpath={.metadata.uid}" else stdin or b""
                if len(stdout) > output_limit:
                    raise BackendError("backend_output_oversized")
                return CommandResult(0, stdout)
            return await super().__call__(
                argv, stdin=stdin, environment=environment, output_limit=output_limit,
            )

    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agentengine", image="agentengine:py",
    ), Bounded())
    request = "x" * 65_536
    started = await backend.start(StartAttempt(
        "r", ID, "manager-veille", ("python", "-m", "agentengine.agent.infrastructure.worker", request),
    ))
    assert started.id == "uid-1"


@pytest.mark.asyncio
async def test_kubernetes_start_rejects_an_identity_that_is_not_a_uid() -> None:
    class Garbage(Fake):
        async def __call__(
            self, argv: tuple[str, ...], *, stdin: bytes | None = None,
            environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
            refusal: Pattern[bytes] | None = None,
        ) -> CommandResult:
            if "create" in argv and "jsonpath={.metadata.uid}" in argv:
                return CommandResult(0, b"")
            return await super().__call__(
                argv, stdin=stdin, environment=environment, output_limit=output_limit,
            )

    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agentengine", image="agentengine:py",
    ), Garbage())
    with pytest.raises(BackendError, match="backend_instance_identity_invalid"):
        await backend.start(StartAttempt("r", ID, "a", ("python",)))


@pytest.mark.asyncio
async def test_kubernetes_failure_deletes_orphan_secret() -> None:
    class PodFailed(Fake):
        async def __call__(
            self, argv: tuple[str, ...], *, stdin: bytes | None = None,
            environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
        ) -> CommandResult:
            if "create" in argv and "jsonpath={.metadata.uid}" in argv:
                self.calls.append((argv, stdin, environment))
                return CommandResult(1, b"ignored")
            return await super().__call__(
                argv, stdin=stdin, environment=environment, output_limit=output_limit,
            )

    fake = PodFailed()
    backend = KubernetesBackend(KubernetesBackendConfig(
        namespace="agentengine", image="agentengine:py",
    ), fake)
    with pytest.raises(BackendError, match="backend_start_failed"):
        await backend.start(StartAttempt("r", ID, "a", ("python",)))
    assert any("secret" in argv and "delete" in argv for argv, _, _ in fake.calls)


@pytest.mark.asyncio
async def test_wrong_owner_kubernetes_fails_closed() -> None:
    class Wrong(Fake):
        async def __call__(
            self, argv: tuple[str, ...], *, stdin: bytes | None = None,
            environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
        ) -> CommandResult:
            if "get" in argv and "pod" in argv:
                return CommandResult(0, b'{"metadata":{"labels":{"agentengine.attempt":"wrong"}}}')
            return await super().__call__(
                argv, stdin=stdin, environment=environment, output_limit=output_limit,
            )
    backend = KubernetesBackend(
        KubernetesBackendConfig(namespace="agentengine", image="agentengine:py"), Wrong(),
    )
    with pytest.raises(BackendError, match="backend_ownership_mismatch"):
        await backend.get_result(ID)


def test_tar_result_symlink_or_duplicates_rejected() -> None:
    from agentengine.agent.infrastructure.backends import _tar_file
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as tar:
        link = tarfile.TarInfo("agentengine-result.json")
        link.type = tarfile.SYMTYPE
        link.linkname = "/etc/passwd"
        tar.addfile(link)
    with pytest.raises(BackendError):
        _tar_file(output.getvalue(), "agentengine-result.json", 1024)


@dataclass
class Refusing(Fake):
    """The instance creation fails; `explicit` tells whether stderr was a refusal."""

    probe: CommandResult = field(default_factory=lambda: CommandResult(0, b""))
    explicit: bool = True
    secret_delete_code: int = 0
    secret_present: bool = False

    async def __call__(
        self, argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
        refusal: Pattern[bytes] | None = None,
    ) -> CommandResult:
        if ("create" in argv and "jsonpath={.metadata.uid}" in argv) or "run" in argv:
            self.calls.append((argv, stdin, environment))
            return CommandResult(1, b"", refused=self.explicit and refusal is not None)
        if "get" in argv and "secret" in argv:
            self.calls.append((argv, stdin, environment))
            return CommandResult(0, b"secret/x\n" if self.secret_present else b"")
        if "--ignore-not-found" in argv and "get" in argv or "exists" in argv:
            self.calls.append((argv, stdin, environment))
            return self.probe
        if "delete" in argv and "secret" in argv:
            self.calls.append((argv, stdin, environment))
            return CommandResult(self.secret_delete_code)
        return await super().__call__(
            argv, stdin=stdin, environment=environment, output_limit=output_limit,
        )


def _kubernetes(fake: Fake) -> KubernetesBackend:
    return KubernetesBackend(KubernetesBackendConfig(namespace="agentengine", image="agentengine:py"), fake)


def _podman(fake: Fake, mode: str = "local") -> PodmanBackend:
    connection = PodmanConnection(mode="local") if mode == "local" else PodmanConnection(
        mode="ssh", uri="ssh://agent@host/run/podman/podman.sock",
    )
    return PodmanBackend(PodmanBackendConfig(image="agentengine:py", connection=connection), fake)


@pytest.mark.asyncio
async def test_kubernetes_explicit_refusal_with_pod_absent_is_not_started() -> None:
    # Pod de tentative non créé (quota, mémoire) : step_outcome_unknown et run indeterminate au lieu d'un échec certain: quota or admission refusal by the API server, and the Pod does not exist.
    fake = Refusing()
    with pytest.raises(AttemptNotStartedError, match="backend_start_refused"):
        await _kubernetes(fake).start(StartAttempt("r", ID, "a", ("python",)))
    assert any("secret" in argv and "delete" in argv for argv, _, _ in fake.calls)


@pytest.mark.asyncio
@pytest.mark.parametrize(("explicit", "probe"), [
    (False, CommandResult(0, b"")),  # lost response or timeout, Pod not (yet) visible
    (True, CommandResult(1, b"")),  # API unreachable for the probe
    (True, CommandResult(0, b"pod/agentengine-x\n")),  # created despite the error
])
async def test_kubernetes_failed_create_without_proof_stays_ambiguous(
    explicit: bool, probe: CommandResult,
) -> None:
    with pytest.raises(BackendError, match="backend_start_failed") as raised:
        await _kubernetes(Refusing(probe=probe, explicit=explicit)).start(
            StartAttempt("r", ID, "a", ("python",)))
    assert not isinstance(raised.value, AttemptNotStartedError)


@pytest.mark.asyncio
async def test_kubernetes_refusal_with_undeleted_secret_is_not_reported_as_certain() -> None:
    fake = Refusing(secret_delete_code=1)
    with pytest.raises(BackendError, match="backend_start_failed") as raised:
        await _kubernetes(fake).start(StartAttempt("r", ID, "a", ("python",)))
    assert not isinstance(raised.value, AttemptNotStartedError)
    assert sum("secret" in argv and "delete" in argv for argv, _, _ in fake.calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(("mode", "probe", "refused"), [
    ("local", CommandResult(1, b""), True),  # `podman container exists`: 1 = absent
    ("local", CommandResult(0, b""), False),  # exists
    ("local", CommandResult(125, b""), False),  # error: unknown
    ("ssh", CommandResult(1, b""), False),  # remote creation may still be in flight
])
async def test_podman_failed_run_is_not_started_only_when_local_and_absent(
    mode: str, probe: CommandResult, refused: bool,
) -> None:
    with pytest.raises(BackendError) as raised:
        await _podman(Refusing(probe=probe), mode).start(StartAttempt("r", ID, "a", ("python",)))
    assert isinstance(raised.value, AttemptNotStartedError) is refused
    assert str(raised.value) == ("backend_start_refused" if refused else "backend_start_failed")


@pytest.mark.asyncio
@pytest.mark.parametrize(("stderr", "refused"), [
    ('Error from server (Forbidden): pods "x" is forbidden: exceeded quota: q', True),
    ("Error from server (Invalid): Pod is invalid", True),
    ("Error from server (Timeout): the server was unable to return a response", False),
    ("Unable to connect to the server: dial tcp: i/o timeout", False),
])
async def test_subprocess_command_matches_refusal_without_returning_stderr(
    stderr: str, refused: bool,
) -> None:
    script = f"import sys; sys.stdout.write('out'); sys.stderr.write({stderr!r}); sys.exit(1)"
    result = await subprocess_command((sys.executable, "-c", script), refusal=KUBERNETES_REFUSAL)
    assert (result.code, result.stdout, result.refused) == (1, b"out", refused)
    assert stderr.encode() not in repr(result).encode()

def _writer(size: int) -> tuple[str, ...]:
    return (sys.executable, "-c", f"import sys; sys.stdout.write('x' * {size})")


@pytest.mark.asyncio
async def test_subprocess_command_reads_output_larger_than_one_chunk() -> None:
    # subprocess_command tronque stdout au-delà d'un bloc : observations « unavailable » et blocage de 30 s (Podman, v6.6.1): a single read() returned one chunk, then wait() hung on the child's full pipe.
    result = await asyncio.wait_for(subprocess_command(_writer(1_048_576)), 10)
    assert result.code == 0
    assert len(result.stdout) == 1_048_576


@pytest.mark.asyncio
async def test_subprocess_command_oversized_output_fails_without_timeout() -> None:
    with pytest.raises(BackendError, match="backend_output_oversized"):
        await asyncio.wait_for(subprocess_command(_writer(1_048_576), output_limit=100_000), 10)


@pytest.mark.asyncio
async def test_subprocess_command_returns_when_descendant_keeps_stdout_open() -> None:
    # subprocess_command tronque stdout au-delà d'un bloc : observations « unavailable » et blocage de 30 s (Podman, v6.6.1): a detached descendant (conmon behind `podman run --detach`) inherits stdout;
    # the exit of the direct child must end the call, not the close of the pipe.
    loop = asyncio.get_running_loop()
    started = loop.time()
    result = await asyncio.wait_for(
        subprocess_command(("sh", "-c", "echo abc; (sleep 20 &)"), timeout_s=10), 10,
    )
    assert result.code == 0
    assert result.stdout == b"abc\n"
    assert loop.time() - started < 5


@pytest.mark.asyncio
async def test_subprocess_command_keeps_exit_code_and_stdin() -> None:
    result = await subprocess_command(("sh", "-c", "cat; exit 3"), stdin=b"payload")
    assert result.code == 3
    assert result.stdout == b"payload"


@pytest.mark.asyncio
async def test_subprocess_command_oversized_output_before_reading_large_stdin() -> None:
    # The child fills stdout before reading stdin: the limit must end the call at once,
    # not leave it blocked writing stdin.
    script = "import sys; sys.stdout.write('x' * 1_000_000); sys.stdout.flush(); sys.stdin.read()"
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(BackendError, match="backend_output_oversized"):
        await asyncio.wait_for(subprocess_command(
            (sys.executable, "-c", script), stdin=b"y" * 4_000_000, output_limit=100_000,
        ), 10)
    assert loop.time() - started < 5


@pytest.mark.asyncio
async def test_subprocess_command_large_stdin_and_output_together() -> None:
    script = "import sys; data = sys.stdin.buffer.read(); sys.stdout.buffer.write(data)"
    payload = b"z" * 3_000_000
    result = await asyncio.wait_for(subprocess_command(
        (sys.executable, "-c", script), stdin=payload, output_limit=4_000_000,
    ), 10)
    assert (result.code, result.stdout) == (0, payload)


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc")
@pytest.mark.asyncio
async def test_subprocess_command_releases_descriptors_while_descendant_lives() -> None:
    before = len(os.listdir("/proc/self/fd"))
    for _ in range(5):
        result = await subprocess_command(("sh", "-c", "echo abc; (sleep 20 &)"), timeout_s=10)
        assert result.stdout == b"abc\n"
    await asyncio.sleep(0.1)
    assert len(os.listdir("/proc/self/fd")) <= before + 1


@pytest.mark.asyncio
async def test_kubernetes_refusal_with_secret_still_present_is_not_certain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Deletion accepted (`--wait=false`, exit 0) but the Secret remains (finalizer).
    monkeypatch.setattr("agentengine.agent.infrastructure.backends.SECRET_GONE_INTERVAL_S", 0)
    fake = Refusing(secret_present=True)
    with pytest.raises(BackendError, match="backend_start_failed") as raised:
        await _kubernetes(fake).start(StartAttempt("r", ID, "a", ("python",)))
    assert not isinstance(raised.value, AttemptNotStartedError)
    assert sum("get" in argv and "secret" in argv for argv, _, _ in fake.calls) == 10


@pytest.mark.asyncio
async def test_kubernetes_runner_without_refusal_keyword_keeps_working() -> None:
    # An injected runner written for the former CommandRunner signature.
    calls: list[tuple[str, ...]] = []

    async def legacy(
        argv: tuple[str, ...], *, stdin: bytes | None = None,
        environment: Mapping[str, str] | None = None, output_limit: int = 2_100_000,
    ) -> CommandResult:
        calls.append(argv)
        if "create" in argv and "jsonpath={.metadata.uid}" in argv:
            return CommandResult(1, b"")
        if "get" in argv:
            return CommandResult(0, b"")
        return CommandResult(0, b"secret/x" if "create" in argv else b"")

    backend = KubernetesBackend(
        KubernetesBackendConfig(namespace="agentengine", image="agentengine:py"), legacy,
    )
    with pytest.raises(BackendError, match="backend_start_failed") as raised:
        await backend.start(StartAttempt("r", ID, "a", ("python",)))
    assert not isinstance(raised.value, AttemptNotStartedError)
    assert any("delete" in argv and "secret" in argv for argv in calls)
