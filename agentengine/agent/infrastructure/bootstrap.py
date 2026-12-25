"""Runs inside the attempt instance, before the engine (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur).

`gate` holds the engine command until the backend has copied the inputs and run
the preparation; `unpack`, `run`, `open` and `abort` are the backend's steps,
executed in the same container (`unpack-private` when some inputs stay out of the
workspace, config du workspace chargée par Claude Code, permissions OpenCode ouvertes par défaut). The engine starts only after `open`. `steer` hands a steering message to the running worker (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).
"""
from __future__ import annotations

import os
import subprocess
import sys
import tarfile
import time
from pathlib import Path

from ..domain.environment import GATE_FILE, INPUT_ARCHIVE_MAX, PRIVATE_INPUTS, PRIVATE_PREFIX, WORKSPACE
from . import steering

EXIT_ABORTED = 70
EXIT_TIMEOUT = 124


def _mark(value: str, gate: Path) -> int:
    pending = gate.with_name(gate.name + ".tmp")
    pending.write_text(value, encoding="ascii")
    os.replace(pending, gate)
    return 0


def _gate(deadline_s: float, argv: list[str], gate: Path, workspace: Path) -> int:
    limit = time.monotonic() + deadline_s
    while True:
        try:
            state = gate.read_text(encoding="ascii")
        except OSError:
            state = ""
        if state == "go":
            break
        if state == "abort" or time.monotonic() >= limit:
            return EXIT_ABORTED
        time.sleep(0.2)
    os.chdir(workspace)
    os.environ["AGENTENGINE_WORKSPACE"] = str(workspace)
    os.execvp(argv[0], argv)


def _unpack(workspace: Path, private: Path | None = None) -> int:
    """Extract the inputs; with `private`, those under PRIVATE_PREFIX go there instead."""
    data = sys.stdin.buffer.read(INPUT_ARCHIVE_MAX + 1_048_576)
    if sys.stdin.buffer.read(1):
        return 1
    import io
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
            # The `data` filter refuses links leaving the tree, devices and absolute names.
            for member in archive.getmembers():
                top, _, rest = member.name.partition("/")
                if private is None or top != PRIVATE_PREFIX:
                    archive.extract(member, workspace, filter="data")
                elif rest:
                    archive.extract(member.replace(name=rest), private, filter="data")
    except (tarfile.TarError, OSError, ValueError):
        return 1
    return 0


def _run(timeout_s: float, argv: list[str], workspace: Path) -> int:
    try:
        done = subprocess.run(
            argv, cwd=workspace, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=timeout_s, check=False,
        )
    except subprocess.TimeoutExpired:
        return EXIT_TIMEOUT
    except OSError:
        return 127
    return done.returncode if 0 <= done.returncode < 124 else 1


def main(
    args: list[str], *, gate: Path = Path(GATE_FILE), workspace: Path = Path(WORKSPACE),
    inbox: Path = steering.INBOX, private: Path = Path(PRIVATE_INPUTS),
) -> int:
    try:
        if args[:1] == ["open"] and len(args) == 1:
            return _mark("go", gate)
        if args[:1] == ["abort"] and len(args) == 1:
            return _mark("abort", gate)
        if args[:1] == ["unpack"] and len(args) == 1:
            return _unpack(workspace)
        if args[:1] == ["unpack-private"] and len(args) == 1:
            # A distinct step: an older image refuses it instead of losing the files.
            return _unpack(workspace, private)
        if args[:1] == ["steer"] and len(args) == 1:
            # Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn): one steering message on stdin, into the worker's inbox.
            return steering.deliver(sys.stdin.buffer.read(steering.MAX_MESSAGE_BYTES + 1), inbox)
        if args[:1] in (["gate"], ["run"]) and len(args) >= 4 and args[2] == "--":
            seconds = float(args[1])
            if not 0 < seconds <= 86_400:
                return 2
            if args[0] == "gate":
                return _gate(seconds, args[3:], gate, workspace)
            return _run(seconds, args[3:], workspace)
    except (OSError, ValueError):
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
