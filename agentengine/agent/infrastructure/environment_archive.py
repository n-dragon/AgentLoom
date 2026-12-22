"""Inputs of an agent environment turned into a tar archive, and resource units for the backends (Agents en Pods Kubernetes sans montage hôte : image par agent et transfert d'entrée avant le moteur)."""
from __future__ import annotations

import io
import os
import stat
import tarfile
from pathlib import Path

from ..domain.environment import (
    INPUT_ARCHIVE_MAX, INPUT_ENTRIES_MAX, EnvironmentFile, EnvironmentInputError,
)


def cpu_cores(quantity: str) -> str:
    """Kubernetes CPU quantity as a Podman `--cpus` value."""
    return f"{int(quantity[:-1]) / 1000:g}" if quantity.endswith("m") else quantity


def memory_bytes(quantity: str) -> int:
    return int(quantity[:-2]) * (1024 ** 3 if quantity.endswith("Gi") else 1024 ** 2)


def _real_root(root: str) -> str:
    try:
        real = Path(root).resolve(strict=True)
    except (OSError, RuntimeError):
        raise EnvironmentInputError("allowed input root missing or invalid") from None
    if str(real) != root or not real.is_dir():
        raise EnvironmentInputError("allowed input root is not a real directory")
    return root


def _entry(archive: tarfile.TarFile, path: Path, name: str, budget: list[int]) -> None:
    info = path.lstat()
    budget[1] += 1
    if budget[1] > INPUT_ENTRIES_MAX:
        raise EnvironmentInputError("too many input entries")
    member = tarfile.TarInfo(name)
    member.mtime = 0
    if stat.S_ISDIR(info.st_mode):
        member.type, member.mode = tarfile.DIRTYPE, 0o755
        archive.addfile(member)
        for child in sorted(os.listdir(path)):
            _entry(archive, path / child, f"{name}/{child}", budget)
    elif stat.S_ISREG(info.st_mode):
        budget[0] += info.st_size
        if budget[0] > INPUT_ARCHIVE_MAX:
            raise EnvironmentInputError("inputs are too large")
        member.size = info.st_size
        member.mode = 0o755 if info.st_mode & 0o111 else 0o644
        with open(path, "rb") as source:
            archive.addfile(member, source)
    else:
        # Symlinks, devices and sockets never leave the orchestrator.
        raise EnvironmentInputError("input is neither a regular file nor a directory")


def build_input_archive(files: tuple[EnvironmentFile, ...], allowed_roots: tuple[str, ...]) -> bytes:
    """Deterministic tar of the declared inputs, read under the allowed roots only.

    Fails closed: no allowed root, a source outside them, a symlink anywhere on
    the way or an oversized input refuses the whole archive.
    """
    roots = [_real_root(root) for root in allowed_roots]
    if not roots:
        raise EnvironmentInputError("allowed input roots are required")
    output = io.BytesIO()
    budget = [0, 0]
    try:
        with tarfile.open(fileobj=output, mode="w", format=tarfile.PAX_FORMAT) as archive:
            for item in files:
                source = Path(item.source)
                if (not item.source.startswith("/") or os.path.normpath(item.source) != item.source
                        or str(source.resolve(strict=True)) != item.source):
                    raise EnvironmentInputError("input source must be a real absolute path")
                if not any(os.path.commonpath((root, item.source)) == root for root in roots):
                    raise EnvironmentInputError("input source is outside allowed roots")
                parent = ""
                for part in item.destination.split("/")[:-1]:
                    parent = f"{parent}/{part}" if parent else part
                    if parent not in archive.getnames():
                        folder = tarfile.TarInfo(parent)
                        folder.type, folder.mode, folder.mtime = tarfile.DIRTYPE, 0o755, 0
                        archive.addfile(folder)
                _entry(archive, source, item.destination, budget)
    except (OSError, RuntimeError):
        raise EnvironmentInputError("input source missing or unreadable") from None
    return output.getvalue()
