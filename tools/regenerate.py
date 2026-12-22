#!/usr/bin/env python3
"""Safely rebuild AgentEngine's complete source manifest using Python."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

BEGIN = "<!-- BEGIN REGENERATION MANIFEST -->"
END = "<!-- END REGENERATION MANIFEST -->"
FENCE = chr(96) * 3
_BLOCK = re.compile(
    r"^" + re.escape(BEGIN) + r"\n" + re.escape(FENCE) +
    r"json\n(.*?)\n" + re.escape(FENCE) + r"\n" +
    re.escape(END) + r"$", re.MULTILINE | re.DOTALL,
)
_FORMAT = "AgentEngine-source-v1"
# Fichiers suivis par Git mais hors manifeste : réécrits automatiquement (AgentEngineManager merge seul ses PR
# d'écosystème), ils ne doivent pas rendre le manifeste obsolète ; ils ne sont donc pas régénérés non plus.
UNMANAGED = frozenset({"docs/ecosysteme.md"})


class ManifestError(ValueError):
    """Safe error without raw source contents."""


@dataclass(frozen=True)
class ManifestFile:
    path: str
    content: bytes
    mode: int


def _digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _safe_path(name: object) -> str:
    if (
        not isinstance(name, str)
        or not name
        or name.startswith("/")
        or "\\" in name
        or "\x00" in name
        or re.match(r"^[A-Za-z]:", name)
        or any(part in ("", ".", "..", ".git") for part in name.split("/"))
        or name == "SPECIFICATION.md"
    ):
        raise ManifestError("Unsafe or duplicate manifest path")
    return name


def _match(text: str) -> re.Match[str]:
    matches = list(_BLOCK.finditer(text))
    if len(matches) != 1:
        raise ManifestError("Specification must contain exactly one regeneration manifest")
    return matches[0]


def load_manifest(text: str) -> list[ManifestFile]:
    match = _match(text)
    try:
        payload = json.loads(match.group(1))
    except (ValueError, TypeError):
        raise ManifestError("Invalid manifest JSON") from None
    if not isinstance(payload, dict) or payload.get("format") != _FORMAT:
        raise ManifestError("Unsupported source manifest")
    entries = payload.get("files")
    if not isinstance(entries, list) or not entries:
        raise ManifestError("Empty or invalid source manifest")
    seen: set[str] = set()
    files: list[ManifestFile] = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise ManifestError("Invalid manifest entry")
        name = _safe_path(entry.get("path"))
        if name in seen:
            raise ManifestError("Duplicate manifest path")
        seen.add(name)
        mode = entry.get("mode")
        content_text = entry.get("text")
        expected = entry.get("sha256")
        if mode not in ("0644", "0755") or not isinstance(content_text, str):
            raise ManifestError("Invalid file mode or text")
        content = content_text.encode("utf-8")
        if not isinstance(expected, str) or _digest(content) != expected:
            raise ManifestError("Content hash mismatch: " + name)
        files.append(ManifestFile(name, content, int(mode, 8)))
    for name in seen:
        if any("/".join(name.split("/")[:i]) in seen for i in range(1, len(name.split("/")))):
            raise ManifestError("File path is also used as a directory")
    return files


def _tracked_sources(root: Path) -> list[dict[str, str]]:
    process = subprocess.run(
        ["git", "-C", str(root), "ls-files", "--stage", "-z"],
        capture_output=True, check=False,
    )
    if process.returncode:
        raise ManifestError("git ls-files failed")
    result: list[dict[str, str]] = []
    for line in process.stdout.split(b"\0"):
        if not line:
            continue
        try:
            descriptor, name_raw = line.split(b"\t", 1)
            git_mode, _sha, stage = descriptor.decode("ascii").split(" ")
            raw_name = name_raw.decode("utf-8")
            if raw_name == "SPECIFICATION.md" or raw_name in UNMANAGED:
                continue
            name = _safe_path(raw_name)
        except (ValueError, UnicodeError):
            raise ManifestError("Invalid git index entry") from None
        if git_mode not in ("100644", "100755") or stage != "0":
            raise ManifestError("Manifest disallows symlinks, submodules and unresolved indexes")
        path = root / name
        if path.is_symlink() or not path.is_file() or not stat.S_ISREG(path.lstat().st_mode):
            raise ManifestError("Tracked source must be a regular file: " + name)
        try:
            content = path.read_bytes()
            decoded = content.decode("utf-8", errors="strict")
        except UnicodeError:
            raise ManifestError("Tracked source must be UTF-8: " + name) from None
        result.append({
            "path": name,
            "mode": "0755" if git_mode == "100755" else "0644",
            "sha256": _digest(content),
            "text": decoded,
        })
    return sorted(result, key=lambda entry: entry["path"])


def refresh(specification: Path, *, check: bool = False) -> int:
    spec = specification.resolve(strict=True)
    text = spec.read_text(encoding="utf-8")
    match = _match(text)
    files = _tracked_sources(spec.parent)
    if not files:
        raise ManifestError("Empty source manifest")
    document = json.dumps(
        {"format": _FORMAT, "files": files}, indent=2, ensure_ascii=False,
    )
    block = BEGIN + "\n" + FENCE + "json\n" + document + "\n" + FENCE + "\n" + END
    updated = text[:match.start()] + block + text[match.end():]
    load_manifest(updated)
    if check:
        if text != updated:
            raise ManifestError("Source manifest is stale; run --refresh")
    else:
        fd, temporary = tempfile.mkstemp(prefix=".specification-", dir=spec.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as target:
                target.write(updated)
            os.chmod(temporary, 0o644)
            os.replace(temporary, spec)
        finally:
            if os.path.lexists(temporary):
                os.unlink(temporary)
    return len(files)


def regenerate(specification: Path, destination: Path) -> int:
    spec = specification.resolve(strict=True)
    files = load_manifest(spec.read_text(encoding="utf-8"))
    dest = destination.absolute()
    if os.path.lexists(dest):
        raise ManifestError("Destination must not exist; existing files are never overwritten")
    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".AgentEngine-regeneration-", dir=dest.parent))
    try:
        for file in files:
            path = staging / file.path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(file.content)
            path.chmod(file.mode)
        target_spec = staging / "SPECIFICATION.md"
        target_spec.write_bytes(spec.read_bytes())
        target_spec.chmod(0o644)
        if os.path.lexists(dest):
            raise ManifestError("Destination appeared during regeneration")
        staging.rename(dest)
    finally:
        if staging.exists():
            shutil.rmtree(staging)
    return len(files) + 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="regenerate.py")
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument("--refresh", action="store_true")
    operation.add_argument("--check", action="store_true")
    parser.add_argument("specification", type=Path)
    parser.add_argument("destination", type=Path, nargs="?")
    args = parser.parse_args(argv)
    try:
        if args.refresh or args.check:
            if args.destination is not None:
                raise ManifestError("--check/--refresh do not accept a destination")
            count = refresh(args.specification, check=args.check)
        else:
            if args.destination is None:
                raise ManifestError("A new destination directory is required")
            count = regenerate(args.specification, args.destination)
        print("Verified" if args.check else "Recorded" if args.refresh else "Regenerated", count, "files")
        return 0
    except (ManifestError, OSError) as error:
        print("Regeneration failed:", str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
