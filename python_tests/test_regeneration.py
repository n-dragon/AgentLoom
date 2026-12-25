"""Safety tests for the fully Python source manifest."""
from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from tools.regenerate import BEGIN, END, FENCE, ManifestError, load_manifest, refresh, regenerate


def _spec(files: list[dict[str, str]]) -> str:
    payload = json.dumps({"format": "AgentEngine-source-v1", "files": files}, ensure_ascii=False, indent=2)
    return "# SPEC\n\n" + BEGIN + "\n" + FENCE + "json\n" + payload + "\n" + FENCE + "\n" + END + "\n"


def _item(name: str, data: str = "x", mode: str = "0644") -> dict[str, str]:
    return {"path": name, "text": data, "sha256": hashlib.sha256(data.encode()).hexdigest(), "mode": mode}


def test_manifest_validation_rejects_unsafe_paths_and_bad_digest() -> None:
    for bad in ("../escape", "/etc/passwd", "a//b", ".git/config", "a\\b", "SPECIFICATION.md"):
        with pytest.raises(ManifestError):
            load_manifest(_spec([_item(bad)]))
    with pytest.raises(ManifestError):
        load_manifest(_spec([_item("ok.py", "x"), _item("ok.py", "x")]))
    with pytest.raises(ManifestError):
        load_manifest(_spec([_item("ok.py", "x"), _item("ok.py/nested", "x")]))
    wrong = _item("ok.py")
    wrong["sha256"] = "0" * 64
    with pytest.raises(ManifestError):
        load_manifest(_spec([wrong]))


def test_regenerate_round_trip_and_no_overwrite(tmp_path: Path) -> None:
    spec = tmp_path / "SPECIFICATION.md"
    spec.write_text(_spec([_item("pkg/module.py", "print('hi')\n"), _item("bin/run", "#!/bin/sh\n", "0755")]))
    target = tmp_path / "output"
    assert regenerate(spec, target) == 3
    assert (target / "pkg/module.py").read_text() == "print('hi')\n"
    assert (target / "bin/run").stat().st_mode & 0o111
    assert (target / "SPECIFICATION.md").read_bytes() == spec.read_bytes()
    with pytest.raises(ManifestError):
        regenerate(spec, target)


def test_refresh_and_check_reject_stale_manifest(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "src").mkdir()
    source = tmp_path / "src" / "hello.py"
    source.write_text("print('hello')\n")
    spec = tmp_path / "SPECIFICATION.md"
    spec.write_text(_spec([_item("dummy", "not tracked")]))
    subprocess.run(["git", "-C", str(tmp_path), "add", "src/hello.py", "SPECIFICATION.md"], check=True)
    with pytest.raises(ManifestError, match="stale"):
        refresh(spec, check=True)
    assert refresh(spec) == 1
    assert refresh(spec, check=True) == 1
    output = tmp_path / "rebuilt"
    assert regenerate(spec, output) == 2
    assert (output / "src/hello.py").read_bytes() == source.read_bytes()


def test_symlink_in_index_is_refused(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "target").write_text("ok")
    (tmp_path / "sym").symlink_to("target")
    spec = tmp_path / "SPECIFICATION.md"
    spec.write_text(_spec([_item("dummy")]))
    subprocess.run(["git", "-C", str(tmp_path), "add", "sym", "SPECIFICATION.md"], check=True)
    with pytest.raises(ManifestError, match="symlinks"):
        refresh(spec)


@pytest.mark.parametrize("name", ["ecosysteme", "concurrents"])
def test_unmanaged_file_changes_do_not_stale_the_manifest(tmp_path: Path, name: str) -> None:
    """docs/ecosysteme.md et docs/concurrents.md sont réécrits automatiquement : hors
    manifeste, jamais obsolètes."""
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    (tmp_path / "docs").mkdir()
    eco = tmp_path / "docs" / f"{name}.md"
    eco.write_text("# v1\n")
    (tmp_path / "a.py").write_text("x = 1\n")
    spec = tmp_path / "SPECIFICATION.md"
    spec.write_text(_spec([_item("dummy")]))
    subprocess.run(["git", "-C", str(tmp_path), "add", "a.py", f"docs/{name}.md", "SPECIFICATION.md"], check=True)
    assert refresh(spec) == 1  # a.py seulement
    eco.write_text("# v2\n")
    subprocess.run(["git", "-C", str(tmp_path), "add", f"docs/{name}.md"], check=True)
    assert refresh(spec, check=True) == 1
    assert name not in spec.read_text()
