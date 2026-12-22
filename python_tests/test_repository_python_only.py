"""Repository-level contract: no TypeScript or Bun runtime remains tracked."""
from __future__ import annotations

import subprocess
from pathlib import Path


def test_python_only_repository_sources() -> None:
    root = Path(__file__).resolve().parents[1]
    tracked = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"],
        capture_output=True,
        check=True,
    ).stdout.decode("utf-8").split("\0")
    paths = {name for name in tracked if name}
    assert not [path for path in paths if path.endswith((".ts", ".tsx", ".mts", ".cts"))]
    assert paths.isdisjoint({"bun.lock", "bunfig.toml", "package.json", "tsconfig.json"})
    assert not [name for name in paths if name.endswith("/tsconfig.json")]
    assert not [path for path in paths if path.startswith("impl/")]
    workflow_paths = [root / path for path in paths if path.startswith(".github/workflows/")]
    for workflow in workflow_paths:
        content = workflow.read_text(encoding="utf-8")
        assert "setup-bun" not in content
        assert "bun install" not in content
        assert "bun test" not in content
