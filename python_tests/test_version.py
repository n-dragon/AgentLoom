"""The package version follows the latest released CHANGELOG entry (one release per version)."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_pyproject_version_matches_latest_changelog_release() -> None:
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    headings = re.findall(r"^## v(\d+\.\d+\.\d+)\b", (ROOT / "CHANGELOG.md").read_text(encoding="utf-8"), re.M)
    assert headings, "CHANGELOG.md has no `## vX.Y.Z` entry"
    assert headings[0] == version, (
        f"pyproject.toml version {version} != latest CHANGELOG release v{headings[0]}: "
        "bump [project].version together with the CHANGELOG entry"
    )
