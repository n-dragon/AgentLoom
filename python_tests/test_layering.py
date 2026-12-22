"""Structure du paquet : `agent/` n'importe jamais `workflow/`, et chaque module n'a qu'un chemin (v8, API v8 sans redondance : retirer les doublons de l'API publique)."""
from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent / "agentengine"
def _imported_modules(path: Path) -> set[str]:
    """Absolute names of the modules imported by a file of the `agentengine.agent` package (any depth)."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            package = ["agentengine", *path.relative_to(ROOT).parts[:-1]]
            base = package[: len(package) - (node.level - 1)] if node.level else []
            name = ".".join([*base, *([node.module] if node.module else [])])
            found.add(name)
            found.update(f"{name}.{alias.name}" for alias in node.names)
    return found


def test_agent_package_never_imports_workflow_package() -> None:
    offenders = {
        path.name: sorted(name for name in _imported_modules(path) if name.startswith("agentengine.workflow"))
        for path in (ROOT / "agent").rglob("*.py")
    }
    assert {name: found for name, found in offenders.items() if found} == {}


def test_agent_package_does_not_load_workflow_package() -> None:
    code = (
        "import sys, agentengine.agent.domain.contracts, agentengine.agent.application.execution, agentengine.agent.infrastructure.worker;"
        "sys.exit(any(n.startswith('agentengine.workflow') for n in sys.modules))"
    )
    # `agentengine/__init__` loads both sides; check the agent modules' own imports in isolation.
    probe = "import sys, types; sys.modules['agentengine'] = types.ModuleType('agentengine');" \
        f"sys.modules['agentengine'].__path__ = [{str(ROOT)!r}];" + code
    assert subprocess.run([sys.executable, "-c", probe], check=False).returncode == 0


# Paths removed in v8.0.0 (API v8 sans redondance : retirer les doublons de l'API publique): every module has a single, canonical path.
REMOVED = (
    "backends", "boundary", "contracts", "cutover", "engines", "execution", "mounts", "observations", "outbox",
    "persistence", "reports", "retention", "worker", "workflow_runtime",
    *(f"agent.{name}" for name in (
        "acp", "backends", "bootstrap", "boundary", "contracts", "engines", "environment", "execution",
        "mounts", "observations", "worker",
    )),
    *(f"workflow.{name}" for name in ("contracts", "cutover", "outbox", "persistence", "reports", "retention", "runtime")),
    "workflow.infrastructure.runner",
)


@pytest.mark.parametrize("old", REMOVED)
def test_removed_path_no_longer_exists(old: str) -> None:
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module(f"agentengine.{old}")


@pytest.mark.parametrize("module", ["agentengine.agent.infrastructure.worker", "agentengine.agent.infrastructure.bootstrap"])
def test_attempt_entrypoints_run_from_their_canonical_path(module: str) -> None:
    # Attempt images start these modules with `python -m`; without arguments they refuse cleanly.
    done = subprocess.run([sys.executable, "-m", module], check=False, capture_output=True)
    assert done.returncode != 0 and b"Traceback" not in done.stderr

