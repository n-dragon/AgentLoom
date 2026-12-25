"""Architecture rules of modular monolith, onion per module (Architecture cible — Onion Architecture et inversion des dépendances).

Every file of `agentengine` belongs to a module (`agent`, `workflow`, `improvement`) and a layer
(`domain`, `application`, `infrastructure`), or to the composition root. Imports
point inwards. Known gaps are listed in `KNOWN_VIOLATIONS` and only shrink: a
new gap fails, and so does a listed gap that no longer exists (ratchet).
"""
from __future__ import annotations

import ast
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parent.parent / "agentengine"
LAYERS = ("domain", "application", "infrastructure")
MODULES = ("agent", "workflow", "improvement")  # a module may import the ones before it
KERNEL = "kernel"  # shared base types, ids and errors: imported by all, imports nothing internal
COMPOSITION = {"__init__.py", "_exports.py", "engine.py", "cli.py"}
DOMAIN_LIBRARIES = {"agentengine", "pydantic"}  # besides the non-technical standard library
TECHNICAL = {"sqlite3", "subprocess", "tarfile", "fcntl", "selectors", "signal", "shutil", "socket"}

# Files not yet moved under `<module>/<layer>/`: their layer is declared here.
FLAT_LAYERS: dict[str, str] = {
    "agent/__init__.py": "application",
    "workflow/__init__.py": "application",
}

# Gaps that the migration of Architecture cible — Onion Architecture et inversion des dépendances removes, PR after PR. Never add to this list.
KNOWN_VIOLATIONS: set[str] = set()


@dataclass(frozen=True)
class Place:
    """Where a file sits: `module` is None for the composition root."""

    module: str | None
    layer: str


def place(relative: str) -> Place:
    """Module and layer of a file of the package. A file outside the map has no layer: one path per module (v8)."""
    parts = relative.split("/")
    if len(parts) == 1:
        if relative in COMPOSITION:
            return Place(None, "composition")
        return Place(None, "unclassified")
    module = parts[0]
    if module == KERNEL:
        return Place(KERNEL, "domain")
    if len(parts) >= 3 and parts[1] in LAYERS:
        return Place(module, parts[1])
    if len(parts) == 2 and parts[1] == "__init__.py" or relative in FLAT_LAYERS:
        return Place(module, FLAT_LAYERS.get(relative, "application"))
    return Place(module, "unclassified")


def allowed(source: Place, target: Place) -> str | None:
    """None when `source` may import `target`, else the broken rule."""
    if source.module is None:
        return None
    if source.module == KERNEL:
        return None if target.module == KERNEL else "kernel imports another module"
    if target.module == KERNEL:
        return None
    if target.module is None:
        return f"{source.layer} imports the composition root"
    if source.module in MODULES and target.module in MODULES[MODULES.index(source.module) + 1:]:
        return f"{source.module} imports {target.module}"
    if source.module != target.module and target.layer == "infrastructure":
        return "imports the infrastructure of another module"
    if LAYERS.index(target.layer) > LAYERS.index(source.layer):
        return f"{source.layer} imports {target.layer}"
    return None


def _absolute(node: ast.ImportFrom, package: list[str]) -> str:
    base = package[: len(package) - (node.level - 1)] if node.level else []
    return ".".join([*base, *([node.module] if node.module else [])])


def _module_file(name: str, root: Path) -> str | None:
    """Package-relative file of exactly the dotted module `name`."""
    parts = name.split(".")
    if parts[0] != "agentengine":
        return None
    base = root.joinpath(*parts[1:])
    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
        if len(parts) > 1 and candidate.is_file():
            return candidate.relative_to(root).as_posix()
    return "__init__.py" if len(parts) == 1 and (root / "__init__.py").is_file() else None


def _file_of(name: str, root: Path) -> str | None:
    """Package-relative file defining the dotted module `name`, or its longest prefix."""
    parts = name.split(".")
    for end in range(len(parts), 0, -1):
        found = _module_file(".".join(parts[:end]), root)
        if found is not None:
            return found
    return None


def _imports(path: Path, root: Path) -> list[tuple[str, str | None]]:
    """(absolute module, imported name or None) for each imported module or name of a file.

    `from package import submodule` imports the submodule, not the package.
    """
    package = ["agentengine", *path.relative_to(root).parts[:-1]]
    found: list[tuple[str, str | None]] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found.extend((alias.name, None) for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module != "__future__":
            module = _absolute(node, package)
            for alias in node.names:
                submodule = f"{module}.{alias.name}"
                if _module_file(submodule, root) is not None:
                    found.append((submodule, None))
                else:
                    found.append((module, alias.name))
    return found


def violations(package: Path = PACKAGE) -> set[str]:
    found: set[str] = set()
    for path in sorted(package.rglob("*.py")):
        relative = path.relative_to(package).as_posix()
        source = place(relative)
        if source.layer == "unclassified":
            found.add(f"{relative}: file has no layer")
            continue
        for module, name in _imports(path, package):
            top = module.split(".")[0]
            if top in TECHNICAL and source.layer in ("domain", "application"):
                found.add(f"{relative}: technical import {top} in {source.layer}")
            if source.layer == "domain" and top not in DOMAIN_LIBRARIES and top not in sys.stdlib_module_names:
                found.add(f"{relative}: third-party import {top} in domain")
            target_file = _file_of(module, package)
            if target_file is None or target_file == relative:
                continue
            target = place(target_file)
            rule = allowed(source, target)
            if rule is not None:
                found.add(f"{relative} -> {target_file}: {rule}")
            if name is not None and name.startswith("_") and not name.startswith("__"):
                found.add(f"{relative} -> {target_file}: private name {name}")
    return found


def test_imports_follow_the_onion_rules() -> None:
    found = violations()
    new = sorted(found - KNOWN_VIOLATIONS)
    fixed = sorted(KNOWN_VIOLATIONS - found)
    assert not new, "new architecture violations:\n" + "\n".join(new)
    assert not fixed, "violations fixed: remove them from KNOWN_VIOLATIONS:\n" + "\n".join(fixed)


def test_every_flat_layer_entry_exists() -> None:
    missing = [name for name in FLAT_LAYERS if not (PACKAGE / name).is_file()]
    assert missing == []


@pytest.mark.parametrize(("source", "target", "rule"), [
    (Place("agent", "domain"), Place("agent", "domain"), None),
    (Place("agent", "application"), Place("agent", "domain"), None),
    (Place("agent", "infrastructure"), Place("agent", "application"), None),
    (Place("workflow", "domain"), Place("agent", "domain"), None),
    (Place("workflow", "application"), Place("agent", "application"), None),
    (Place("workflow", "infrastructure"), Place("agent", "domain"), None),
    (Place(None, "composition"), Place("agent", "infrastructure"), None),
    (Place("workflow", "infrastructure"), Place("kernel", "domain"), None),
    (Place("kernel", "domain"), Place("agent", "domain"), "kernel imports another module"),
    (Place("agent", "domain"), Place("agent", "application"), "domain imports application"),
    (Place("agent", "application"), Place("agent", "infrastructure"), "application imports infrastructure"),
    (Place("workflow", "domain"), Place("agent", "application"), "domain imports application"),
    (Place("workflow", "infrastructure"), Place("agent", "infrastructure"),
     "imports the infrastructure of another module"),
    (Place("agent", "domain"), Place("workflow", "domain"), "agent imports workflow"),
    (Place("improvement", "domain"), Place("workflow", "domain"), None),
    (Place("improvement", "application"), Place("workflow", "infrastructure"),
     "imports the infrastructure of another module"),
    (Place("workflow", "application"), Place("improvement", "domain"), "workflow imports improvement"),
    (Place("agent", "domain"), Place("improvement", "domain"), "agent imports improvement"),
    (Place("agent", "infrastructure"), Place(None, "composition"), "infrastructure imports the composition root"),
    (Place("kernel", "domain"), Place(None, "composition"), "kernel imports another module"),
])
def test_dependency_rule(source: Place, target: Place, rule: str | None) -> None:
    assert allowed(source, target) == rule


def test_unclassified_file_and_technical_import_are_reported(tmp_path: Path) -> None:
    root = tmp_path / "agentengine"
    (root / "agent" / "domain").mkdir(parents=True)
    (root / "agent" / "domain" / "model.py").write_text("import sqlite3\nfrom ..infrastructure import x\n")
    (root / "agent" / "infrastructure").mkdir()
    (root / "agent" / "infrastructure" / "__init__.py").write_text("x = 1\n")
    (root / "agent" / "stray.py").write_text("y = 2\n")
    found = violations(root)
    assert "agent/domain/model.py: technical import sqlite3 in domain" in found
    assert "agent/domain/model.py -> agent/infrastructure/__init__.py: domain imports infrastructure" in found
    assert "agent/stray.py: file has no layer" in found


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    root = tmp_path / "agentengine"
    for name, text in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text)
    return root


def test_from_package_import_submodule_targets_the_submodule(tmp_path: Path) -> None:
    root = _tree(tmp_path, {
        "agent/__init__.py": "",
        "agent/application/__init__.py": "",
        "agent/application/use.py": "from agentengine.agent import infrastructure\nfrom ..infrastructure import podman\n",
        "agent/infrastructure/__init__.py": "",
        "agent/infrastructure/podman.py": "x = 1\n",
    })
    assert violations(root) == {
        "agent/application/use.py -> agent/infrastructure/__init__.py: application imports infrastructure",
        "agent/application/use.py -> agent/infrastructure/podman.py: application imports infrastructure",
    }


def test_imports_of_the_package_root_are_resolved(tmp_path: Path) -> None:
    root = _tree(tmp_path, {
        "__init__.py": "from .kernel.models import StrictModel\n",
        "kernel/__init__.py": "",
        "kernel/models.py": "from agentengine import WorkflowAgentEngine\nfrom .. import Other\n",
    })
    assert violations(root) == {"kernel/models.py -> __init__.py: kernel imports another module"}


def test_domain_imports_only_pydantic_and_the_standard_library(tmp_path: Path) -> None:
    root = _tree(tmp_path, {
        "kernel/__init__.py": "",
        "kernel/ids.py": "import httpx\n",
        "agent/__init__.py": "",
        "agent/domain/__init__.py": "",
        "agent/domain/model.py": "import json\nfrom pydantic import BaseModel\nimport yaml\n",
        "agent/infrastructure/__init__.py": "",
        "agent/infrastructure/client.py": "import httpx\n",
    })
    assert violations(root) == {
        "kernel/ids.py: third-party import httpx in domain",
        "agent/domain/model.py: third-party import yaml in domain",
    }
