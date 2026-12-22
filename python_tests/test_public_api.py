"""Public API snapshot (ARCHITECTURE.md rule 7: evolution by extension only)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOT = ROOT / "specs" / "public-api.txt"


def _tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("public_api", ROOT / "tools" / "public_api.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules["public_api"] = module
    spec.loader.exec_module(module)
    return module


def test_snapshot_matches_code() -> None:
    tool = _tool()
    assert SNAPSHOT.read_text(encoding="utf-8") == tool.render(), (
        "specs/public-api.txt is out of date: run `python tools/public_api.py --write specs/public-api.txt`"
    )


def test_extension_is_accepted() -> None:
    tool = _tool()
    base = ["class A(object)", "field A.x: int required", "function f -> int",
            "param f(a) [pos0|kw]: int required"]
    head = base + ["field A.y: int = 0", "param f(b) [kw]: str = 'x'",
                   "class B(object)", "field B.z: int required"]
    assert tool.breaking_changes(base, head) == []


def test_removal_or_modification_is_a_break() -> None:
    tool = _tool()
    base = ["class A(object)", "field A.x: int = 0", "function f -> int", "param f(a) [pos0|kw]: int required"]
    assert tool.breaking_changes(base, ["class A(object)", "function f -> int",
                                        "param f(a) [pos0|kw]: int required"])  # field removed
    assert tool.breaking_changes(base, ["class A(object)", "field A.x: int = 1", "function f -> int",
                                        "param f(a) [pos0|kw]: int required"])  # default changed
    assert tool.breaking_changes(base, ["class A(object)", "field A.x: int = 0", "function f -> str",
                                        "param f(a) [pos0|kw]: int required"])  # return type changed


def test_new_required_element_or_protocol_method_is_a_break() -> None:
    tool = _tool()
    base = ["class A(object)", "field A.x: int = 0", "protocol P(Protocol)", "method P.run -> None",
            "function f -> int"]
    assert tool.breaking_changes(base, base + ["field A.y: int required"])
    assert tool.breaking_changes(base, base + ["param f(b) [kw]: int required"])
    assert tool.breaking_changes(base, base + ["method P.stop -> None"])


def test_module_layers_are_not_part_of_the_api() -> None:
    # Moving a class between layers must not look like an API change.
    tool = _tool()
    from agentengine.agent.domain.environment import AgentResources, EnvironmentFile
    from agentengine.kernel.models import StrictModel

    assert tool._ann(tuple[EnvironmentFile, ...]) == "tuple[agentengine.environment.EnvironmentFile, ...]"
    assert tool._ann(AgentResources | None) == "agentengine.environment.AgentResources | None"
    assert tool._ann(list[StrictModel]) == "list[StrictModel]"
