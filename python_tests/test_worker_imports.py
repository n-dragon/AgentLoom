"""The attempt worker loads only the agent module: no workflow, no SQLite, no host composition."""
from __future__ import annotations

import subprocess
import sys

import pytest

ALLOWED = ("agentengine.agent.", "agentengine.kernel.")
# Inside `agent`, only the host side is forbidden: the runner and the backends that start instances.
HOST_SIDE = ("agentengine.agent.application.execution", "agentengine.agent.infrastructure.backends")


def _fresh(code: str) -> str:
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout.strip()


@pytest.mark.parametrize("entry", ["agentengine.agent.infrastructure.worker", "agentengine.agent.infrastructure.bootstrap"])
def test_attempt_entry_points_load_only_the_agent_module(entry: str) -> None:
    loaded = _fresh(
        f"import sys, {entry}\n"
        "print('\\n'.join(sorted(m for m in sys.modules if m.startswith('agentengine') or m == 'sqlite3')))"
    ).splitlines()
    outside = [
        name for name in loaded
        if name not in ("agentengine", "agentengine.agent", "agentengine.kernel")
        and (not name.startswith(ALLOWED) or name in HOST_SIDE)
    ]
    assert entry in loaded
    assert outside == []


def test_public_names_load_on_first_access_in_a_fresh_interpreter() -> None:
    out = _fresh(
        "import sys, agentengine\n"
        "listed = set(dir(agentengine)) >= set(agentengine.__all__)\n"
        "lazy = 'agentengine.workflow' not in sys.modules\n"
        "from agentengine import WorkflowAgentEngine, StrictModel\n"
        "loaded = all(getattr(agentengine, n) is not None for n in agentengine.__all__)\n"
        "try:\n"
        "    agentengine.missing_name\n"
        "    missing = False\n"
        "except AttributeError:\n"
        "    missing = True\n"
        "print(listed, lazy, loaded, missing)\n"
    )
    assert out == "True True True True"


def test_running_the_worker_entry_point_loads_no_orchestrator_module() -> None:
    """`python -m` path: `main()` itself runs (refused request), not only the module import."""
    out = _fresh(
        "import runpy, sys\n"
        "sys.argv = ['worker', '{}']\n"
        "try:\n"
        "    runpy.run_module('agentengine.agent.infrastructure.worker', run_name='__main__')\n"
        "except SystemExit as stop:\n"
        "    code = stop.code\n"
        "bad = [m for m in sys.modules if m.startswith(('agentengine.workflow', 'agentengine.engine', 'agentengine.cli', "
        "'agentengine._exports')) or m == 'sqlite3']\n"
        "print(code, bad)\n"
    )
    assert out == "1 []"
