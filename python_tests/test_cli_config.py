"""Trusted CLI config loading (`_config_engine`)."""

from __future__ import annotations

import sys
import types
from pathlib import Path

import pytest

from agentengine.cli import _USER_CONFIG_MODULE, _config_engine
from agentengine.engine import WorkflowAgentEngine

_BACKEND = '''
class _NoopBackend:
    async def start(self, request):
        raise AssertionError("unused")
    async def get_status(self, attempt_id):
        raise AssertionError("unused")
    async def get_result(self, attempt_id):
        return None
    async def get_observations(self, attempt_id):
        return None
    async def stop(self, attempt_id, mode):
        pass
    async def cleanup(self, attempt_id):
        pass
'''


def _write_deferred_config(path: Path, storage: Path) -> None:
    path.write_text(
        f'''from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from agentengine.engine import EngineRuntimeConfig, WorkflowAgentEngine

{_BACKEND}

@dataclass
class _DeferredMarker:
    flags: ClassVar[tuple[str, ...]] = ("deferred",)
    label: str = "ok"


def create_engine() -> WorkflowAgentEngine:
    _ = _DeferredMarker()
    return WorkflowAgentEngine(
        EngineRuntimeConfig(
            storage_path=Path({str(storage)!r}),
            max_active_attempts=1,
            poll_interval_s=0.01,
        ),
        _NoopBackend(),
    )
''',
        encoding="utf-8",
    )


def test_config_loads_dataclass_with_deferred_annotations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    storage = tmp_path / "cfg.sqlite"
    cfg = tmp_path / "user_config.py"
    _write_deferred_config(cfg, storage)
    monkeypatch.delitem(sys.modules, _USER_CONFIG_MODULE, raising=False)
    engine = _config_engine(cfg)
    assert isinstance(engine, WorkflowAgentEngine)
    assert _USER_CONFIG_MODULE in sys.modules


def test_config_exec_failure_clears_new_sys_modules_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = tmp_path / "bad_config.py"
    cfg.write_text('raise RuntimeError("config_broken")\n', encoding="utf-8")
    monkeypatch.delitem(sys.modules, _USER_CONFIG_MODULE, raising=False)
    with pytest.raises(RuntimeError, match="config_broken"):
        _config_engine(cfg)
    assert _USER_CONFIG_MODULE not in sys.modules


def test_config_exec_failure_restores_existing_sys_modules_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = tmp_path / "bad_config.py"
    cfg.write_text('raise RuntimeError("config_broken")\n', encoding="utf-8")
    sentinel = types.ModuleType(_USER_CONFIG_MODULE)
    sentinel.preserved = "before"  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, _USER_CONFIG_MODULE, sentinel)
    with pytest.raises(RuntimeError, match="config_broken"):
        _config_engine(cfg)
    assert sys.modules[_USER_CONFIG_MODULE] is sentinel
    assert sentinel.preserved == "before"