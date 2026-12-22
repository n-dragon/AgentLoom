"""Python command-line entry point; trusted Python config, no DAG or triggers."""
from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

from .engine import WorkflowAgentEngine
from .workflow.infrastructure.cutover import CutoverError, preflight_legacy_cutover, read_legacy_runs
from .workflow.infrastructure.persistence import PYTHON_DATABASE_ID
from .workflow.infrastructure.reports import build_workflow_runs_report, render_workflow_runs_html

_USER_CONFIG_MODULE = "agentengine_user_config"


def _config_engine(path: Path) -> WorkflowAgentEngine:
    source = path.resolve(strict=True)
    spec = importlib.util.spec_from_file_location(_USER_CONFIG_MODULE, source)
    if spec is None or spec.loader is None:
        raise ValueError("workflow_config_invalid")
    module = importlib.util.module_from_spec(spec)
    previous = sys.modules.get(_USER_CONFIG_MODULE)
    sys.modules[_USER_CONFIG_MODULE] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        if previous is None:
            sys.modules.pop(_USER_CONFIG_MODULE, None)
        else:
            sys.modules[_USER_CONFIG_MODULE] = previous
        raise
    engine: object = getattr(module, "engine", None)
    if not isinstance(engine, WorkflowAgentEngine):
        factory = getattr(module, "create_engine", None)
        if callable(factory):
            engine = factory()
    if not isinstance(engine, WorkflowAgentEngine):
        raise ValueError("workflow_config_invalid")
    return engine


def _report(path: Path, *, limit: int) -> list[dict[str, object]]:
    if not 1 <= limit <= 500:
        raise ValueError("workflow_report_limit_invalid")
    if not path.is_file():
        raise ValueError("workflow_database_missing")
    # Read-only URI: never open a TS/Bun database for writes.
    database = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    database.row_factory = sqlite3.Row
    try:
        if database.execute("PRAGMA application_id").fetchone()[0] != PYTHON_DATABASE_ID:
            raise ValueError("workflow_python_database_required")
        rows = database.execute(
            "SELECT id,status,created_at,deadline_at FROM wf_runs "
            "ORDER BY created_at DESC,id DESC LIMIT ?", (limit,),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        database.close()


async def _run_once(
    engine: WorkflowAgentEngine, workflow_id: str, payload: object, *, timeout: float,
) -> dict[str, object]:
    await engine.start()
    try:
        submission_id = await engine.submit_workflow(workflow_id, payload)
        async with asyncio.timeout(timeout):
            while True:
                receipt = engine.ledger.get_submission(workflow_id, submission_id)
                if receipt is not None:
                    run_id = receipt.admission.workflow_run_id
                    if run_id:
                        run = engine.ledger.get_run(run_id)
                        if run is not None and run.status in (
                            "completed", "failed", "cancelled", "timed_out", "indeterminate",
                        ):
                            return {"workflowId": workflow_id, "submissionId": submission_id,
                                    "runId": run_id, "status": run.status}
                await asyncio.sleep(0.1)
    finally:
        await engine.stop()


async def _serve(engine: WorkflowAgentEngine) -> None:
    await engine.start()
    try:
        await asyncio.Event().wait()
    finally:
        await engine.stop()


def main() -> int:
    parser = argparse.ArgumentParser(prog="agentengine")
    subs = parser.add_subparsers(dest="command", required=True)
    start = subs.add_parser("start", help="start a trusted Python AgentEngine configuration")
    start.add_argument("config", type=Path)
    run = subs.add_parser("run-once", help="submit one workflow and wait for completion")
    run.add_argument("config", type=Path)
    run.add_argument("workflow")
    run.add_argument("--input", required=True, help="JSON payload")
    run.add_argument("--timeout", type=float, default=600)
    report = subs.add_parser("runs", help="read-only run status report")
    report.add_argument("database", type=Path)
    report.add_argument("--limit", type=int, default=50)
    detailed = subs.add_parser("runs-report", help="read-only workflow/steps report, no business payloads")
    detailed.add_argument("database", type=Path)
    detailed.add_argument("--limit", type=int, default=20)
    detailed.add_argument("--status", type=str, default=None)
    detailed.add_argument("--format", choices=("json", "html"), default="json")
    cutover = subs.add_parser("cutover-check", help="audit an offline checkpointed TS SQLite snapshot (read-only)")
    cutover.add_argument("legacy_snapshot", type=Path)
    cutover.add_argument("--python-target", type=Path, default=None)
    archive = subs.add_parser("legacy-runs", help="read historical TS run metadata from offline archive")
    archive.add_argument("legacy_snapshot", type=Path)
    archive.add_argument("--limit", type=int, default=50)
    args = parser.parse_args()
    try:
        if args.command == "runs":
            output: object = _report(args.database, limit=args.limit)
        elif args.command == "runs-report":
            full = build_workflow_runs_report(
                args.database, limit=args.limit, status=args.status,
            )
            if args.format == "html":
                print(render_workflow_runs_html(full))
                return 0
            output = full.as_json_data()
        elif args.command == "legacy-runs":
            history = read_legacy_runs(args.legacy_snapshot, limit=args.limit)
            from dataclasses import asdict
            output = [asdict(item) for item in history]
        elif args.command == "cutover-check":
            audit = preflight_legacy_cutover(args.legacy_snapshot, args.python_target)
            print(json.dumps(audit.as_json_data(), ensure_ascii=False, indent=2))
            return 3 if audit.state == "blocked" else 0
        elif args.command == "run-once":
            if not 0.1 <= args.timeout <= 86400:
                raise ValueError("workflow_timeout_invalid")
            payload = json.loads(args.input)
            output = asyncio.run(_run_once(
                _config_engine(args.config), args.workflow, payload,
                timeout=args.timeout,
            ))
        else:
            asyncio.run(_serve(_config_engine(args.config)))
            return 0
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0
    except CutoverError as error:
        print(str(error), file=sys.stderr)
        return 2
    except (ValueError, OSError, RuntimeError, TimeoutError):
        # No provider stderr, credentials, config traceback or raw payloads.
        print("AgentEngine command failed", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
