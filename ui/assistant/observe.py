"""What the assistant can read of the instances: text for a model, bounded, through their read-only HTTP contract."""
from __future__ import annotations

import ast
import json
import re
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from ui.server.instances import Instances

from .contracts import Finding, Lookup

RECENT_RUNS = 30
OVERVIEW_LIMIT, DETAIL_LIMIT, CODE_LIMIT = 9_000, 8_000, 12_000
Json = dict[str, Any]


def bounded(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit] + " […cut]"


def shorten(value: object, text: int = 600, items: int = 30) -> object:
    """The same JSON with long strings and lists cut, so that one field never hides the others."""
    if isinstance(value, str):
        return bounded(value, text)
    if isinstance(value, dict):
        return {str(key): shorten(item, text, items) for key, item in value.items() if item not in (None, "", [], {})}
    if isinstance(value, list):
        kept = [shorten(item, text, items) for item in value[:items]]
        return kept if len(value) <= items else [*kept, f"[…{len(value) - items} more]"]
    return value


UTC_TIME = re.compile(r"\b\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)")


def local_times(text: str, time_zone: str) -> str:
    """UTC times written in the developer's zone: a model converts them wrongly now and then. An unknown zone keeps UTC."""
    try:
        zone = ZoneInfo(time_zone)
    except (KeyError, ValueError, OSError):
        return text

    def local(found: re.Match[str]) -> str:
        try:
            return datetime.fromisoformat(found[0]).astimezone(zone).isoformat(timespec="seconds")
        except (ValueError, OverflowError):  # looks like a time, is not one
            return found[0]

    return UTC_TIME.sub(local, text)


def run_line(run: Json) -> str:
    usage = run.get("usage") or {}
    parts = [run.get("created_at"), run.get("instance"), run.get("workflow_id"), run.get("status"),
             run.get("failure_reason"), None if run.get("duration_ms") is None else f"{run['duration_ms'] // 1000} s",
             None if usage.get("cost_usd") is None else f"${usage['cost_usd']:.2f}",
             run.get("submission_id") and f"submission={run['submission_id']}"]
    return " | ".join(str(part) for part in parts if part)


def attempt_view(attempt: Json) -> Json:
    """Without the whole transcript: its last messages tell how the attempt ended."""
    observations = attempt.get("observations") or {}
    kept = {key: attempt.get(key) for key in ("status", "model", "code", "failure", "startedAt", "endedAt")}
    return {**kept, "last_messages": (observations.get("transcript") or [])[-4:]}


def code_view(source: str, name: str) -> str:
    """One top-level definition of a module or, without a name, its outline: a workflow module can exceed what the
    model may receive. A module that fits is given whole."""
    if len(source) <= CODE_LIMIT:
        return source
    lines, outline = source.splitlines(), []
    for node in ast.parse(source).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            start = min([node.lineno, *(decorator.lineno for decorator in node.decorator_list)])
            if node.name == name:
                return "\n".join(lines[start - 1:node.end_lineno])
            about = (ast.get_docstring(node) or "").split("\n")[0]
            outline.append(f"{lines[node.lineno - 1]}  # {(node.end_lineno or start) - start + 1} lines. {about}".rstrip())
    missing = [f"No top-level function or class named {name}."] if name else []
    return "\n".join([*missing, "Outline (the module is too long to be given whole):", *outline])


class Observer:
    """`Instances` is synchronous: call these methods from a thread."""

    def __init__(self, instances: Instances, now: Callable[[], datetime] = lambda: datetime.now(timezone.utc)):
        self._instances, self._now = instances, now

    def overview(self) -> Finding:
        report = self._instances.report()
        lines = [f"Read at {self._now().isoformat(timespec='seconds')}.", "Instances:"]
        for state in self._instances.states():
            facts = [state["state"], state["error"], state["last_at"] and f"last activity {state['last_at']}",
                     state["last_outcome"], *state["details"], *(line["text"] for line in state["result"][:5])]
            lines.append(bounded(f"- {state['name']}: " + " · ".join(str(fact) for fact in facts if fact), 700))
        lines += [f"- {name}: runs could not be read ({error})" for name, error in report["errors"].items()]
        runs = report["runs"]
        lines += [f"Latest {min(len(runs), RECENT_RUNS)} runs of {len(runs)} known, all instances, newest first:",
                  *map(run_line, runs[:RECENT_RUNS])]
        return Finding(title="overview", text=bounded("\n".join(lines), OVERVIEW_LIMIT))

    def look_up(self, lookup: Lookup) -> Finding:
        code = None if lookup.code is None else f"code {lookup.code}".strip()
        title = " ".join(filter(None, (lookup.instance, lookup.submission, code)))
        if lookup.instance not in self._instances.urls:
            return Finding(title=title, text="Unknown instance.")
        try:
            if lookup.code is not None:
                return Finding(title=title, text=bounded(self._code(lookup), CODE_LIMIT))
            text = self._run(lookup.instance, lookup.submission) if lookup.submission else self._instance(lookup.instance)
        except Exception as error:  # an unreadable instance is an answer, not a failed run
            text = f"Could not be read: {str(error)[:200] or type(error).__name__}"
        return Finding(title=title, text=bounded(text, DETAIL_LIMIT))

    def _instance(self, name: str) -> str:
        only = Instances({name: self._instances.urls[name]}, self._instances.fetch)
        report = only.report()
        written = [shorten(item, 400, 10) for item in only.reports()]
        return "\n".join([
            *(["Report written by the instance: " + json.dumps(written, ensure_ascii=False)[:6_000]] if written else []),
            *(f"Runs could not be read: {error}" for error in report["errors"].values()),
            "Runs, newest first:", *map(run_line, report["runs"][:60])])

    def _code(self, lookup: Lookup) -> str:
        if not lookup.submission:
            return "Name a run of the workflow to read its code."
        source = self._instances.run(lookup.instance, lookup.submission).get("source") or {}
        if not source.get("text"):
            return "This instance does not give the code of its workflows."
        return f"Module {source.get('file')}, as deployed now:\n{code_view(source['text'], lookup.code or '')}"

    def _run(self, name: str, submission: str) -> str:
        run = self._instances.run(name, submission)
        steps = [{**{key: step.get(key) for key in ("key", "kind", "status", "failure", "output")},
                  "attempts": [attempt_view(attempt) for attempt in step.get("attempts") or []]} for step in run.get("steps") or []]
        head = {key: run.get(key) for key in ("workflow", "status", "reason", "createdAt", "at", "result", "input")}
        # Steps last first: a run usually stops at the step that explains it.
        return json.dumps(shorten({**head, "steps_last_first": steps[::-1]}), ensure_ascii=False)
