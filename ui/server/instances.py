"""Reads the HTTP contract of each instance and merges the answers for the console.

- `GET /runs-report.json`: `agentengine runs-report` JSON of the instance.
- `GET /runs.json`: `{"runs": [{"createdAt" | "at", "result"}]}`, most recent first.
- `GET /runs/<submission>.json`: `{"createdAt" | "at", "input", "result", "source": {"file", "text"}, "steps": [{"key",
  "output", "attempts": [{"id", "status", "model", "fallback", "code", "startedAt", "endedAt", "failure", "observations",
  "observationsError"}]}]}`, where `observations` is an `AttemptObservations`. Everything except `key` is optional.
- `GET /report.json`, optional (404: none): `{"title", "at", "summary", "sections": [{"title", "note", "items": [{"text",
  "detail", "url", "tone"}]}]}`, a report written by the instance and displayed as is.
- `GET /health`: free-form state; the fields read are listed in `_state`.

One unreachable or malformed instance never hides the others.
"""
from __future__ import annotations

import json
import re
import urllib.error
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")
REPORT_LIMIT = 500  # bound of the runs-report contract
Json = dict[str, Any]


def parse_instances(raw: str) -> dict[str, str]:
    """`name=url,…` to `{name: url}`."""
    found: dict[str, str] = {}
    for item in filter(None, (part.strip() for part in raw.split(","))):
        name, _, url = (part.strip() for part in item.partition("="))
        if not NAME.fullmatch(name) or not url.startswith(("http://", "https://")) or name in found:
            raise ValueError(f"invalid instance: {item!r}")
        found[name] = url.rstrip("/")
    if not found:
        raise ValueError("no instance configured")
    return found


def http_json(url: str, timeout: float = 6.0) -> Any:
    request = urllib.request.Request(url, headers={"accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read(8_000_000))


class Instances:
    def __init__(self, urls: dict[str, str], fetch: Callable[[str], Any] = http_json):
        self.urls = urls
        self.fetch = fetch

    def _each(self, path: str, error_body: bool = False, optional: bool = False) -> tuple[dict[str, Json], dict[str, str]]:
        """JSON objects and errors by instance. `error_body`: an HTTP error that carries a JSON object is an
        answer (`/health` returns 503 with its state when stale). `optional`: a 404 is neither."""
        def one(name: str) -> Json | str | None:
            try:
                try:
                    body = self.fetch(self.urls[name] + path)
                except urllib.error.HTTPError as error:
                    if optional and error.code == 404:
                        return None
                    if not error_body or error.fp is None:
                        raise
                    body = json.loads(error.read())
                return body if isinstance(body, dict) else "unexpected answer"
            except Exception as error:  # whatever one instance answers, the others stay visible
                return str(error)[:200] or type(error).__name__

        with ThreadPoolExecutor(max_workers=len(self.urls)) as pool:
            answers = dict(zip(self.urls, pool.map(one, self.urls)))
        return ({name: body for name, body in answers.items() if isinstance(body, dict)},
                {name: error for name, error in answers.items() if isinstance(error, str)})

    def report(self) -> Json:
        """One runs-report for all instances, most recent first. Each run also carries its `instance`; `errors`
        names the instances whose report is missing."""
        reports, errors = self._each("/runs-report.json")
        runs: list[Json] = []
        for name, report in reports.items():
            listed = report.get("runs")
            if isinstance(listed, list) and all(isinstance(run, dict) for run in listed):
                runs.extend({**run, "instance": name} for run in listed)
            else:
                errors[name] = "unexpected answer"
        runs.sort(key=lambda run: str(run.get("created_at")), reverse=True)
        # shortcut: older runs beyond the contract's bound are dropped; page per instance past 5 x 100 runs.
        return {"limit": REPORT_LIMIT, "status": None, "runs": runs[:REPORT_LIMIT], "errors": errors}

    def reports(self) -> list[Json]:
        """Reports written by the instances themselves; an unreadable one is listed with its `error`."""
        found, errors = self._each("/report.json", optional=True)
        return [{**found[name], "instance": name, "error": None} if name in found
                else {"instance": name, "error": errors[name]} for name in self.urls if name in found or name in errors]

    def states(self) -> list[Json]:
        """State and latest non-empty result of every instance, in configuration order."""
        with ThreadPoolExecutor(max_workers=2) as pool:
            health = pool.submit(self._each, "/health", True)
            listings, _ = pool.submit(self._each, "/runs.json").result()
            healths, errors = health.result()
        states: list[Json] = []
        for name in self.urls:
            try:
                state = _state(healths[name]) if name in healths else _unreadable("unreachable", errors[name])
            except Exception as error:
                state = _unreadable("invalid", str(error)[:200])
            try:
                latest = _latest_result(listings.get(name, {}))
            except Exception:
                latest = {"result_at": None, "result": []}
            states.append({"name": name, **state, **latest})
        return states

    def run(self, instance: str, submission: str) -> Json:
        body = self.fetch(f"{self.urls[instance]}/runs/{submission}.json")
        if not isinstance(body, dict):
            raise ValueError("unexpected answer")
        return body


def _unreadable(state: str, error: str) -> Json:
    return {"state": state, "error": error, "last_at": None, "last_outcome": None, "details": []}


def _state(health: Json) -> Json:
    """Reads, when present: paused, state or status, lastTick {at, outcome} or lastCompleted {finished_at},
    primary, kinds, limits, missing."""
    tick, done = health.get("lastTick"), health.get("lastCompleted")
    last_at = last_outcome = None
    if isinstance(tick, dict):
        last_at, last_outcome = tick.get("at"), tick.get("outcome")
    elif isinstance(done, dict) and isinstance(done.get("finished_at"), (int, float)):
        last_at = datetime.fromtimestamp(done["finished_at"], timezone.utc).isoformat()
    details = []
    if health.get("primary"):
        details.append(f"engine {health['primary']}")
    if isinstance(health.get("kinds"), list):
        details.append(", ".join(map(str, health["kinds"])))
    if isinstance(health.get("limits"), dict):
        details.append("limits " + ", ".join(f"{key} {value}" for key, value in health["limits"].items()))
    if health.get("missing"):
        details.append("missing secrets " + ", ".join(map(str, health["missing"])))
    return {"state": "paused" if health.get("paused") else str(health.get("state") or health.get("status") or "unknown"),
            "error": None, "last_at": None if last_at is None else str(last_at),
            "last_outcome": None if last_outcome is None else str(last_outcome), "details": details}


def result_lines(result: object) -> list[Json]:
    """Readable `{text, url}` lines of a workflow output; empty when the run produced nothing.

    A result with `actions: [{repo, kind, ref, status, detail?, url?}]` (and optional `scanFailed`) gives one line
    per action. A flat object gives one line of its fields, anything else its truncated JSON."""
    if result in (None, "", [], {}):
        return []
    if isinstance(result, dict) and isinstance(result.get("actions"), list):
        lines: list[Json] = []
        for action in filter(lambda item: isinstance(item, dict), result["actions"]):
            text = (f"{str(action.get('repo', '')).rsplit('/', 1)[-1]} {action.get('kind', '')} "
                    f"#{action.get('ref', '')}: {action.get('status', '')}")
            if action.get("detail"):
                text += f" ({action['detail']})"
            url = action.get("url")
            lines.append({"text": text, "url": url if isinstance(url, str) and url.startswith("https://") else None})
        if failed := result.get("scanFailed"):
            names = failed if isinstance(failed, list) else [failed]
            lines.append({"text": "scan failed: " + ", ".join(map(str, names)), "url": None})
        return lines
    if isinstance(result, dict) and all(value is None or isinstance(value, (str, int, float)) for value in result.values()):
        text = " · ".join(f"{key} {value}" for key, value in result.items() if value is not None)
        return [{"text": text, "url": None}] if text else []
    return [{"text": json.dumps(result, ensure_ascii=False)[:300], "url": None}]


def _latest_result(listing: Json) -> Json:
    for run in listing.get("runs", []):
        if lines := result_lines(run.get("result")):
            return {"result_at": run.get("createdAt") or run.get("at"), "result": lines}
    return {"result_at": None, "result": []}
