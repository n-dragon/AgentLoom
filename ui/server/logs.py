"""Logs of one run. `LogSource` is the port; Loki is the adapter provided here."""
from __future__ import annotations

import urllib.parse
from collections.abc import Callable
from datetime import datetime, timezone
from string import Template
from typing import Any, Protocol

from .instances import http_json

LOG_LIMIT = 2000


class LogSource(Protocol):
    def sections(self, instance: str, attempts: list[str], start: datetime, end: datetime) -> list[dict[str, Any]]:
        """`{title, lines, truncated, error}` sections. `instance` and `attempts` (UUIDs) are already validated."""
        ...


class LokiLogs:
    """LogQL templates come from the deployment, which knows its namespaces and labels: `$instance` in
    `app_query`, `$attempts` (`id|id|…`) in `attempts_query`. An empty template disables its section."""

    def __init__(self, url: str, app_query: str, attempts_query: str, fetch: Callable[[str], Any] = http_json):
        self._url = url.rstrip("/")
        self._app, self._attempts = app_query, attempts_query
        self._fetch = fetch

    def sections(self, instance: str, attempts: list[str], start: datetime, end: datetime) -> list[dict[str, Any]]:
        queries = []
        if self._app:
            queries.append(("Application logs during the run", Template(self._app).substitute(instance=instance)))
        if self._attempts and attempts:
            queries.append(("Attempt logs", Template(self._attempts).substitute(attempts="|".join(attempts))))
        return [self._section(title, query, start, end) for title, query in queries]

    def _section(self, title: str, query: str, start: datetime, end: datetime) -> dict[str, Any]:
        params = urllib.parse.urlencode({
            "query": query, "start": int(start.timestamp() * 1e9), "end": int(end.timestamp() * 1e9),
            "limit": LOG_LIMIT, "direction": "forward"})
        try:
            data = self._fetch(f"{self._url}/loki/api/v1/query_range?{params}")
            found = sorted(((int(at), stream.get("stream", {}), text) for stream in data["data"]["result"]
                            for at, text in stream["values"]), key=lambda line: line[0])
            return {"title": title, "lines": [_line(*line) for line in found],
                    "truncated": len(found) >= LOG_LIMIT, "error": None}
        except Exception as error:  # missing logs never hide the run itself
            return {"title": title, "lines": [], "truncated": False, "error": str(error)[:200] or type(error).__name__}


def _line(at: int, labels: dict[str, str], text: str) -> str:
    origin = f"[{labels['pod'][-8:]}/{labels.get('container', '')}] " if "pod" in labels else ""
    return f"{datetime.fromtimestamp(at / 1e9, timezone.utc):%H:%M:%S} {origin}{text.rstrip()}"
