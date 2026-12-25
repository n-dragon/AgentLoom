"""HTTP contract of the assistant instance: the one of `ui/server/instances.py`, plus `POST /runs`.

- `POST /runs` with `Authorization: Bearer <token>` and a `Question`: `202 {"submission"}`.
- `GET /runs/<submission>.json`: `{"status", "reason", "createdAt", "input", "result", "steps"}`.
- `GET /runs-report.json`, `GET /health`.
"""
from __future__ import annotations

import asyncio
import hmac
import json
import re
from http.server import BaseHTTPRequestHandler
from typing import Any

from pydantic import ValidationError

from agentengine import DurableSteps, WorkflowAgentEngine, build_workflow_runs_report

from .contracts import Question
from .workflow import WORKFLOW_ID

BODY_LIMIT = 262_144
RUN = re.compile(r"/runs/([0-9a-f-]{36})\.json")
Json = dict[str, Any]


class AssistantApp:
    def __init__(self, engine: WorkflowAgentEngine, token: str):
        if len(token) < 16:
            raise ValueError("the token needs at least 16 characters")
        self._engine, self._token = engine, token

    async def handle(self, method: str, path: str, authorization: str, body: bytes) -> tuple[int, Json]:
        if method == "POST" and path == "/runs":
            if not hmac.compare_digest(authorization.encode(), f"Bearer {self._token}".encode()):
                return 401, {"error": "wrong token"}
            return await self._submit(body)
        if method != "GET":
            return 405, {"error": "method not allowed"}
        if path == "/health":
            return 200, {"state": "running"}
        if path == "/runs-report.json":
            return 200, build_workflow_runs_report(self._engine.ledger, limit=100).as_json_data()
        found = RUN.fullmatch(path)
        run = self._run(found[1]) if found else None
        return (404, {"error": "not found"}) if run is None else (200, run)

    async def _submit(self, body: bytes) -> tuple[int, Json]:
        try:
            question = Question.model_validate_json(body)
        except ValidationError as error:
            first = error.errors(include_url=False, include_context=False, include_input=False)[0]
            return 400, {"error": f"invalid question at /{'/'.join(map(str, first['loc']))}: {first['type']}"}
        if question.messages[-1].role != "user":
            return 400, {"error": "the last message must come from the user"}
        return 202, {"submission": await self._engine.submit_workflow(WORKFLOW_ID, question.model_dump(mode="json"))}

    def _run(self, submission: str) -> Json | None:
        ledger = self._engine.ledger
        found = ledger.get_submission(WORKFLOW_ID, submission)
        if found is None:
            return None
        body: Json = {"status": "pending", "reason": found.admission.failure_reason, "createdAt": found.created_at,
                      "input": found.input, "result": None, "steps": []}
        run_id = found.admission.workflow_run_id
        run = ledger.get_run(run_id) if run_id else None
        if run is None:
            return body | ({"status": "failed"} if found.admission.status in ("failed", "skipped") else {})
        steps = DurableSteps(ledger, run.id).snapshots()
        pinned = ledger.journal(run.id).pinned_version()
        return body | {
            "status": run.status, "result": json.loads(pinned[1]) if pinned and pinned[1] else None,
            "reason": next((step.failure_reason for step in reversed(steps) if step.failure_reason), None),
            "steps": [{"key": step.key, "attempts": [{"status": status} for status in step.attempts]} for step in steps],
        }


def make_handler(app: AssistantApp, loop: asyncio.AbstractEventLoop) -> type[BaseHTTPRequestHandler]:
    """Requests are served by threads, the engine stays on its own loop."""
    class Handler(BaseHTTPRequestHandler):
        server_version = "agentengine-assistant"
        sys_version = ""

        def _serve(self) -> None:
            length = int(self.headers.get("content-length") or 0)
            if not 0 <= length <= BODY_LIMIT:
                self.send_error(413)
                return
            try:
                status, body = asyncio.run_coroutine_threadsafe(app.handle(
                    self.command, self.path.partition("?")[0], self.headers.get("authorization", ""),
                    self.rfile.read(length)), loop).result(30)
            except Exception as error:  # one request must never stop the service
                print(json.dumps({"event": "http_error", "error": str(error)[:300]}), flush=True)
                status, body = 500, {"error": "internal error"}
            data = json.dumps(body, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = _serve
        do_POST = _serve

        def log_message(self, format: str, *args: object) -> None:
            """Requests are not logged."""

    return Handler
