"""Routes of the console host. Except the login, every route needs a session. Writes: secrets, and
questions to the configuration assistant."""
from __future__ import annotations

import html
import json
import re
import urllib.error
import urllib.parse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any, NamedTuple

from .assistant import Assistant
from .auth import SESSION_TTL, Auth
from .instances import Instances, result_lines
from .logs import LogSource
from .secret_store import NAME, SecretStore, checked_value

COOKIE = "console_session"
UUID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
RUN = re.compile(r"/api/runs/([a-z0-9-]+)/([0-9a-f-]{36})")
SECRET = re.compile(rf"/api/secrets/([a-z0-9-]+)/({NAME.pattern})")
QUESTION = re.compile(r"/api/assistant/([0-9a-f-]{36})")
BODY_LIMIT = 262_144  # a workspace and its conversation; also above a secret at its own limit, once JSON-escaped
TYPES = {".html": "text/html", ".css": "text/css", ".mjs": "text/javascript"}
_CSP = "default-src 'none'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; "
CONSOLE_CSP = _CSP + "script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'none'"
LOGIN_CSP = _CSP + "style-src 'unsafe-inline'; form-action 'self'"
SECURITY_HEADERS = {"x-content-type-options": "nosniff", "referrer-policy": "no-referrer", "cache-control": "no-store",
                    "content-security-policy": CONSOLE_CSP}
LOGIN = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Sign in · AgentEngine</title><style>
:root{color-scheme:light dark;font:14px/1.45 system-ui,sans-serif}form{max-width:320px;margin:15vh auto;padding:0 16px}
input,button{box-sizing:border-box;width:100%;padding:8px;font:inherit;margin:4px 0 12px}
button{border:0;border-radius:6px;background:#1b5fc4;color:#fff;cursor:pointer}
[role=alert]{color:light-dark(#a92436,#ff9ba5)}</style></head><body><form method="post" action="/login">
<h1>AgentEngine</h1><!--error--><label for="code">Access code</label>
<input id="code" type="password" name="code" autofocus required autocomplete="current-password">
<button type="submit">Sign in</button></form></body></html>"""


class Response(NamedTuple):
    status: int
    headers: dict[str, str]
    body: str = ""


def log(event: str, **fields: object) -> None:
    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    print(json.dumps({"ts": now, "event": event, **fields}, ensure_ascii=False, default=str), flush=True)


def load_client(folder: Path) -> dict[str, tuple[str, str]]:
    """Name to (type, content), read once at startup: no path from a request ever reaches the disk.
    The adapter of this host replaces the in-memory one."""
    files = {file.name: file for file in folder.iterdir()
             if file.suffix in TYPES and not file.name.endswith(".test.mjs")}
    files["host-adapter.mjs"] = Path(__file__).with_name("host-adapter.mjs")
    if "index.html" not in files:
        raise ValueError(f"no console client in {folder}")
    return {name: (TYPES[file.suffix] + "; charset=utf-8", file.read_text(encoding="utf-8"))
            for name, file in files.items()}


def _json(body: object, status: int = 200) -> Response:
    return Response(status, {"content-type": "application/json"}, json.dumps(body, ensure_ascii=False))


def _login(status: int = 200, error: str = "") -> Response:
    alert = f'<p role="alert">{html.escape(error)}</p>' if error else ""
    return Response(status, {"content-type": "text/html; charset=utf-8", "content-security-policy": LOGIN_CSP},
                    LOGIN.replace("<!--error-->", alert))


def cookie_value(header: str, name: str) -> str | None:
    for part in header.split(";"):
        key, _, value = part.strip().partition("=")
        if key == name:
            return value
    return None


def _time(raw: object) -> datetime | None:
    try:
        value = datetime.fromisoformat(str(raw))
    except ValueError:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def log_window(run: dict[str, Any], ended_at: str | None, now: datetime) -> tuple[datetime, datetime]:
    """The run with 30 s of margin on both sides, at most 3 h. Without an end, the run is still going."""
    margin = timedelta(seconds=30)
    start = _time(run.get("createdAt") or run.get("at")) or now - timedelta(hours=1)
    end = min(_time(ended_at) or now, start + timedelta(hours=3))
    return start - margin, max(end, start) + margin


class App:
    def __init__(self, instances: Instances, auth: Auth, client: dict[str, tuple[str, str]],
                 logs: LogSource | None = None, secure_cookie: bool = True, secrets: SecretStore | None = None,
                 assistant: Assistant | None = None):
        self._instances, self._auth, self._client, self._logs = instances, auth, client, logs
        self._secrets, self._assistant = secrets, assistant
        self._cookie_flags = "; Path=/; HttpOnly; SameSite=Strict" + ("; Secure" if secure_cookie else "")

    def handle(self, method: str, target: str, headers: dict[str, str], body: bytes, peer: str) -> Response:
        url = urllib.parse.urlsplit(target)
        if url.path == "/healthz":
            return _json({"ok": True})
        if url.path == "/login" and method == "POST":
            return self._sign_in(headers, body, peer)
        if method == "GET" and url.path == "/login":
            return _login()
        if not self._auth.valid(cookie_value(headers.get("cookie", ""), COOKIE)):
            if url.path.startswith("/api/"):
                return _json({"error": "session expired"}, 401)
            return Response(303, {"location": "/login"})
        secret = SECRET.fullmatch(url.path)
        if method in ("PUT", "DELETE") and secret and self._secrets and secret[1] in self._secrets.targets:
            return self._write_secret(self._secrets, method, secret[1], secret[2], body)
        if method == "POST" and url.path == "/api/assistant" and self._assistant:
            return self._ask(self._assistant, body)
        if method != "GET":
            return _json({"error": "method not allowed"}, 405)
        if url.path == "/api/assistant":
            return _json({"ready": self._assistant is not None})
        question = QUESTION.fullmatch(url.path)
        if question and self._assistant and UUID.fullmatch(question[1]):
            return self._answer(self._assistant, question[1])
        if url.path == "/api/secrets":
            return self._secret_names()
        if url.path == "/logout":
            return Response(303, {"location": "/login", "set-cookie": f"{COOKIE}={self._cookie_flags}; Max-Age=0"})
        if url.path == "/api/runs-report":
            report = self._instances.report()
            if report["errors"]:
                log("report_partial", errors=report["errors"])
            return _json(report)
        if url.path == "/api/reports":
            return _json(self._instances.reports())
        if url.path == "/api/instances":
            return _json(self._instances.states())
        match = RUN.fullmatch(url.path)
        if match and match[1] in self._instances.urls and UUID.fullmatch(match[2]):
            return self._run(match[1], match[2], urllib.parse.parse_qs(url.query).get("ended_at", [None])[0])
        found = self._client.get(url.path.removeprefix("/") or "index.html")
        if found is None:
            return _json({"error": "not found"}, 404)
        return Response(200, {"content-type": found[0]}, found[1])

    def _sign_in(self, headers: dict[str, str], body: bytes, peer: str) -> Response:
        # The reverse proxy must replace X-Forwarded-For, not append to it: the limit is per address.
        ip = (headers.get("x-forwarded-for") or peer).split(",")[0].strip()
        if self._auth.blocked(ip):
            log("login_blocked", ip=ip)
            return _login(429, "Too many attempts. Try again in 15 minutes.")
        code = urllib.parse.parse_qs(body.decode("utf-8", "replace")).get("code", [""])[0]
        if not self._auth.check(ip, code):
            log("login_failed", ip=ip)
            return _login(401, "Wrong access code.")
        log("login_ok", ip=ip)
        cookie = f"{COOKIE}={self._auth.issue()}{self._cookie_flags}; Max-Age={SESSION_TTL}"
        return Response(303, {"location": "/", "set-cookie": cookie})

    def _secret_names(self) -> Response:
        """Names by target, `null` without a store. One unreadable target never hides the others."""
        if self._secrets is None:
            return _json(None)
        groups: list[dict[str, Any]] = []
        for target in self._secrets.targets:
            try:
                groups.append({"target": target, "names": self._secrets.names(target), "error": None})
            except Exception as error:
                log("secrets_unreadable", target=target, error=str(error)[:200])
                groups.append({"target": target, "names": [], "error": "the secret store did not answer"})
        return _json(groups)

    def _write_secret(self, store: SecretStore, method: str, target: str, name: str, body: bytes) -> Response:
        # PUT and DELETE cannot be sent by a page of another origin: no CORS answer allows them.
        try:
            value = checked_value(json.loads(body)["value"]) if method == "PUT" else None
        except (ValueError, KeyError, TypeError) as error:
            known = type(error) is ValueError  # raised by checked_value, which never quotes the value
            return _json({"error": str(error) if known else "expected {\"value\": …}"}, 400)
        try:
            if value is None:
                store.delete(target, name)
            else:
                store.put(target, name, value)
        except Exception as error:
            log("secret_write_failed", target=target, name=name, error=str(error)[:200])
            return _json({"error": "the secret store refused the change"}, 502)
        log("secret_deleted" if value is None else "secret_saved", target=target, name=name)
        return _json({"ok": True})

    def _ask(self, assistant: Assistant, body: bytes) -> Response:
        # Like a secret, a question needs the SameSite=Strict cookie: no other site can start a run.
        try:
            return _json({"id": assistant.ask(body)}, 202)
        except urllib.error.HTTPError as error:
            log("assistant_refused", status=error.code)
            if error.code == 400:
                return _json({"error": str(json.loads(error.read())["error"])[:300]}, 400)
            return _json({"error": f"the assistant answered {error.code}"}, 502)
        except Exception as error:
            log("assistant_unavailable", error=str(error)[:200])
            return _json({"error": "the assistant is unreachable"}, 502)

    def _answer(self, assistant: Assistant, submission: str) -> Response:
        try:
            return _json(assistant.answer(submission))
        except Exception as error:
            log("assistant_unavailable", error=str(error)[:200])
            return _json({"error": "the assistant is unreachable"}, 502)

    def _run(self, instance: str, submission: str, ended_at: str | None) -> Response:
        try:
            run = self._instances.run(instance, submission)
        except urllib.error.HTTPError as error:
            return _json({"error": f"the instance answered {error.code}"}, 404 if error.code == 404 else 502)
        except Exception as error:
            log("run_unavailable", instance=instance, error=str(error)[:200])
            return _json({"error": "the instance is unreachable"}, 502)
        steps = [{"key": step["key"], "output": step.get("output"), "attempts": step.get("attempts") or []}
                 for step in run.get("steps", [])]
        attempts = [attempt["id"] for step in steps for attempt in step["attempts"]
                    if UUID.fullmatch(str(attempt.get("id")))]
        start, end = log_window(run, ended_at, datetime.now(timezone.utc))
        return _json({"input": run.get("input"), "result": run.get("result"), "result_lines": result_lines(run.get("result")),
                      "source": run.get("source"), "steps": steps,
                      "logs": self._logs.sections(instance, attempts, start, end) if self._logs else []})


def make_handler(app: App) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "agentengine-console"
        sys_version = ""

        def _serve(self) -> None:
            length = int(self.headers.get("content-length") or 0)
            if not 0 <= length <= BODY_LIMIT:
                self.send_error(413)
                return
            headers = {key.lower(): value for key, value in self.headers.items()}
            try:
                response = app.handle(self.command, self.path, headers, self.rfile.read(length), self.client_address[0])
            except Exception as error:  # one request must never stop the service
                log("http_error", path=self.path[:200], error=str(error)[:300])
                response = _json({"error": "internal error"}, 500)
            data = response.body.encode()
            try:
                self.send_response(response.status)
                for key, value in {**SECURITY_HEADERS, **response.headers, "content-length": str(len(data))}.items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(data)
            except ConnectionError:  # the browser left before the end
                self.close_connection = True

        do_GET = _serve
        do_POST = _serve
        do_PUT = _serve
        do_DELETE = _serve

        def log_message(self, format: str, *args: object) -> None:
            """Requests are not logged; events go through `log`."""

    return Handler
