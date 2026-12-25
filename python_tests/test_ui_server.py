"""Console host (ui/server): login, instance contract, run details and logs. No network."""
from __future__ import annotations

import http.client
import io
import json
import threading
import urllib.error
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from ui.server.__main__ import build
from ui.server import secret_store
from ui.server.app import App, Response, cookie_value, load_client, log_window, make_handler
from ui.server.auth import FAIL_GLOBAL, FAIL_PER_IP, Auth
from ui.server.instances import Instances, parse_instances, result_lines
from ui.server.logs import LokiLogs
from ui.server.secret_store import VALUE_LIMIT, KubernetesSecrets, parse_targets

CODE = "a-long-enough-code"
SUB = "11111111-2222-3333-4444-555555555555"
OTHER = "66666666-7777-8888-9999-000000000000"
ATTEMPT = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
CLIENT = {"index.html": ("text/html; charset=utf-8", "<!doctype html>"), "app.mjs": ("text/javascript", "1")}
ACTIONS = {"actions": [
    {"repo": "o/AgentEngine", "kind": "review", "ref": 7, "status": "approve", "url": "https://github.com/o/a/pull/7"},
    {"repo": "o/r", "kind": "implement", "ref": 9, "status": "failed", "detail": "engine_failed", "url": "javascript:alert(1)"}],
    "scanFailed": ["o/x"]}
DETAIL = {
    "status": "completed", "createdAt": "2026-11-25T10:00:00.123Z", "input": {"tick": 1}, "result": ACTIONS,
    "source": {"file": "workflow.py", "text": "async def handler(): ..."},
    "steps": [{"key": "scan", "kind": "code", "output": {"found": 2}, "attempts": [
                  {"id": ATTEMPT, "status": "committed"}, {"id": 'x"} |= "injected', "status": "failed"}]},
              {"key": "pause", "kind": "sleep"}],
}


def http_error(url: str, code: int, body: bytes = b"") -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "error", None, io.BytesIO(body))  # type: ignore[arg-type]


class Fake:
    """Two instances and a Loki, by URL."""

    def __init__(self) -> None:
        self.urls: list[str] = []
        self.answers: dict[str, Any] = {
            "http://a/health": {"state": "running", "primary": "codex", "kinds": ["review"], "limits": {"implement": 1},
                                "lastTick": {"at": "2026-11-25T10:00:00Z", "outcome": "submitted"}},
            "http://b/health": http_error("b", 503, b'{"status":"stale","lastCompleted":{"finished_at":0}}'),
            "http://a/runs-report.json": {"runs": [{"workflow_run_id": "1", "created_at": "2026-12-21T10:00:00Z"}]},
            "http://b/runs-report.json": {"runs": [{"workflow_run_id": "2", "created_at": "2026-12-21T11:00:00Z"}]},
            "http://a/runs.json": {"runs": [{"result": {"actions": []}}, {"at": "2026-11-25T09:00:00Z", "result": ACTIONS}]},
            "http://b/runs.json": {"runs": []},
            "http://a/report.json": http_error("a", 404),
            "http://b/report.json": {"title": "Follow-up", "sections": []},
            f"http://a/runs/{SUB}.json": DETAIL,
            f"http://a/runs/{OTHER}.json": http_error("a", 404),
            "http://loki/loki/api/v1/query_range": {"data": {"result": [
                {"stream": {"pod": f"agentengine-{ATTEMPT}", "container": "agent"}, "values": [["1764064801000000000", "second\n"]]},
                {"stream": {}, "values": [["1764064800000000000", "<b>first</b>"]]}]}},
        }

    def __call__(self, url: str) -> Any:
        self.urls.append(url)
        answer = self.answers[url.split("?")[0]]
        if isinstance(answer, Exception):
            raise answer
        return answer


@pytest.fixture()
def fake() -> Fake:
    return Fake()


@pytest.fixture()
def app(fake: Fake) -> App:
    logs = LokiLogs("http://loki/", '{app="$instance"}', '{pod=~"agentengine-($attempts)"}', fake)
    return App(Instances({"a": "http://a", "b": "http://b"}, fake), Auth(CODE), CLIENT, logs)


def login(app: App, code: str = CODE, ip: str = "1.2.3.4") -> Response:
    return app.handle("POST", "/login", {"x-forwarded-for": ip}, f"code={code}".encode(), "10.0.0.1")


def get(app: App, target: str) -> Response:
    cookie = login(app).headers["set-cookie"].split(";")[0]
    return app.handle("GET", target, {"cookie": cookie}, b"", "x")


# --- Access


def test_everything_but_login_and_health_needs_a_session(app: App, fake: Fake) -> None:
    for path in ("/", "/app.mjs", "/logout", "/absent"):
        response = app.handle("GET", path, {}, b"", "x")
        assert (response.status, response.headers["location"], response.body) == (303, "/login", "")
    for path in ("/api/runs-report", "/api/instances", "/api/reports", f"/api/runs/a/{SUB}"):
        assert app.handle("GET", path, {}, b"", "x").status == 401
    for cookie in ("console_session=9999999999.abcd.deadbeef", "console_session=é.é.é", "console_session=.."):
        assert app.handle("GET", "/", {"cookie": cookie}, b"", "x").status == 303
    assert fake.urls == []
    assert app.handle("GET", "/healthz", {}, b"", "x").status == 200
    assert "form-action 'self'" in app.handle("GET", "/login", {}, b"", "x").headers["content-security-policy"]


def test_login_cookie_and_wrong_code(app: App) -> None:
    response = login(app)
    assert (response.status, response.headers["location"]) == (303, "/")
    assert all(flag in response.headers["set-cookie"] for flag in ("HttpOnly", "Secure", "SameSite=Strict"))
    assert get(app, "/").body == "<!doctype html>"
    refused = login(app, "wrong-code-1234")
    assert refused.status == 401 and "Wrong access code" in refused.body and "set-cookie" not in refused.headers
    assert "Max-Age=0" in get(app, "/logout").headers["set-cookie"]


def test_failed_logins_are_limited_per_address_and_globally(app: App) -> None:
    for _ in range(FAIL_PER_IP):
        assert login(app, "wrong", ip="9.9.9.9").status == 401
    assert login(app, ip="9.9.9.9").status == 429  # the right code is refused too while blocked
    assert login(app, ip="8.8.8.8").status == 303
    for index in range(FAIL_GLOBAL - FAIL_PER_IP):
        login(app, "wrong", ip=f"7.7.7.{index}")
    assert login(app, ip="8.8.8.8").status == 429


def test_sessions_and_blocks_expire_and_follow_the_code() -> None:
    now = [1000.0]
    auth = Auth(CODE, now=lambda: now[0])
    cookie = auth.issue()
    for _ in range(FAIL_PER_IP):
        auth.check("ip", "wrong")
    assert auth.valid(cookie) and auth.blocked("ip")
    assert not Auth("another-long-code").valid(cookie)
    now[0] += 16 * 60
    assert auth.valid(cookie) and not auth.blocked("ip")
    now[0] += 8 * 24 * 3600
    assert not auth.valid(cookie)


def test_only_loaded_files_and_read_methods_are_served(app: App) -> None:
    assert get(app, "/app.mjs").headers["content-type"] == "text/javascript"
    for path in ("/../server/app.py", "/%2e%2e/server/app.py", "/server/app.py", "/absent.mjs"):
        assert get(app, path).status == 404
    assert app.handle("POST", "/api/instances", {}, b"", "x").status == 401
    assert send(app, "POST", "/api/instances").status == 405


def test_real_client_is_served_with_the_host_adapter(tmp_path: Path) -> None:
    folder = Path(__file__).resolve().parents[1] / "ui"
    client = load_client(folder)
    assert "/api/runs-report" in client["host-adapter.mjs"][1]
    assert {"index.html", "app.mjs", "styles.css"} <= set(client)
    assert not [name for name in client if name.endswith((".test.mjs", ".cjs", ".md"))]
    with pytest.raises(ValueError, match="no console client"):
        load_client(tmp_path)


# --- Instances


def test_reports_are_merged_and_missing_instances_named(app: App, fake: Fake) -> None:
    report = json.loads(get(app, "/api/runs-report").body)
    assert [(run["instance"], run["workflow_run_id"]) for run in report["runs"]] == [("b", "2"), ("a", "1")]
    assert report["errors"] == {} and report["limit"] == 500
    for broken in (None, [{"workflow_run_id": "2"}, "?"]):
        fake.answers["http://b/runs-report.json"] = {"runs": broken}
        report = json.loads(get(app, "/api/runs-report").body)
        assert [run["instance"] for run in report["runs"]] == ["a"] and report["errors"] == {"b": "unexpected answer"}
    fake.answers["http://a/runs-report.json"] = OSError("refused")
    report = json.loads(get(app, "/api/runs-report").body)
    assert report["runs"] == [] and report["errors"] == {"a": "refused", "b": "unexpected answer"}


def test_states_read_health_even_when_stale_and_the_latest_result(app: App) -> None:
    first, second = json.loads(get(app, "/api/instances").body)
    assert (first["name"], first["state"], first["last_at"], first["last_outcome"]) == (
        "a", "running", "2026-11-25T10:00:00Z", "submitted")
    assert first["details"] == ["engine codex", "review", "limits implement 1"]
    assert first["result_at"] == "2026-11-25T09:00:00Z"  # the empty, more recent result is skipped
    assert (second["state"], second["last_at"], second["result"]) == ("stale", "1970-01-01T00:00:00+00:00", [])


def test_one_broken_instance_only_breaks_its_own_state(app: App, fake: Fake) -> None:
    fake.answers["http://a/health"] = {"state": "running", "lastCompleted": {"finished_at": 1e20}}
    fake.answers["http://a/runs.json"] = {"runs": ["?"]}
    fake.answers["http://b/health"] = http_error("b", 500, b"not json")
    first, second = json.loads(get(app, "/api/instances").body)
    assert (first["state"], first["result"]) == ("invalid", []) and first["error"]
    assert second["state"] == "unreachable" and second["error"]


def test_instance_reports_are_optional(app: App, fake: Fake) -> None:
    assert json.loads(get(app, "/api/reports").body) == [
        {"title": "Follow-up", "sections": [], "instance": "b", "error": None}]
    fake.answers["http://a/report.json"] = OSError("refused")
    assert json.loads(get(app, "/api/reports").body)[0] == {"instance": "a", "error": "refused"}


def test_result_lines_shapes() -> None:
    assert result_lines(ACTIONS) == [
        {"text": "AgentEngine review #7: approve", "url": "https://github.com/o/a/pull/7"},
        {"text": "r implement #9: failed (engine_failed)", "url": None},
        {"text": "scan failed: o/x", "url": None}]
    assert result_lines(None) == result_lines({"actions": []}) == result_lines({"a": None}) == []
    assert result_lines({"analysed": 3, "llm": True, "failure": None}) == [{"text": "analysed 3 · llm True", "url": None}]
    assert result_lines({"nested": {"a": 1}}) == [{"text": '{"nested": {"a": 1}}', "url": None}]


def test_parse_instances() -> None:
    assert parse_instances("a=http://a:1/, b=https://b,") == {"a": "http://a:1", "b": "https://b"}
    for raw in ("", "A B=http://x", "a=ftp://x", "a", "a=http://x,a=http://y"):
        with pytest.raises(ValueError):
            parse_instances(raw)


# --- One run


def test_run_detail_has_payloads_source_steps_and_logs(app: App, fake: Fake) -> None:
    detail = json.loads(get(app, f"/api/runs/a/{SUB}?ended_at=2026-11-25T10:05:00Z").body)
    assert detail["input"] == {"tick": 1} and detail["result"] == ACTIONS and len(detail["result_lines"]) == 3
    assert detail["source"]["file"] == "workflow.py"
    assert detail["steps"][0]["output"] == {"found": 2}
    assert detail["steps"][1] == {"key": "pause", "output": None, "attempts": []}
    assert detail["logs"][0]["lines"] == ["10:00:00 <b>first</b>", "10:00:01 [eeeeeeee/agent] second"]
    app_query, attempts_query = (parse_qs(urlsplit(url).query) for url in fake.urls if "loki" in url)
    assert app_query["query"] == ['{app="a"}']
    assert attempts_query["query"] == [f'{{pod=~"agentengine-({ATTEMPT})"}}']  # only validated ids reach the query
    assert app_query["end"] == [str(int(datetime(2026, 11, 25, 10, 5, 30, tzinfo=timezone.utc).timestamp()) * 10**9)]


def test_missing_logs_never_hide_the_run(app: App, fake: Fake) -> None:
    fake.answers["http://loki/loki/api/v1/query_range"] = OSError("refused")
    detail = json.loads(get(app, f"/api/runs/a/{SUB}").body)
    assert detail["steps"] and [section["error"] for section in detail["logs"]] == ["refused", "refused"]


def test_unknown_runs(app: App, fake: Fake) -> None:
    assert get(app, f"/api/runs/a/{OTHER}").status == 404
    for path in (f"/api/runs/unknown/{SUB}", "/api/runs/a/not-a-uuid", f"/api/runs/a/{'-' * 36}"):
        assert get(app, path).status == 404
    fake.answers[f"http://a/runs/{SUB}.json"] = OSError("refused")
    assert get(app, f"/api/runs/a/{SUB}").status == 502


def test_log_window_is_bounded() -> None:
    def window(ended_at: str | None) -> tuple[str, str]:
        start, end = log_window(DETAIL, ended_at, datetime(2026, 11, 26, tzinfo=timezone.utc))
        return start.isoformat(timespec="seconds"), end.isoformat(timespec="seconds")
    start = "2026-11-25T09:59:30+00:00"
    assert window("2026-11-25T10:05:00Z") == (start, "2026-11-25T10:05:30+00:00")
    assert window(None) == window("not a date") == (start, "2026-11-25T13:00:30+00:00")
    assert window("2026-11-25T09:00:00Z") == (start, "2026-11-25T10:00:30+00:00")


# --- Process


def test_configuration_is_checked_at_startup() -> None:
    env = {"CONSOLE_INSTANCES": "a=http://a", "CONSOLE_CODE": CODE}
    assert "Secure" not in login(build({**env, "CONSOLE_SECURE_COOKIE": "0"})).headers["set-cookie"]
    for change in ({"CONSOLE_CODE": "short"}, {"CONSOLE_CODE": ""}, {"CONSOLE_INSTANCES": ""}):
        with pytest.raises(ValueError):
            build({**env, **change})


def test_cookie_value() -> None:
    assert cookie_value("x=1; console_session=abc.def; y=2", "console_session") == "abc.def"
    assert cookie_value("", "console_session") is None


def test_http_server_adds_security_headers_and_survives_errors(app: App, fake: Fake) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        cookie = login(app).headers["set-cookie"].split(";")[0]
        fake.answers[f"http://a/runs/{SUB}.json"] = {"steps": ["?"]}
        for path, status in ((f"/api/runs/a/{SUB}", 500), ("/", 200)):
            connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
            connection.request("GET", path, headers={"cookie": cookie})
            response = connection.getresponse()
            response.read()
            assert response.status == status and response.getheader("cache-control") == "no-store"
            assert "script-src 'self'" in (response.getheader("content-security-policy") or "")
            connection.close()
    finally:
        server.shutdown()
        server.server_close()


class FakeCluster:
    """Merge patches on the `data` of existing Kubernetes Secrets."""

    def __init__(self) -> None:
        self.data: dict[str, dict[str, str]] = {"console-managers": {}, "console-watch": {}}
        self.down: set[str] = set()

    def __call__(self, method: str, path: str, patch: Any) -> Any:
        name = path.removeprefix("/api/v1/namespaces/ns/secrets/")
        if name in self.down:
            raise http_error(path, 403)
        for key, value in ((patch or {}).get("data") or {}).items():
            if value is None:
                self.data[name].pop(key, None)
            else:
                self.data[name][key] = value
        return {"data": self.data[name]} if self.data[name] else {}


@pytest.fixture()
def cluster() -> FakeCluster:
    return FakeCluster()


@pytest.fixture()
def vault(fake: Fake, cluster: FakeCluster) -> App:
    store = KubernetesSecrets(parse_targets("managers=console-managers, watch=console-watch"), "ns", cluster)
    return App(Instances({"a": "http://a"}, fake), Auth(CODE), CLIENT, secrets=store)


def send(app: App, method: str, path: str, body: str = "", signed: bool = True) -> Response:
    headers = {"cookie": login(app).headers["set-cookie"].split(";")[0]} if signed else {}
    return app.handle(method, path, headers, body.encode(), "10.0.0.1")


def test_secrets_are_written_listed_by_name_and_never_returned(
        vault: App, cluster: FakeCluster, capsys: pytest.CaptureFixture[str]) -> None:
    saved = send(vault, "PUT", "/api/secrets/managers/GH_TOKEN", '{"value": " s3cret-é \\n"}')
    assert saved.status == 200
    assert cluster.data == {"console-managers": {"GH_TOKEN": "czNjcmV0LcOp"}, "console-watch": {}}  # trimmed, base64
    listed = send(vault, "GET", "/api/secrets")
    assert json.loads(listed.body) == [{"target": "managers", "names": ["GH_TOKEN"], "error": None},
                                       {"target": "watch", "names": [], "error": None}]
    out = capsys.readouterr().out
    assert "secret_saved" in out
    for text in (out, saved.body, listed.body):
        assert "s3cret" not in text and "czNjcmV0" not in text
    assert send(vault, "DELETE", "/api/secrets/managers/GH_TOKEN").status == 200
    assert cluster.data["console-managers"] == {}


def test_secrets_need_a_session(vault: App, cluster: FakeCluster) -> None:
    for method, path in (("PUT", "/api/secrets/managers/A"), ("DELETE", "/api/secrets/managers/A"), ("GET", "/api/secrets")):
        assert send(vault, method, path, '{"value": "x"}', signed=False).status == 401
    assert cluster.data["console-managers"] == {}


@pytest.mark.parametrize("body", ["", "[]", "{}", '{"value": 1}', '{"value": "  "}', '{"value": "s3cret\\nline"}', '{"value": "s3cret',
                                  json.dumps({"value": "s3cret" * VALUE_LIMIT})])
def test_invalid_value_is_refused_without_quoting_it(vault: App, cluster: FakeCluster, body: str) -> None:
    refused = send(vault, "PUT", "/api/secrets/managers/A", body)
    assert refused.status == 400 and "s3cret" not in refused.body
    assert cluster.data["console-managers"] == {}


@pytest.mark.parametrize("path", ["/api/secrets/other/A", "/api/secrets/managers/1A", "/api/secrets/managers/a-b",
                                  "/api/secrets/managers/A/B", "/api/secrets/managers/..%2Fx", "/api/secrets"])
def test_unknown_target_or_name_is_not_writable(vault: App, cluster: FakeCluster, path: str) -> None:
    assert send(vault, "PUT", path, '{"value": "x"}').status == 405
    assert cluster.data == {"console-managers": {}, "console-watch": {}}


def test_unavailable_store_is_reported_by_target(vault: App, cluster: FakeCluster) -> None:
    cluster.down.add("console-watch")
    assert [group["error"] for group in json.loads(send(vault, "GET", "/api/secrets").body)] == [
        None, "the secret store did not answer"]
    assert send(vault, "PUT", "/api/secrets/watch/A", '{"value": "x"}').status == 502


def test_console_without_secret_store(app: App) -> None:
    assert send(app, "GET", "/api/secrets").body == "null"
    assert send(app, "PUT", "/api/secrets/managers/A", '{"value": "x"}').status == 405


@pytest.mark.parametrize("raw", ["managers", "a=B_c", "a=x,a=y", "a=x,b=x", "../a=x"])
def test_invalid_secret_targets(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_targets(raw)


def test_secret_write_over_http(vault: App, cluster: FakeCluster) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(vault))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
        cookie = {"cookie": login(vault).headers["set-cookie"].split(";")[0]}
        value = json.dumps({"value": "x" * VALUE_LIMIT})
        for method, body in (("PUT", value), ("DELETE", None)):
            connection.request(method, "/api/secrets/managers/BIG", body, cookie)
            answer = connection.getresponse()
            assert (answer.status, answer.read()) == (200, b'{"ok": true}')
            assert ("BIG" in cluster.data["console-managers"]) == (method == "PUT")
        connection.close()
    finally:
        server.shutdown()
        server.server_close()


def test_kubernetes_request_uses_the_pod_account(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "token").write_text("pod-token\n")
    seen: list[Any] = []

    def urlopen(request: Any, timeout: float, context: Any) -> io.BytesIO:
        seen.append((request, context))
        return io.BytesIO(b"{}")

    monkeypatch.setattr(secret_store, "SERVICE_ACCOUNT", tmp_path)
    monkeypatch.setattr("ssl.create_default_context", lambda cafile: cafile)
    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    KubernetesSecrets({"managers": "console-managers"}, "ns").put("managers", "A", "x")
    request, context = seen[0]
    assert (request.get_method(), request.full_url) == (
        "PATCH", "https://kubernetes.default.svc/api/v1/namespaces/ns/secrets/console-managers")
    assert request.get_header("Content-type") == "application/merge-patch+json"
    assert request.get_header("Authorization") == "Bearer pod-token"
    assert (json.loads(request.data), context) == ({"data": {"A": "eA=="}}, str(tmp_path / "ca.crt"))
