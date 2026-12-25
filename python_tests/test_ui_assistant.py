"""Configuration assistant (ui/assistant) and its route in the console host. No provider, no container."""
from __future__ import annotations

import asyncio
import io
import json
import re
import threading
import urllib.error
from collections.abc import AsyncIterator
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any, get_args

import pytest
import pytest_asyncio

from agentengine import AgentDefinition, AgentQuota, SecretRef, WorkflowAgentEngine
from agentengine.agent.infrastructure.backends import AttemptStatus, BackendResult, ExecutionInstance, StartAttempt
from agentengine.agent.infrastructure.engines import WorkerRequest
from agentengine.workflow.domain.records import RunStatus
from ui.assistant.__main__ import HostSecrets, build
from ui.assistant.app import AssistantApp, make_handler
from ui.assistant.contracts import Answer, Briefing, Definitions, Finding, Lookup, Message, Question
from ui.assistant.observe import CODE_LIMIT, DETAIL_LIMIT, OVERVIEW_LIMIT, Observer, local_times
from ui.assistant.workflow import GUIDE, INPUT_LIMIT, ROUNDS, WORKFLOW_ID, assistant_workflow, fitted
from ui.server.app import App
from ui.server.assistant import Assistant
from ui.server.auth import Auth
from ui.server.instances import Instances

TOKEN = "a-token-of-the-deployment"
CODE = "a-long-enough-code"
SUB = "11111111-2222-3333-4444-555555555555"
MODEL = {"id": "m", "provider": "p", "name": "x"}
ENV = {"ASSISTANT_DB": "", "ASSISTANT_MODEL": "some-model", "ASSISTANT_ENGINE_VERSION": "1", "ASSISTANT_SECRETS": "PROVIDER_KEY",
       "PROVIDER_KEY": "s3cret"}


class ScriptedBackend:
    """Answers each attempt with the next scripted value (a string: prose instead of JSON); keeps what the engine sent."""

    def __init__(self, *answers: object):
        self.answers = list(answers)
        self.results: dict[str, BackendResult] = {}
        self.requests: list[WorkerRequest] = []

    async def start(self, request: StartAttempt) -> ExecutionInstance:
        self.requests.append(WorkerRequest.model_validate_json(request.argv[3]))
        answer = self.answers.pop(0)
        self.results[request.attempt_id] = (
            BackendResult(request.run_id, request.attempt_id, None, 0, "invalid_json") if isinstance(answer, str)
            else BackendResult(request.run_id, request.attempt_id, answer, 0))
        return ExecutionInstance("fixture", request.attempt_id)

    async def get_status(self, attempt_id: str) -> AttemptStatus:
        return AttemptStatus(attempt_id, "completed")

    async def get_result(self, attempt_id: str) -> BackendResult | None:
        return self.results[attempt_id]

    async def get_observations(self, attempt_id: str) -> str | None:
        return None

    async def stop(self, attempt_id: str, mode: str) -> None:
        pass

    async def cleanup(self, attempt_id: str) -> None:
        pass


def question(*texts: str, **workspace: Any) -> bytes:
    return json.dumps({"messages": [{"role": "user", "text": text} for text in texts], "workspace": workspace,
                       "secrets": ["GITHUB_TOKEN"]}).encode()


@pytest.fixture()
def backend() -> ScriptedBackend:
    return ScriptedBackend({"reply": "I propose a model.", "proposal": {"save": {"model": [MODEL]}}})


@pytest_asyncio.fixture()
async def engine(tmp_path: Path, backend: ScriptedBackend) -> AsyncIterator[WorkflowAgentEngine]:
    built = build({**ENV, "ASSISTANT_DB": str(tmp_path / "assistant.sqlite")}, backend)
    await built.start()
    yield built
    await built.stop()


async def finished(app: AssistantApp, submission: str) -> dict[str, Any]:
    async with asyncio.timeout(10):
        while True:
            status, run = await app.handle("GET", f"/runs/{submission}.json", "", b"")
            assert status == 200
            if run["status"] not in ("pending", "queued", "running"):
                return run
            await asyncio.sleep(0.02)


async def ask(app: AssistantApp, body: bytes) -> dict[str, Any]:
    status, answer = await app.handle("POST", "/runs", f"Bearer {TOKEN}", body)
    assert status == 202, answer
    return await finished(app, answer["submission"])


@pytest.mark.asyncio
async def test_a_message_is_one_run_that_returns_a_typed_proposal(engine: WorkflowAgentEngine, backend: ScriptedBackend) -> None:
    app = AssistantApp(engine, TOKEN)
    run = await ask(app, question("Add a model", provider=[{"id": "p", "engine": "codex", "prefix": "", "secrets": ["K"]}]))
    assert run["status"] == "completed"
    assert run["result"]["reply"] == "I propose a model." and run["result"]["forgotten"] == 0
    assert run["result"]["proposal"]["save"]["model"] == [MODEL] and run["result"]["proposal"]["delete"] == []
    [request] = backend.requests
    assert request.input_payload["secrets"] == ["GITHUB_TOKEN"]
    assert request.allowed_tools == () and request.secret_env == ("PROVIDER_KEY",)
    _, report = await app.handle("GET", "/runs-report.json", "", b"")
    assert [(line["workflow_id"], line["status"]) for line in report["runs"]] == [("console-assistant", "completed")]


@pytest.mark.asyncio
async def test_an_invalid_answer_is_retried_with_its_diagnostics_then_fails(engine: WorkflowAgentEngine, backend: ScriptedBackend) -> None:
    app = AssistantApp(engine, TOKEN)
    backend.answers[:] = [{"reply": ""}, {"reply": "ok"}]
    assert (await ask(app, question("Hello")))["result"]["reply"] == "ok"
    assert backend.requests[1].validation_errors
    backend.answers[:] = ["not json", "not json"]
    run = await ask(app, question("Hello"))
    assert run["status"] == "failed" and run["reason"] and run["result"] is None


@pytest.mark.asyncio
async def test_only_a_valid_question_with_the_token_starts_a_run(engine: WorkflowAgentEngine, backend: ScriptedBackend) -> None:
    app = AssistantApp(engine, TOKEN)
    for authorization in ("", "Bearer ", "Bearer wrong", TOKEN, "Bearer é"):
        assert (await app.handle("POST", "/runs", authorization, question("Hello")))[0] == 401
    last_is_assistant = json.dumps({"messages": [{"role": "assistant", "text": "x"}], "workspace": {}}).encode()
    for body in (b"", b"[]", question(), question("x", model=[{"id": "private-value"}]), last_is_assistant):
        status, answer = await app.handle("POST", "/runs", f"Bearer {TOKEN}", body)
        assert status == 400 and "private-value" not in answer["error"]
    assert (await app.handle("GET", f"/runs/{SUB}.json", "", b""))[0] == 404
    assert (await app.handle("DELETE", "/runs", "", b""))[0] == 405
    assert backend.requests == []


def test_oldest_messages_are_left_out_first() -> None:
    long = "é" * (INPUT_LIMIT // 5)
    asked = Briefing(messages=tuple(Message(role="user", text=f"{n}{long}") for n in range(5)), workspace=Definitions())
    kept = fitted(asked)
    assert kept is not None and [message.text[0] for message in kept.messages] == ["3", "4"]
    assert fitted(Briefing(messages=(Message(role="user", text=long * 3),), workspace=Definitions())) is None


@pytest.mark.asyncio
async def test_the_largest_question_is_accepted_by_the_engine_and_a_larger_one_is_explained(
        engine: WorkflowAgentEngine, backend: ScriptedBackend) -> None:
    app = AssistantApp(engine, TOKEN)
    empty = len(Briefing(messages=(Message(role="user", text="x"),), workspace=Definitions()).model_dump_json())
    largest = "\"" * ((INPUT_LIMIT - empty) // 2)  # escaped: two bytes each
    backend.answers[:] = [{"reply": 1}, {"reply": "read"}]  # the retry also carries diagnostics
    run = await ask(app, json.dumps({"messages": [{"role": "user", "text": largest}], "workspace": {}}).encode())
    assert run["result"]["reply"] == "read"
    run = await ask(app, question("x" * INPUT_LIMIT))
    assert "I can read 46 KB" in run["result"]["reply"] and len(backend.requests) == 2


def test_a_mounted_secret_wins_and_is_read_again(tmp_path: Path) -> None:
    secrets = HostSecrets({"KEY": "deployed", "ASSISTANT_SECRETS_DIR": str(tmp_path)})

    def value() -> str:
        return asyncio.run(secrets.resolve(SecretRef(id="KEY"), agent_id="a", run_id="r", attempt_id="t"))

    assert value() == "deployed"
    (tmp_path / "KEY").write_text("from the console\n")
    assert value() == "from the console"


# --- Questions about the instances ----------------------------------------------------------------------------

RUN = {"workflow_run_id": "r", "workflow_id": "tick", "submission_id": SUB, "status": "failed", "failure_reason": "engine_failed",
       "created_at": "2026-12-22T02:00:00Z", "duration_ms": 61_000, "usage": {"cost_usd": 0.5}, "steps": []}


def fake_instances(answers: dict[str, Any] | None = None) -> Instances:
    """`managers` answers, `watch` is down."""
    known = {"/health": {"state": "running", "lastTick": {"at": "2026-12-22T09:00:00Z", "outcome": "idle"}},
             "/runs.json": {"runs": []}, "/runs-report.json": {"runs": [RUN]}, "/report.json": {"title": "Weekly"},
             f"/runs/{SUB}.json": {"status": "failed", "reason": "engine_failed", "input": {"tick": 1}, "steps": [
                 {"key": "scan", "status": "completed", "output": "x" * 5000},
                 {"key": "review", "kind": "agent", "status": "failed", "attempts": [{"status": "failed", "code": 27, "observations": {
                     "transcript": [{"role": "note", "text": f"message {n}"} for n in range(9)]}}]}]}, **(answers or {})}

    def fetch(url: str) -> Any:
        if not url.startswith("http://managers"):
            raise OSError("connection refused")
        return known[url.removeprefix("http://managers")]

    return Instances({"managers": "http://managers", "watch": "http://watch"}, fetch)


def test_overview_names_states_runs_and_unreachable_instances() -> None:
    text = Observer(fake_instances()).overview().text
    assert "managers: running · last activity 2026-12-22T09:00:00Z · idle" in text
    assert "watch: unreachable · connection refused" in text and "watch: runs could not be read (connection refused)" in text
    assert f"2026-12-22T02:00:00Z | managers | tick | failed | engine_failed | 61 s | $0.50 | submission={SUB}" in text
    many = fake_instances({"/runs-report.json": {"runs": [{**RUN, "failure_reason": "é" * 500}] * 400}})
    assert len(Observer(many).overview().text) <= OVERVIEW_LIMIT + 10


def test_one_run_shows_how_it_ended_and_a_long_field_does_not_hide_it() -> None:
    text = Observer(fake_instances()).look_up(Lookup(instance="managers", submission=SUB)).text
    assert '"code": 27' in text and "message 8" in text and "message 4" not in text
    assert "xxx […cut]" in text and len(text) < DETAIL_LIMIT
    assert text.index('"review"') < text.index('"scan"')


def test_an_instance_shows_its_report_and_runs_and_failures_are_answers() -> None:
    observer = Observer(fake_instances())
    text = observer.look_up(Lookup(instance="managers")).text
    assert "Weekly" in text and SUB in text
    assert "connection refused" in observer.look_up(Lookup(instance="watch", submission=SUB)).text
    assert observer.look_up(Lookup(instance="http://elsewhere")).text == "Unknown instance."


def test_the_code_of_a_workflow_is_read_whole_or_by_definition() -> None:
    def read(source: object, code: str, submission: str | None = SUB) -> str:
        observer = Observer(fake_instances({f"/runs/{SUB}.json": {"status": "failed", "source": source}}))
        return observer.look_up(Lookup(instance="managers", submission=submission, code=code)).text

    short = 'async def tick(ctx):\n    """Scan, then review."""\n'
    assert read({"file": "flows", "text": short}, "") == f"Module flows, as deployed now:\n{short}"
    long = f"{short}\n@cached\nclass Scan:\n    kept = 3\n\nDATA = '{'x' * CODE_LIMIT}'\n"
    outline = read({"file": "flows", "text": long}, "")
    assert "async def tick(ctx):  # 2 lines. Scan, then review." in outline and "class Scan:" in outline and "xxx" not in outline
    assert read({"file": "flows", "text": long}, "Scan").endswith("now:\n@cached\nclass Scan:\n    kept = 3")
    assert "No top-level function or class named gone." in read({"file": "flows", "text": long}, "gone")
    assert read({"file": "flows", "text": "(" * (CODE_LIMIT + 1)}, "").startswith("Could not be read")
    assert "does not give the code" in read(None, "")
    assert "Name a run" in read(None, "", None)


def test_times_are_given_in_the_zone_of_the_developer() -> None:
    text = 'at 2026-12-22T19:15:00.123Z, 2026-07-01T23:30:00+00:00, 2026-12-22T19:15:00+02:00, 2026-99-22T19:15:00Z'
    assert local_times(text, "Europe/Paris") == (
        "at 2026-12-22T20:15:00+01:00, 2026-07-02T01:30:00+02:00, 2026-12-22T19:15:00+02:00, 2026-99-22T19:15:00Z")
    assert all(local_times(text, unknown) == text for unknown in ("Nowhere/City", "../etc/passwd", ""))


@pytest.mark.asyncio
async def test_the_agent_receives_local_times(informed: AssistantApp, backend: ScriptedBackend) -> None:
    backend.answers[:] = [{"reply": "Nothing failed."}]
    await ask(informed, json.dumps({**json.loads(question("Today?")), "time_zone": "Europe/Paris"}).encode())
    observed = backend.requests[-1].input_payload["observations"][0]["text"]  # type: ignore[index]
    assert "2026-12-22T03:00:00+01:00 | managers | tick" in observed and "2026-12-22T02:00:00Z" not in observed


def test_the_guide_explains_every_technical_code_and_run_status() -> None:
    worker = Path(__file__).parents[1] / "agentengine/agent/infrastructure/worker.py"
    guide = GUIDE.read_text(encoding="utf-8")
    line = next(line for line in guide.splitlines() if line.startswith("- Technical code"))
    raised = set(re.findall(r"WorkerFailure\((2\d)\)", worker.read_text(encoding="utf-8")))
    assert raised and raised <= set(re.findall(r"\b2\d\b", line))
    assert all(f"`{status}`" in guide for status in get_args(RunStatus))


@pytest_asyncio.fixture()
async def informed(tmp_path: Path, backend: ScriptedBackend) -> AsyncIterator[AssistantApp]:
    """The assistant connected to the fake instances."""
    built = build({**ENV, "ASSISTANT_DB": str(tmp_path / "informed.sqlite")}, backend)
    built._workflows = {WORKFLOW_ID: {"3": assistant_workflow(("PROVIDER_KEY",), Observer(fake_instances()))}}  # type: ignore[dict-item]
    await built.start()
    yield AssistantApp(built, TOKEN)
    await built.stop()


@pytest.mark.asyncio
async def test_the_agent_reads_a_run_before_it_answers(informed: AssistantApp, backend: ScriptedBackend) -> None:
    wanted = {"instance": "managers", "submission": SUB}
    backend.answers[:] = [{"reply": "Reading.", "lookups": [wanted]}, {"reply": "Quota exhausted (code 27)."}]
    run = await ask(informed, question("Why did it fail?"))
    assert run["result"] == {"reply": "Quota exhausted (code 27).", "proposal": None, "sources": [{**wanted, "code": None}], "forgotten": 0}
    assert [step["key"] for step in run["steps"]] == ["overview", "answer-1", "look-up-1", "answer-2"]
    first, second = (request.input_payload for request in backend.requests)
    assert [item["title"] for item in first["observations"]] == ["overview"]  # type: ignore[attr-defined]
    assert '"code": 27' in second["observations"][1]["text"]  # type: ignore[index]
    assert (first["lookups_left"], second["lookups_left"]) == (ROUNDS, ROUNDS - 1)


@pytest.mark.asyncio
async def test_lookups_are_bounded_and_never_repeated(informed: AssistantApp, backend: ScriptedBackend) -> None:
    def looking(instance: str) -> dict[str, Any]:
        return {"reply": "Still looking.", "lookups": [{"instance": instance}]}

    backend.answers[:] = [looking("managers"), looking("watch"), looking("other")]
    run = await ask(informed, question("Everything?"))
    assert run["result"]["reply"] == "Still looking." and len(run["result"]["sources"]) == ROUNDS
    # A repeated reading announces an answer that would never come: asked once more, without lookups.
    backend.answers[:] = [looking("managers"), looking("managers"), {"reply": "The answer."}]
    result = (await ask(informed, question("Again?")))["result"]
    assert (result["reply"], len(result["sources"])) == ("The answer.", 1)
    assert backend.requests[-1].input_payload["lookups_left"] == 0


@pytest.mark.asyncio
async def test_prose_instead_of_json_is_retried_with_its_cause(engine: WorkflowAgentEngine, backend: ScriptedBackend) -> None:
    backend.answers[:] = ["This page shows your instances.", {"reply": "This page shows your instances."}]
    run = await ask(AssistantApp(engine, TOKEN), question("Explain this page."))
    assert run["result"]["reply"] == "This page shows your instances."
    assert [request.validation_errors for request in backend.requests] == [(), ("/: invalid_json",)]


def test_observations_are_left_out_after_the_messages() -> None:
    briefing = Briefing(messages=(Message(role="user", text="old"), Message(role="user", text="last")), workspace=Definitions(),
                        observations=tuple(Finding(title=str(n), text="x" * (INPUT_LIMIT // 2)) for n in range(3)))
    kept = fitted(briefing)
    assert kept is not None and [message.text for message in kept.messages] == ["last"]
    assert [finding.title for finding in kept.observations] == ["2"]


def test_the_python_example_of_the_guide_is_valid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    found = re.search(r"```python\n(.*?)```", GUIDE.read_text(encoding="utf-8"), re.S)
    assert found
    (tmp_path / "guide_flows.py").write_text(found[1])
    monkeypatch.syspath_prepend(tmp_path)
    import guide_flows  # type: ignore[import-not-found]

    reviewer = AgentDefinition(id="reviewer", engine="e", input_model=guide_flows.ReviewInput,
                               output_model=guide_flows.Review, quota=AgentQuota(timeout_ms=1000))
    (tmp_path / "agentengine_definitions.py").write_text("agents = {}\n")
    import agentengine_definitions  # type: ignore[import-not-found]

    monkeypatch.setitem(agentengine_definitions.agents, "reviewer", reviewer)
    calls: list[tuple[object, ...]] = []

    class Context:
        input = guide_flows.ReviewInput(diff="+1")

        class step:
            @staticmethod
            async def agent(*args: object) -> object:
                calls.append(args)
                return guide_flows.Review(approved=True, comments=())

    assert asyncio.run(guide_flows.review_flow(Context)).approved
    assert calls == [("review", reviewer, Context.input)]


@pytest.mark.parametrize(("change", "message"), [
    ({"ASSISTANT_MODEL": ""}, "ASSISTANT_MODEL"), ({"PROVIDER_KEY": ""}, "PROVIDER_KEY"), ({"ASSISTANT_PROVIDER": "acp"}, "ASSISTANT_PROVIDER")])
def test_incomplete_configuration_is_named(tmp_path: Path, change: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        build({**ENV, "ASSISTANT_DB": str(tmp_path / "db"), **change}, ScriptedBackend())


# --- Console host ---------------------------------------------------------------------------------------------

def console(assistant: Assistant | None, instances: Instances) -> App:
    return App(instances, Auth(CODE), {}, assistant=assistant)


def send(app: App, method: str, path: str, body: bytes = b"", signed: bool = True) -> tuple[int, Any]:
    signed_in = app.handle("POST", "/login", {}, f"code={CODE}".encode(), "10.0.0.1")
    headers = {"cookie": signed_in.headers["set-cookie"].split(";")[0]} if signed else {}
    response = app.handle(method, path, headers, body, "10.0.0.1")
    return response.status, json.loads(response.body)


@pytest.mark.asyncio
async def test_the_console_reaches_the_real_assistant_over_http(engine: WorkflowAgentEngine) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(AssistantApp(engine, TOKEN), asyncio.get_running_loop()))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        instances = Instances({"assistant": f"http://127.0.0.1:{server.server_port}"})
        app = console(Assistant(instances, "assistant", TOKEN), instances)

        async def call(*args: Any, **options: Any) -> tuple[int, Any]:
            return await asyncio.to_thread(send, app, *args, **options)

        assert await call("POST", "/api/assistant", question("Hello"), signed=False) == (401, {"error": "session expired"})
        assert await call("GET", "/api/assistant") == (200, {"ready": True})
        status, refused = await call("POST", "/api/assistant", b"{}")
        assert status == 400 and "messages" in refused["error"]
        status, started = await call("POST", "/api/assistant", question("Hello"))
        assert status == 202
        async with asyncio.timeout(10):
            while not (answer := (await call("GET", f"/api/assistant/{started['id']}"))[1])["done"]:
                await asyncio.sleep(0.02)
        assert answer["error"] is None and answer["answer"]["reply"] == "I propose a model."
        # The same run is visible with those of the other instances.
        status, detail = await call("GET", f"/api/runs/assistant/{started['id']}")
        assert status == 200 and detail["steps"][0]["key"] == "answer-1"
    finally:
        await asyncio.to_thread(server.shutdown)
        server.server_close()


@pytest.mark.parametrize(("run", "expected"), [
    ({"status": "queued"}, {"done": False, "error": None, "answer": None}),
    ({"status": "failed", "reason": "engine_failed"}, {"done": True, "error": "The assistant failed: engine_failed.", "answer": None}),
    ({"status": "timed_out"}, {"done": True, "error": "The assistant failed: timed_out.", "answer": None})])
def test_state_of_a_question(run: dict[str, Any], expected: dict[str, Any]) -> None:
    instances = Instances({"a": "http://a"}, lambda url: run)
    assert send(console(Assistant(instances, "a", TOKEN), instances), "GET", f"/api/assistant/{SUB}") == (200, expected)


def test_an_unreachable_assistant_is_reported_without_its_token(capsys: pytest.CaptureFixture[str]) -> None:
    def fail(url: str, headers: dict[str, str], body: bytes) -> Any:
        raise urllib.error.HTTPError(url, 401, "no", None, io.BytesIO(b"{}"))  # type: ignore[arg-type]

    def down(url: str) -> Any:
        raise OSError("refused")

    instances = Instances({"a": "http://a"}, down)
    app = console(Assistant(instances, "a", TOKEN, fail), instances)
    assert send(app, "POST", "/api/assistant", b"{}") == (502, {"error": "the assistant answered 401"})
    assert send(app, "GET", f"/api/assistant/{SUB}") == (502, {"error": "the assistant is unreachable"})
    assert TOKEN not in capsys.readouterr().out


def test_console_without_assistant() -> None:
    instances = Instances({"a": "http://a"}, lambda url: {})
    app = console(None, instances)
    assert send(app, "GET", "/api/assistant") == (200, {"ready": False})
    assert send(app, "POST", "/api/assistant", b"{}")[0] == 405
    for name, token in (("other", TOKEN), ("a", "")):
        with pytest.raises(ValueError):
            Assistant(instances, name, token)


def test_answer_schema_accepts_a_reply_alone() -> None:
    assert Answer.model_validate_json('{"reply": "Nothing to change."}').proposal is None
