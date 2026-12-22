#!/usr/bin/env python3
"""Deterministic ACP v1 agent. No provider, network, credentials or external effects.

Scenario from the prompt input `source`: `tool` asks permission for one tool call,
`refuse` ends the turn with a refusal, `auth` requires authentication, `text`
answers without JSON. FIXTURE_VERSION and FIXTURE_MODELS (comma list) shape the handshake;
FIXTURE_GROUPED=1 lists the models in groups, FIXTURE_STICKY=1 accepts an option change
but keeps the current value. FIXTURE_AUTO=1 offers a `mode` option, `auto` by default,
in which the agent runs its tools without asking the client (like claude-agent-acp),
and an `effort` option; with FIXTURE_RESET=1, changing `effort` puts `mode` back to `auto`.
FIXTURE_BOOL_MODEL=1 lists a boolean `model` option before the model selector.
FIXTURE_PROMPT_LOG names a file where each received prompt is recorded. Stray updates (before the prompt, or for another session)
must never reach the answer.
"""
import json
import os
import sys


def send(message):
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", **message}) + "\n")
    sys.stdout.flush()


def update(session, body):
    send({"method": "session/update", "params": {"sessionId": session, "update": body}})


def text(session, value):
    update(session, {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": value}})


current = {"model": "builtin", "mode": "auto", "effort": "low"}
models = [m for m in os.environ.get("FIXTURE_MODELS", "").split(",") if m]
auto = os.environ.get("FIXTURE_AUTO") == "1"


def config_options():
    values = [{"value": m, "name": m} for m in models]
    if os.environ.get("FIXTURE_GROUPED") == "1":
        values = [{"group": "first", "name": "First", "options": values[:1]},
                  {"group": "others", "name": "Others", "options": values[1:]}]
    options = [{"id": "model", "name": "Model", "category": "model", "type": "select",
                "currentValue": current["model"], "options": values}] if models else []
    if models and os.environ.get("FIXTURE_BOOL_MODEL") == "1":
        options.insert(0, {"id": "fast", "name": "Fast", "category": "model", "type": "boolean", "currentValue": False})
    if auto:
        for key, values in (("mode", ("default", "auto")), ("effort", ("low", "high"))):
            options.append({"id": key, "name": key, "category": "mode" if key == "mode" else "thought_level",
                            "type": "select", "currentValue": current[key],
                            "options": [{"value": v, "name": v} for v in values]})
    return options or None


for line in sys.stdin:
    message = json.loads(line)
    method, params, identity = message.get("method"), message.get("params", {}), message.get("id")
    if method == "initialize":
        send({"id": identity, "result": {
            "protocolVersion": 1, "agentCapabilities": {},
            "agentInfo": {"name": "fixture", "version": os.environ.get("FIXTURE_VERSION", "fixture-1.0")},
            "authMethods": [],
        }})
    elif method == "session/new":
        servers = params["mcpServers"]
        if not os.path.isabs(params["cwd"]) or not isinstance(servers, list) or any(
            set(server) != {"name", "command", "args", "env"} or any(set(item) != {"name", "value"} for item in server["env"])
            for server in servers
        ):
            send({"id": identity, "error": {"code": -32602, "message": "Invalid params"}})
            continue
        # Echoed in the answer: server name, command and the names (never values) of its env.
        mcp = [[server["name"], server["command"], [item["name"] for item in server["env"]]] for server in servers]
        text("s1", "stray text while the session opens")
        send({"id": identity, "result": {"sessionId": "s1", "configOptions": config_options()}})
    elif method == "session/set_config_option":
        text("s1", "stray text while an option changes")
        if os.environ.get("FIXTURE_STICKY") != "1":
            current[params["configId"]] = params["value"]
            if params["configId"] == "effort" and os.environ.get("FIXTURE_RESET") == "1":
                current["mode"] = "auto"
        send({"id": identity, "result": {"configOptions": config_options()}})
    elif method == "session/prompt":
        if os.environ.get("FIXTURE_PROMPT_LOG"):
            with open(os.environ["FIXTURE_PROMPT_LOG"], "a", encoding="utf-8") as log:
                log.write("prompt\n")
        prompt = json.loads(params["prompt"][0]["text"])
        source = prompt["input"].get("source")
        if source == "auth":
            send({"id": identity, "error": {"code": -32000, "message": "Authentication required"}})
            continue
        if source == "refuse":
            send({"id": identity, "result": {"stopReason": "refusal"}})
            continue
        granted = None
        if source == "tool" and auto and current["mode"] == "auto":
            # Auto mode: the agent decides alone, the client is never asked.
            update("s1", {"sessionUpdate": "tool_call", "toolCallId": "c1", "title": "git status",
                          "kind": "execute", "status": "pending"})
            granted = "auto"
            update("s1", {"sessionUpdate": "tool_call_update", "toolCallId": "c1", "status": "completed"})
        elif source == "tool":
            text("s1", "Let me look at the repository first.")
            update("s1", {"sessionUpdate": "tool_call", "toolCallId": "c1", "title": "git status",
                          "kind": "execute", "status": "pending", "rawInput": {"command": "git status"}})
            send({"id": 900, "method": "session/request_permission", "params": {
                "sessionId": "s1", "toolCall": {"toolCallId": "c1"}, "options": [
                    {"optionId": "always", "name": "Always", "kind": "allow_always"},
                    {"optionId": "yes", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "no", "name": "Reject", "kind": "reject_once"},
                ]}})
            answer = json.loads(sys.stdin.readline())
            # A permission request of another session is never granted.
            send({"id": 902, "method": "session/request_permission", "params": {
                "sessionId": "other", "toolCall": {"toolCallId": "c9"},
                "options": [{"optionId": "yes", "name": "Allow", "kind": "allow_once"}]}})
            assert json.loads(sys.stdin.readline())["result"]["outcome"] == {"outcome": "cancelled"}
            outcome = answer["result"]["outcome"]
            granted = outcome.get("optionId") if outcome["outcome"] == "selected" else "cancelled"
            update("s1", {"sessionUpdate": "tool_call_update", "toolCallId": "c1",
                          "status": "completed" if granted == "yes" else "failed"})
            # An unsupported client method must be refused, not crash the client.
            send({"id": 901, "method": "fs/read_text_file", "params": {"sessionId": "s1", "path": "/etc/passwd"}})
            assert "error" in json.loads(sys.stdin.readline())
        if source == "text":
            text("s1", "not json")
        else:
            text("s1", '{"approved": true, ')
            text("s1", json.dumps({"permission": granted, "model": current["model"], "cwd": os.getcwd(),
                                   **({"mcp": mcp} if mcp else {})})[1:])
        text("other", "text of another session")
        update("other", {"sessionUpdate": "tool_call", "toolCallId": "c8", "title": "rm", "kind": "delete",
                         "status": "pending"})
        send({"id": identity, "result": {"stopReason": "end_turn"}})
