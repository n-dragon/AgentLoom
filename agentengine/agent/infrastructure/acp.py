"""Agent Client Protocol (ACP) client of the worker (Moteur ACP (Agent Client Protocol) : le worker devient client ACP).

The worker is the ACP *client*: it starts an agent that speaks ACP v1 (JSON-RPC
2.0, one JSON message per line on stdio), opens one session, sends one prompt
and collects the final assistant message. The agent asks the client before
acting: permission requests are answered here, by policy, never by the engine.
"""
from __future__ import annotations

import json
import subprocess
from typing import Callable, Literal, Mapping, Sequence

PROTOCOL_VERSION = 1
MAX_MESSAGE = 2_097_152
AUTH_REQUIRED = -32000
PermissionPolicy = Literal["reject", "allow"]


class AcpError(Exception):
    """Stable failure class; never carries agent output.

    `kind`: protocol (malformed or unexpected message), closed (agent exited),
    oversized, auth, version, model, config (session option not applied),
    refused (turn not completed), cancelled.
    """

    def __init__(self, kind: str):
        self.kind = kind
        super().__init__(kind)


class AcpClient:
    def __init__(
        self, process: subprocess.Popen[bytes], *,
        permission_policy: PermissionPolicy = "reject",
        on_update: Callable[[dict[str, object]], None] | None = None,
        on_permission: Callable[[dict[str, object], str], None] | None = None,
        output_limit: int = 67_108_864,
    ):
        if process.stdin is None or process.stdout is None:
            raise AcpError("protocol")
        self._process = process
        self._policy = permission_policy
        self._on_update = on_update
        self._on_permission = on_permission
        self._limit = output_limit
        self._received = 0
        self._next_id = 0
        self._message: list[str] = []
        self._message_closed = False
        # Updates count only for the session of this attempt, while its prompt is in flight.
        self._turn: str | None = None

    # -- transport ---------------------------------------------------------
    def _send(self, message: dict[str, object]) -> None:
        assert self._process.stdin is not None
        try:
            self._process.stdin.write(
                json.dumps({"jsonrpc": "2.0", **message}, separators=(",", ":"), ensure_ascii=False).encode()
                + b"\n")
            self._process.stdin.flush()
        except (OSError, ValueError):
            raise AcpError("closed") from None

    def _read(self) -> dict[str, object]:
        assert self._process.stdout is not None
        while True:
            line = self._process.stdout.readline(MAX_MESSAGE + 1)
            if not line:
                raise AcpError("closed")
            self._received += len(line)
            if len(line) > MAX_MESSAGE or self._received > self._limit:
                raise AcpError("oversized")
            if not line.strip():
                continue
            try:
                value: object = json.loads(line)
            except (ValueError, RecursionError):
                raise AcpError("protocol") from None
            if not isinstance(value, dict) or value.get("jsonrpc") != "2.0":
                raise AcpError("protocol")
            return value

    def request(self, method: str, params: dict[str, object]) -> dict[str, object]:
        """Send a request and serve the agent's own requests until its response arrives."""
        self._next_id += 1
        identity = self._next_id
        self._send({"id": identity, "method": method, "params": params})
        while True:
            message = self._read()
            if "method" in message:
                self._incoming(message)
            elif message.get("id") == identity:
                error = message.get("error")
                if error is not None:
                    code = error.get("code") if isinstance(error, dict) else None
                    raise AcpError("auth" if code == AUTH_REQUIRED else "protocol")
                result = message.get("result")
                if not isinstance(result, dict):
                    raise AcpError("protocol")
                return result
            # A response to an unknown id is ignored: it cannot be ours.

    # -- agent -> client ---------------------------------------------------
    def _incoming(self, message: dict[str, object]) -> None:
        method, params = message.get("method"), message.get("params")
        params = params if isinstance(params, dict) else {}
        if "id" not in message:
            update = params.get("update")
            if method == "session/update" and self._in_turn(params) and isinstance(update, dict):
                self._update(update)
            return
        if method == "session/request_permission":
            # A request outside the active turn is never granted nor recorded: it is not this attempt's.
            outcome = self._decide(params) if self._in_turn(params) else {"outcome": "cancelled"}
            self._send({"id": message["id"], "result": {"outcome": outcome}})
        else:
            # No client capability is advertised: files and terminals stay the agent's own tools.
            self._send({"id": message["id"], "error": {"code": -32601, "message": "Method not found"}})

    def _in_turn(self, params: dict[str, object]) -> bool:
        return self._turn is not None and params.get("sessionId") == self._turn

    def _decide(self, params: dict[str, object]) -> dict[str, object]:
        wanted = "allow_once" if self._policy == "allow" else "reject_once"
        options = params.get("options")
        chosen: str | None = None
        for option in options if isinstance(options, list) else ():
            if isinstance(option, dict) and option.get("kind") == wanted and isinstance(option.get("optionId"), str):
                chosen = option["optionId"]
                break
        granted = chosen is not None and self._policy == "allow"
        if self._on_permission is not None:
            call = params.get("toolCall")
            self._on_permission(call if isinstance(call, dict) else {}, "granted" if granted else "denied")
        # Without a matching option, never fall back to a broader one: cancel the request.
        return {"outcome": "selected", "optionId": chosen} if chosen is not None else {"outcome": "cancelled"}

    def _update(self, update: dict[str, object]) -> None:
        kind = update.get("sessionUpdate")
        if kind == "agent_message_chunk":
            content = update.get("content")
            if isinstance(content, dict) and content.get("type") == "text" and isinstance(content.get("text"), str):
                if self._message_closed:
                    self._message, self._message_closed = [], False
                self._message.append(content["text"])
        elif kind in ("tool_call", "tool_call_update", "agent_thought_chunk", "user_message_chunk"):
            # The final answer is the last uninterrupted run of assistant text.
            self._message_closed = bool(self._message)
        if self._on_update is not None:
            self._on_update(update)

    # -- one attempt -------------------------------------------------------
    def run(
        self, *, cwd: str, prompt: str, model: str, expected_version: str,
        session_config: Mapping[str, str] | None = None,
        mcp_servers: Sequence[Mapping[str, object]] = (),
        follow_up: Callable[[], list[str]] | None = None,
    ) -> str:
        """initialize → session/new → (model, options) → session/prompt; returns the final assistant text.

        `session_config` maps session config option ids to values (e.g. `{"mode": "default"}`
        so that the agent asks before acting); each one is applied and verified before the prompt.
        `follow_up` (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)) is asked at each turn boundary for the steering messages received
        meanwhile; each non-empty answer is sent as the next prompt of the same session, and
        the final text is that of the last turn.
        """
        hello = self.request("initialize", {
            "protocolVersion": PROTOCOL_VERSION,
            "clientCapabilities": {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False},
            "clientInfo": {"name": "agentengine", "version": "1"},
        })
        info = hello.get("agentInfo")
        if (hello.get("protocolVersion") != PROTOCOL_VERSION or not isinstance(info, dict)
                or info.get("version") != expected_version):
            raise AcpError("version")
        # stdio servers only: every ACP agent must support them.
        session = self.request("session/new", {"cwd": cwd, "mcpServers": list(mcp_servers)})
        session_id = session.get("sessionId")
        if not isinstance(session_id, str) or not session_id:
            raise AcpError("protocol")
        self._configure(session_id, session.get("configOptions"), model, dict(session_config or {}))
        texts = [prompt]
        while texts:
            self._prompt(session_id, texts)
            texts = follow_up() if follow_up is not None else []
        return "".join(self._message)

    def _prompt(self, session_id: str, texts: list[str]) -> None:
        """One turn; its assistant text is left in `_message`."""
        self._message, self._message_closed, self._turn = [], False, session_id
        try:
            done = self.request("session/prompt", {
                "sessionId": session_id, "prompt": [{"type": "text", "text": text} for text in texts],
            })
        finally:
            self._turn = None
        reason = done.get("stopReason")
        if reason == "cancelled":
            raise AcpError("cancelled")
        if reason != "end_turn":
            raise AcpError("refused")

    def _configure(self, session_id: str, options: object, model: str, config: dict[str, str]) -> None:
        """Apply the model and the engine's session options, then check them all together.

        The agent's mode is never implicit: when the agent offers a `mode` option, the
        engine must choose it, since a mode such as `auto` acts without asking the client
        and would bypass the permission policy.
        """
        wanted: dict[str, tuple[str, str]] = {}  # option id -> (value, failure kind)
        if model != "default":
            option = _model_option(options)
            if option is None:
                raise AcpError("model")
            wanted[str(option["id"])] = (model, "model")
        for config_id, value in config.items():
            option = _option(options, config_id)
            # The model is chosen by the model definition only, never by a session option.
            if option is None or option.get("category") == "model":
                raise AcpError("config")
            wanted[config_id] = (value, "config")
        if any(item.get("category") == "mode" and item.get("id") not in wanted for item in _items(options)):
            raise AcpError("config")
        for config_id, (value, failure) in wanted.items():
            options = self._set_option(session_id, _option(options, config_id), value, failure=failure)
        # A later change may reset an earlier one: every value must hold in the final set.
        for config_id, (value, failure) in wanted.items():
            current = _option(options, config_id)
            if current is None or current.get("currentValue") != value:
                raise AcpError(failure)

    def _set_option(
        self, session_id: str, option: dict[str, object] | None, value: str, *, failure: str,
    ) -> object:
        """Set one `select` option the agent offers, and check the value it reports as current.

        A value the agent does not offer, or a success that leaves another value current,
        fails the attempt before any prompt. Returns the agent's full set of options.
        """
        if option is None or option.get("type", "select") != "select" or value not in _select_values(option):
            raise AcpError(failure)
        configured = self.request("session/set_config_option", {
            "sessionId": session_id, "configId": option["id"], "value": value,
        })
        options = configured.get("configOptions")
        applied = _option(options, str(option["id"]))
        if applied is None or applied.get("currentValue") != value:
            raise AcpError(failure)
        return options


def _items(value: object) -> list[dict[str, object]]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _option(options: object, config_id: str) -> dict[str, object] | None:
    return next((item for item in _items(options) if item.get("id") == config_id), None)


def _model_option(options: object) -> dict[str, object] | None:
    """The first `select` config option of category `model`, as ACP v1 orders them by priority."""
    for option in _items(options):
        if option.get("category") == "model" and option.get("type", "select") == "select" \
                and isinstance(option.get("id"), str):
            return option
    return None


def _select_values(option: dict[str, object]) -> set[str]:
    """Values of a `select` option, flat (`options[].value`) or grouped (`options[].options[].value`)."""
    values: set[str] = set()
    for item in _items(option.get("options")):
        for value in _items(item.get("options")) if "group" in item else (item,):
            if isinstance(value.get("value"), str):
                values.add(str(value["value"]))
    return values
