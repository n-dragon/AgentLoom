"""Codex `app-server` client of the worker, for steerable attempts (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).

Used only when the engine opts into steering (`EngineConfig(steer=True)`); the
default Codex path stays `codex exec --json`. The worker opens one thread,
starts one turn with the prompt, and hands each steering message to the running
turn with `turn/steer` (`expectedTurnId` set, so a message never lands in
another turn). A message received when no turn is active, or refused because
the turn just ended, starts the next turn of the same thread. The final text is
the last agent message of the last turn.

Wire format: JSON-RPC 2.0 messages, one per line, without the `jsonrpc` member.
shortcut: written from the published protocol (`initialize`, `thread/start`,
`turn/start`, `turn/steer`, `item/*`, `turn/completed`), not yet run against a
pinned Codex release: parity is shown with a simulated server only.
"""
from __future__ import annotations

import json
import os
import selectors
import subprocess
from typing import Callable

MAX_MESSAGE = 2_097_152
POLL_S = 0.2


class CodexAppError(Exception):
    """Stable failure class; never carries agent output.

    `kind`: protocol, closed, oversized, failed (turn failed), cancelled (turn interrupted).
    """

    def __init__(self, kind: str):
        self.kind = kind
        super().__init__(kind)


# app-server item types -> the `codex exec --json` shapes read by the tool observer.
_TOOL_ITEMS = {"commandExecution": "command_execution", "mcpToolCall": "function_call", "webSearch": "web_search"}


class CodexAppClient:
    def __init__(
        self, process: subprocess.Popen[bytes], *,
        take: Callable[[], list[str]], close: Callable[[], list[str]],
        on_event: Callable[[dict[str, object]], None] | None = None,
        on_applied: Callable[[int], None] | None = None,
        output_limit: int = 67_108_864,
    ):
        if process.stdin is None or process.stdout is None:
            raise CodexAppError("protocol")
        self._process = process
        self._take, self._close = take, close
        self._on_event, self._on_applied = on_event, on_applied
        self._limit = output_limit
        self._received = 0
        self._buffer = bytearray()
        self._next_id = 0
        self._selector = selectors.DefaultSelector()
        self._selector.register(process.stdout, selectors.EVENT_READ)
        self._thread: str | None = None
        self._turn: str | None = None
        self._turn_status: str | None = None
        self._last_message: str | None = None
        self._pending: list[str] = []
        self._applied = 0
        self._carried = 0  # steering messages in the running turn, prompt excluded

    # -- transport ---------------------------------------------------------
    def _send(self, message: dict[str, object]) -> None:
        assert self._process.stdin is not None
        try:
            self._process.stdin.write(
                json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode() + b"\n")
            self._process.stdin.flush()
        except (OSError, ValueError):
            raise CodexAppError("closed") from None

    def _read(self, timeout: float | None) -> dict[str, object] | None:
        """Next message, or None when `timeout` elapsed first."""
        assert self._process.stdout is not None
        while True:
            end = self._buffer.find(b"\n")
            if end >= 0:
                line = bytes(self._buffer[:end])
                del self._buffer[:end + 1]
                if not line.strip():
                    continue
                try:
                    value: object = json.loads(line)
                except (ValueError, RecursionError):
                    raise CodexAppError("protocol") from None
                if not isinstance(value, dict):
                    raise CodexAppError("protocol")
                return value
            if len(self._buffer) > MAX_MESSAGE:
                raise CodexAppError("oversized")
            if not self._selector.select(timeout):
                return None
            piece = os.read(self._process.stdout.fileno(), 65_536)
            if not piece:
                raise CodexAppError("closed")
            self._received += len(piece)
            if self._received > self._limit:
                raise CodexAppError("oversized")
            self._buffer.extend(piece)

    def request(self, method: str, params: dict[str, object], *, refusable: bool = False) -> dict[str, object]:
        """Send a request; serve notifications and server requests until its answer.

        An error answer is a protocol failure, or `_Refused` when `refusable`."""
        self._next_id += 1
        identity = self._next_id
        self._send({"id": identity, "method": method, "params": params})
        while True:
            message = self._read(None)
            assert message is not None
            if "method" in message:
                self._incoming(message)
            elif message.get("id") == identity:
                if message.get("error") is not None:
                    if refusable:
                        raise _Refused()
                    raise CodexAppError("protocol")
                result = message.get("result")
                if not isinstance(result, dict):
                    raise CodexAppError("protocol")
                return result

    # -- server -> client --------------------------------------------------
    def _incoming(self, message: dict[str, object]) -> None:
        method, params = message.get("method"), message.get("params")
        params = params if isinstance(params, dict) else {}
        if "id" in message:
            if isinstance(method, str) and method.endswith("/requestApproval"):
                # approvalPolicy "never" asks nothing; anything asked anyway is declined.
                self._send({"id": message["id"], "result": {"decision": "decline"}})
            else:
                self._send({"id": message["id"], "error": {"code": -32601, "message": "Method not found"}})
            return
        item = params.get("item")
        if method in ("item/started", "item/completed") and isinstance(item, dict):
            if item.get("type") == "agentMessage" and method == "item/completed" \
                    and isinstance(item.get("text"), str):
                self._last_message = item["text"]
            kind = _TOOL_ITEMS.get(str(item.get("type")))
            if kind is not None and self._on_event is not None:
                status = item.get("status")
                self._on_event({
                    "type": method.replace("/", "."),
                    "item": {"type": kind, "id": item.get("id"),
                             "name": item.get("tool") if kind == "function_call" else None,
                             "status": "completed" if status == "completed" else status},
                })
            return
        turn = params.get("turn")
        if method == "turn/started" and isinstance(turn, dict) and isinstance(turn.get("id"), str):
            self._turn = turn["id"]
        elif method == "turn/completed" and isinstance(turn, dict):
            status = turn.get("status")
            self._turn_status = status if isinstance(status, str) else "failed"

    # -- one attempt -------------------------------------------------------
    def run(self, *, cwd: str, prompt: str, model: str, sandbox: str) -> str:
        self.request("initialize", {"clientInfo": {"name": "agentengine", "title": "AgentEngine", "version": "1"}})
        self._send({"method": "initialized", "params": {}})
        thread = self.request("thread/start", {
            "model": model, "cwd": cwd, "approvalPolicy": "never", "sandbox": sandbox,
        }).get("thread")
        if not isinstance(thread, dict) or not isinstance(thread.get("id"), str):
            raise CodexAppError("protocol")
        self._thread = thread["id"]
        texts, steers = [prompt], 0
        while texts:
            self._carried = steers
            self._run_turn(texts)
            # Confirmed only once the turn that carries them completed (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)).
            self._applied_now(self._carried)
            texts = self._pending + self._take()
            self._pending = []
            if not texts:
                texts = self._close()
            steers = len(texts)
        if not self._last_message:
            raise CodexAppError("failed")
        return self._last_message

    def _run_turn(self, texts: list[str]) -> None:
        self._turn, self._turn_status, self._last_message = None, None, None
        started = self.request("turn/start", {"threadId": self._thread, "input": _input(texts)})
        turn = started.get("turn")
        if isinstance(turn, dict) and isinstance(turn.get("id"), str):
            self._turn = turn["id"]
        while self._status() is None:
            message = self._read(POLL_S)
            if message is not None:
                if "method" in message:
                    self._incoming(message)
                continue
            if self._turn is not None:
                self._steer(self._take())
        status = self._status()  # set by `_incoming`, read through a call for mypy
        if status == "interrupted":
            raise CodexAppError("cancelled")
        if status != "completed":
            raise CodexAppError("failed")

    def _status(self) -> str | None:
        return self._turn_status

    def _steer(self, messages: list[str]) -> None:
        if not messages:
            return
        try:
            self.request("turn/steer", {
                "threadId": self._thread, "expectedTurnId": self._turn, "input": _input(messages),
            }, refusable=True)
        except _Refused:
            # No active turn any more: kept for the next turn of the thread.
            self._pending.extend(messages)
            return
        self._carried += len(messages)

    def _applied_now(self, count: int) -> None:
        if count and self._on_applied is not None:
            self._applied += count
            self._on_applied(self._applied)


class _Refused(Exception):
    """The server answered a request with an error."""


def _input(texts: list[str]) -> list[dict[str, object]]:
    return [{"type": "text", "text": text} for text in texts]
