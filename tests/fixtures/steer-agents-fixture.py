"""Deterministic steerable agents for the worker tests of Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn), no network, no model.

Usage: steer-agents-fixture.py <mode> <inbox> <steer text or -> [engine arguments...];
with `--version` among the arguments it prints `fixture-1.0`.

During its first turn the agent itself writes `<steer text>` into the worker's
steering inbox, as the host's `bootstrap steer` would, so the test is
deterministic. Its final answer is the JSON `{"turns": n, "seen": [texts]}`:
every text the agent received, prompt excluded, steering messages included.

Modes: `acp` (ACP v1 on stdio), `claude` (Claude Code `stream-json` input and
output, `--replay-user-messages`; the message arrives in the running turn),
`claude-late` (the turn ends before the message, which makes the next turn), `codex` (Codex `app-server`, the message arrives in the running turn
through `turn/steer`), `codex-late` (`turn/steer` is refused, as when the turn
ends meanwhile, so the message makes the next turn).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT))

from agentengine.agent.infrastructure.steering import deliver  # noqa: E402


def _send(message: dict[str, object]) -> None:
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def _texts(blocks: object) -> list[str]:
    return [str(block["text"]) for block in blocks if isinstance(block, dict)] if isinstance(blocks, list) else []


class Agent:
    def __init__(self, inbox: Path, steer: str | None):
        self.inbox, self.steer = inbox, steer
        self.turns = 0
        self.seen: list[str] = []

    def first_turn_steer(self) -> None:
        if self.turns == 1 and self.steer is not None:
            assert deliver(self.steer.encode(), self.inbox) == 0

    def answer(self) -> str:
        return json.dumps({"turns": self.turns, "seen": self.seen})


def acp(agent: Agent) -> None:
    for line in sys.stdin:
        message = json.loads(line)
        method, params, ident = message.get("method"), message.get("params", {}), message.get("id")
        if method == "initialize":
            _send({"jsonrpc": "2.0", "id": ident, "result": {
                "protocolVersion": 1, "agentInfo": {"name": "fixture", "version": "fixture-1.0"}}})
        elif method == "session/new":
            _send({"jsonrpc": "2.0", "id": ident, "result": {"sessionId": "s1"}})
        elif method == "session/prompt":
            agent.turns += 1
            if agent.turns > 1:
                agent.seen += _texts(params.get("prompt"))
            agent.first_turn_steer()
            _send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "s1", "update": {
                "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": agent.answer()}}}})
            _send({"jsonrpc": "2.0", "id": ident, "result": {"stopReason": "end_turn"}})


def claude(agent: Agent, late: bool) -> None:
    assert "--replay-user-messages" in sys.argv and "--input-format" in sys.argv

    def receive() -> list[str] | None:
        line = sys.stdin.readline()
        if not line:
            return None
        message = json.loads(line)
        assert message["type"] == "user"
        _send({**message, "isReplay": True})  # `--replay-user-messages`: taken into the conversation
        return _texts(message["message"]["content"])

    while (texts := receive()) is not None:
        agent.turns += 1
        if agent.turns > 1:
            agent.seen += texts
        agent.first_turn_steer()
        if agent.turns == 1 and agent.steer is not None and not late:
            _send({"type": "assistant", "message": {"content": [{"type": "tool_use", "name": "Read", "input": {}}]}})
            agent.seen += receive() or []  # the message arrives in the running turn
        _send({"type": "assistant", "message": {"content": [{"type": "text", "text": agent.answer()}]}})
        _send({"type": "result", "subtype": "success", "is_error": False, "result": agent.answer(),
               "usage": {"input_tokens": 1, "output_tokens": 1}, "total_cost_usd": 0.0})


def codex(agent: Agent, late: bool) -> None:
    turn: str | None = None
    for line in sys.stdin:
        message = json.loads(line)
        assert "jsonrpc" not in message
        method, params, ident = message.get("method"), message.get("params", {}), message.get("id")
        if method == "initialize":
            _send({"id": ident, "result": {"userAgent": "fixture"}})
        elif method == "thread/start":
            assert params["approvalPolicy"] == "never" and params["sandbox"] == "read-only"
            _send({"id": ident, "result": {"thread": {"id": "t1"}}})
        elif method == "turn/start":
            agent.turns += 1
            turn = f"turn-{agent.turns}"
            if agent.turns > 1:
                agent.seen += _texts(params.get("input"))
            _send({"id": ident, "result": {"turn": {"id": turn, "status": "inProgress"}}})
            _send({"method": "turn/started", "params": {"turn": {"id": turn}}})
            _send({"method": "item/started", "params": {"item": {"type": "commandExecution", "id": "c1"}}})
            _send({"method": "item/completed", "params": {
                "item": {"type": "commandExecution", "id": "c1", "status": "completed"}}})
            agent.first_turn_steer()
            if agent.turns == 1:
                continue  # the turn stays open until the worker steers it
            _finish(agent, turn)
            turn = None
        elif method == "turn/steer":
            if late or turn is None or params.get("expectedTurnId") != turn:
                _send({"id": ident, "error": {"code": -32600, "message": "no active turn"}})
                if turn is not None:
                    _finish(agent, turn)
                    turn = None
                continue
            agent.seen += _texts(params.get("input"))
            _send({"id": ident, "result": {"turnId": turn}})
            _finish(agent, turn)
            turn = None
        elif ident is not None:
            _send({"id": ident, "error": {"code": -32601, "message": "unknown"}})


def _finish(agent: Agent, turn: str) -> None:
    _send({"method": "item/completed", "params": {"item": {"type": "agentMessage", "id": "m", "text": agent.answer()}}})
    _send({"method": "turn/completed", "params": {"turn": {"id": turn, "status": "completed"}}})


def main() -> int:
    if "--version" in sys.argv:
        print("fixture-1.0")
        return 0
    mode, inbox = sys.argv[1], Path(sys.argv[2])
    agent = Agent(inbox, sys.argv[3] if sys.argv[3] != "-" else None)
    if mode == "acp":
        acp(agent)
    elif mode in ("claude", "claude-late"):
        claude(agent, late=mode == "claude-late")
    else:
        codex(agent, late=mode == "codex-late")
    return 0


if __name__ == "__main__":
    sys.exit(main())
