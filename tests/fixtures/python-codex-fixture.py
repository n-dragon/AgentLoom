#!/usr/bin/env python3
"""Deterministic CLI fixture. No provider, network, credentials or external effects."""
import json
import sys
import time

if "--version" in sys.argv:
    print("fixture-1.0")
    raise SystemExit(0)
if sys.argv[1:3] != ["exec", "--json"]:
    raise SystemExit(2)

prompt = json.loads(sys.argv[-1])
if prompt.get("input", {}).get("source") == "slow":
    time.sleep(30)  # A real Pod can be force-stopped while its CLI is still running.
elif prompt.get("input", {}).get("source") == "resume":
    time.sleep(7)  # Durable reattachment after orchestrator restart.

elif prompt.get("input", {}).get("source") == "workspace":
    # 524: the engine starts in the prepared workspace, after inputs and preparation.
    from pathlib import Path
    work = Path(sys.argv[sys.argv.index("-C") + 1])
    if (str(work) != "/workspace" or Path.cwd() != work
            or (work / "skills/review/SKILL.md").read_text() != "review"
            or (work / "prepared.txt").read_text() != "review"):
        raise SystemExit(3)

print(json.dumps({
    "type": "item.completed",
    "item": {"type": "agent_message", "text": json.dumps({"approved": True})}
}))
print(json.dumps({"type": "turn.completed"}))
