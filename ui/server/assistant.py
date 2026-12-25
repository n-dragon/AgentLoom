"""The configuration assistant: one of the instances, which also accepts `POST /runs` (contract in ui/assistant/app.py)."""
from __future__ import annotations

import json
import urllib.request
from collections.abc import Callable
from typing import Any

from .instances import Instances

Post = Callable[[str, dict[str, str], bytes], Any]
RUNNING = ("pending", "queued", "running")


def http_post(url: str, headers: dict[str, str], body: bytes) -> Any:
    request = urllib.request.Request(url, data=body, headers={"content-type": "application/json", **headers})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read(65_536))


class Assistant:
    def __init__(self, instances: Instances, name: str, token: str, post: Post = http_post):
        if name not in instances.urls:
            raise ValueError(f"the assistant {name!r} is not one of the instances")
        if not token:
            raise ValueError("the assistant needs a token")
        self._instances, self._name, self._token, self._post = instances, name, token, post

    def ask(self, question: bytes) -> str:
        """Starts a run and returns its submission."""
        answer = self._post(self._instances.urls[self._name] + "/runs", {"authorization": f"Bearer {self._token}"}, question)
        return str(answer["submission"])

    def answer(self, submission: str) -> dict[str, Any]:
        """`{"done", "error", "answer"}`."""
        run = self._instances.run(self._name, submission)
        status = str(run.get("status"))
        if status in RUNNING:
            return {"done": False, "error": None, "answer": None}
        if status == "completed":
            return {"done": True, "error": None, "answer": run["result"]}
        return {"done": True, "error": f"The assistant failed: {run.get('reason') or status}.", "answer": None}
