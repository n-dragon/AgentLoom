"""One access code, exchanged for a signed session cookie. Failed logins are rate limited."""
from __future__ import annotations

import hashlib
import hmac
import secrets
import threading
import time
from collections import deque
from collections.abc import Callable

SESSION_TTL = 7 * 24 * 3600
FAIL_WINDOW = 15 * 60
FAIL_PER_IP = 5
FAIL_GLOBAL = 30


class Auth:
    """The signing key derives from the code: changing the code invalidates every session."""

    def __init__(self, code: str, now: Callable[[], float] = time.time):
        if len(code) < 12:
            raise ValueError("the access code must have at least 12 characters")
        self._code = hashlib.sha256(code.encode()).digest()
        self._key = hashlib.sha256(b"agentengine-console-session\0" + code.encode()).digest()
        self._now = now
        self._fails: dict[str, deque[float]] = {}
        self._all: deque[float] = deque()
        self._lock = threading.Lock()

    def _sign(self, payload: str) -> str:
        return hmac.new(self._key, payload.encode(), hashlib.sha256).hexdigest()

    def issue(self) -> str:
        payload = f"{int(self._now()) + SESSION_TTL}.{secrets.token_hex(8)}"
        return f"{payload}.{self._sign(payload)}"

    def valid(self, cookie: str | None) -> bool:
        if not cookie or cookie.count(".") != 2 or not cookie.isascii():
            return False
        payload, signature = cookie.rsplit(".", 1)
        if not hmac.compare_digest(signature, self._sign(payload)):
            return False
        return int(payload.split(".", 1)[0]) > self._now()

    def _prune(self, fails: deque[float]) -> None:
        while fails and fails[0] < self._now() - FAIL_WINDOW:
            fails.popleft()

    def blocked(self, ip: str) -> bool:
        with self._lock:
            self._prune(self._all)
            for known in list(self._fails):
                self._prune(self._fails[known])
                if not self._fails[known]:
                    del self._fails[known]
            return len(self._fails.get(ip, ())) >= FAIL_PER_IP or len(self._all) >= FAIL_GLOBAL

    def check(self, ip: str, code: str) -> bool:
        """Constant-time comparison; a failure is counted. Call `blocked` first."""
        if hmac.compare_digest(hashlib.sha256(code.encode()).digest(), self._code):
            return True
        with self._lock:
            self._fails.setdefault(ip, deque()).append(self._now())
            self._all.append(self._now())
        return False
