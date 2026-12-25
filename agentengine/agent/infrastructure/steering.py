"""Steering inbox of a running attempt (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)), inside the attempt instance.

The backend hands a message to the worker through `bootstrap steer` (Podman or
Kubernetes `exec`), which writes one file into the inbox. The worker opens the
inbox only when its engine can steer, takes the messages at the points its
engine accepts them, and closes it at the end of its session by renaming it:
a message written before the rename is taken by the final drain, a message
written after it is refused. So the exit code of `steer` is certain both ways:
0 means the worker will read the message, `EXIT_CLOSED` means it never will.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

INBOX = Path("/tmp/agentengine-steer")
MAX_MESSAGE_BYTES = 65_536
MAX_PENDING = 256
EXIT_INVALID = 2  # also what a bootstrap older than Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn) answers to `steer`
EXIT_CLOSED = 75


def deliver(data: bytes, inbox: Path = INBOX) -> int:
    """Write one message into an open inbox; `EXIT_CLOSED` when there is none."""
    if not data.strip() or len(data) > MAX_MESSAGE_BYTES:
        return EXIT_INVALID
    try:
        data.decode("utf-8")
    except UnicodeError:
        return EXIT_INVALID
    name = f"{time.time_ns():020d}-{os.getpid()}"
    pending = inbox / (name + ".tmp")
    try:
        fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileNotFoundError:
        return EXIT_CLOSED
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        # Fails once the worker renamed the inbox: the message stays a `.tmp` it never reads.
        os.replace(pending, inbox / (name + ".msg"))
    except FileNotFoundError:
        return EXIT_CLOSED
    return 0


class Inbox:
    """Worker side: messages in the order they were written, each read once."""

    def __init__(self, path: Path = INBOX):
        self._open = path
        self._closed = path.with_name(path.name + ".closed")
        self._current = path
        path.mkdir(mode=0o700, exist_ok=True)

    def take(self) -> list[str]:
        """Messages written since the last call, oldest first."""
        try:
            names = sorted(entry for entry in os.listdir(self._current) if entry.endswith(".msg"))
        except OSError:
            return []
        messages: list[str] = []
        for name in names[:MAX_PENDING]:
            path = self._current / name
            try:
                text = path.read_bytes()[:MAX_MESSAGE_BYTES].decode("utf-8")
            except (OSError, UnicodeError):
                text = ""
            try:
                path.unlink()
            except OSError:
                pass
            if text.strip():
                messages.append(text)
        return messages

    def close(self) -> list[str]:
        """Refuse any later message, then return those written before (idempotent)."""
        if self._current == self._open:
            try:
                os.replace(self._open, self._closed)
                self._current = self._closed
            except OSError:
                return []
        return self.take()
