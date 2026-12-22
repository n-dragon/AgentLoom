"""Sanitized, bounded worker observations.

By default only metadata is persisted: never prompts, outputs or tool args. An
engine configured with ``transcript=True`` (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)) additionally publishes a
redacted, bounded transcript; known secret values never appear in it.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal, cast

from pydantic import Field, ValidationError

from ...kernel.models import StrictModel

MAX_JOURNAL_BYTES = 524_288
# 999 metadata lines + transcript entries + session (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)).
MAX_JOURNAL_LINES = 1400
MAX_TOOL_CALLS = 500
MAX_TRANSCRIPT_ENTRIES = 300
MAX_TRANSCRIPT_TEXT = 4000
TranscriptRole = Literal["assistant", "tool", "result", "error", "stderr", "stdout", "note"]
_TRANSCRIPT_ROLES = frozenset(("assistant", "tool", "result", "error", "stderr", "stdout", "note"))
_TOOL = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
ToolStatus = Literal["succeeded", "failed", "unknown", "unfinished"]
ObservationStatus = Literal["complete", "truncated", "invalid", "unavailable"]


class ToolCallObservation(StrictModel):
    tool: str = Field(max_length=64)
    status: ToolStatus
    started_at_ms: int = Field(ge=0)
    duration_ms: int | None = Field(default=None, ge=0)

    def safe(self) -> ToolCallObservation:
        if not _TOOL.fullmatch(self.tool):
            raise ValueError("observations_tool_invalid")
        return self


class TranscriptEntry(StrictModel):
    """One redacted transcript entry (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)); text already bounded by the worker."""
    role: TranscriptRole
    text: str = Field(max_length=MAX_TRANSCRIPT_TEXT)
    at_ms: int | None = Field(default=None, ge=0)


class AttemptObservations(StrictModel):
    status: ObservationStatus
    tool_calls: tuple[ToolCallObservation, ...] = ()
    transcript: tuple[TranscriptEntry, ...] = ()
    tool_time_ms: int = Field(default=0, ge=0)
    engine_model: str | None = Field(default=None, max_length=128)
    session_started_at_ms: int | None = Field(default=None, ge=0)
    engine_duration_ms: int | None = Field(default=None, ge=0)
    engine_api_duration_ms: int | None = Field(default=None, ge=0)

    def safe(self) -> AttemptObservations:
        if len(self.tool_calls) > MAX_TOOL_CALLS:
            raise ValueError("observations_too_many_tools")
        if len(self.transcript) > MAX_TRANSCRIPT_ENTRIES:
            raise ValueError("observations_too_many_transcript_entries")
        for tool in self.tool_calls:
            tool.safe()
        return self


def parse_observations(raw: str | None) -> AttemptObservations:
    """Parse only documented event fields; unrecognized values never reach output.

    Tool arguments, API request bodies, prompts, user data, raw exceptions and
    unknown JSON keys are discarded, including in partially malformed journals.
    """
    if raw is None:
        return AttemptObservations(status="unavailable")
    try:
        data = raw.encode("utf-8")
    except (UnicodeError, ValueError):
        return AttemptObservations(status="invalid")
    if len(data) > MAX_JOURNAL_BYTES:
        return AttemptObservations(status="truncated")
    lines = raw.splitlines()
    if len(lines) > MAX_JOURNAL_LINES:
        return AttemptObservations(status="truncated")

    status: ObservationStatus = "complete"
    calls: dict[int, ToolCallObservation] = {}
    open_calls: dict[int, tuple[str, int]] = {}
    model: str | None = None
    session_started: int | None = None
    duration: int | None = None
    api_duration: int | None = None
    transcript: dict[int, TranscriptEntry] = {}
    for line in lines:
        if not line.strip():
            continue
        try:
            event: object = json.loads(line)
            if not isinstance(event, dict) or event.get("v") != 1:
                status = "invalid"
                continue
            kind = event.get("kind")
            at = event.get("at")
            if type(at) is not int or at < 0:
                status = "invalid"
                continue
            if kind == "limit_reached":
                status = "truncated"
                break
            if kind == "session_started":
                declared_model = event.get("model")
                if (declared_model is not None and
                    (not isinstance(declared_model, str) or
                     len(declared_model) > 128 or "\n" in declared_model or "\r" in declared_model)):
                    status = "invalid"
                    continue
                model = declared_model
                session_started = at
                continue
            if kind == "session":
                declared_duration = event.get("durationMs")
                declared_api = event.get("apiDurationMs")
                if type(declared_duration) is not int or declared_duration < 0:
                    status = "invalid"
                    continue
                if declared_api is not None and (type(declared_api) is not int or declared_api < 0):
                    status = "invalid"
                    continue
                duration = declared_duration
                api_duration = declared_api
                continue
            if kind in ("tool_started", "tool_finished"):
                seq = event.get("seq")
                if type(seq) is not int or seq < 0 or seq >= MAX_TOOL_CALLS:
                    status = "invalid"
                    continue
                if kind == "tool_started":
                    name = event.get("tool")
                    if not isinstance(name, str) or not _TOOL.fullmatch(name):
                        name = "other"
                    if seq in open_calls or seq in calls:
                        status = "invalid"
                        continue
                    open_calls[seq] = (name, at)
                else:
                    pair = open_calls.pop(seq, None)
                    outcome = event.get("status")
                    if pair is None or outcome not in ("succeeded", "failed", "unknown"):
                        status = "invalid"
                        continue
                    tool, start = pair
                    calls[seq] = ToolCallObservation(
                        tool=tool, status=cast(ToolStatus, outcome),
                        started_at_ms=start, duration_ms=max(0, at - start),
                    )
                continue
            if kind == "transcript":
                seq = event.get("seq")
                role = event.get("role")
                text = event.get("text")
                if (type(seq) is not int or seq < 0 or seq >= MAX_TRANSCRIPT_ENTRIES or seq in transcript
                        or role not in _TRANSCRIPT_ROLES or not isinstance(text, str)
                        or len(text) > MAX_TRANSCRIPT_TEXT):
                    status = "invalid"
                    continue
                transcript[seq] = TranscriptEntry(role=cast(TranscriptRole, role), text=text, at_ms=at)
                continue
            # Unknown events are ignored, but never copied to persistence.
        except (ValueError, TypeError, ValidationError):
            status = "invalid"
    for seq, (tool, at) in open_calls.items():
        calls[seq] = ToolCallObservation(
            tool=tool, status="unfinished", started_at_ms=at,
        )
    ordered = tuple(calls[seq] for seq in sorted(calls))
    return AttemptObservations(
        status=status, tool_calls=ordered,
        transcript=tuple(transcript[seq] for seq in sorted(transcript)),
        tool_time_ms=sum(call.duration_ms or 0 for call in ordered),
        engine_model=model, session_started_at_ms=session_started,
        engine_duration_ms=duration, engine_api_duration_ms=api_duration,
    )


def stored_observations(raw: str | None) -> AttemptObservations:
    if raw is None:
        return AttemptObservations(status="unavailable")
    try:
        if len(raw.encode()) > MAX_JOURNAL_BYTES:
            raise ValueError()
        return AttemptObservations.model_validate_json(
            raw, strict=True, extra="forbid",
        ).safe()
    except (ValidationError, TypeError, ValueError):
        return AttemptObservations(status="invalid")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class AttemptSessionSnapshot:
    workflow_run_id: str
    step_key: str
    attempt_id: str
    status: str
    live: bool
    read_at: str
    observations: AttemptObservations
    current_tool: ToolCallObservation | None = None
