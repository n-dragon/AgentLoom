"""Sanitized, bounded worker observations.

By default only metadata is persisted: never prompts, outputs or tool args. An
engine configured with ``transcript=True`` (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)) additionally publishes a
redacted, bounded transcript; known secret values never appear in it.

A tool call may also carry its call identity, the digest of its arguments (never
the arguments) and a redacted, bounded excerpt of its result (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise). The next
attempt of the same step receives them as `PriorAttemptOutcomes`.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal, Sequence, cast

from pydantic import Field, ValidationError

from ...kernel.models import StrictModel

MAX_JOURNAL_BYTES = 524_288
# 999 metadata lines + transcript entries + session (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)).
MAX_JOURNAL_LINES = 1400
MAX_TOOL_CALLS = 500
MAX_STEERS_APPLIED = 10_000
MAX_TRANSCRIPT_ENTRIES = 300
MAX_TRANSCRIPT_TEXT = 4000
TranscriptRole = Literal["assistant", "tool", "result", "error", "stderr", "stdout", "note"]
_TRANSCRIPT_ROLES = frozenset(("assistant", "tool", "result", "error", "stderr", "stdout", "note"))
_TOOL = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
ToolStatus = Literal["succeeded", "failed", "unknown", "unfinished"]
_USAGE_KEYS = {"inputTokens": "input_tokens", "outputTokens": "output_tokens", "costUsd": "cost_usd"}
ObservationStatus = Literal["complete", "truncated", "invalid", "unavailable"]
# Tool outcomes handed to the next attempt (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise): bounded so the worker request stays small.
MAX_RESULT_EXCERPT = 256
# Default cap on the calls handed over; configurable up to MAX_TOOL_CALLS.
DEFAULT_PRIOR_TOOL_CALLS = 100
MAX_PRIOR_TOOL_CALLS = MAX_TOOL_CALLS
# Serialized budget of the handed-over outcomes, well below the 64 KiB worker request.
MAX_PRIOR_OUTCOMES_BYTES = 32_768
MAX_CALL_ID = 256
_ARGS_DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
# Well-known token shapes, redacted like the transcript's (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)).
_TOKEN = re.compile(
    r"(gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|sk-[A-Za-z0-9_-]{20,}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,})"
)
REDACTED = "[REDACTED]"


def redact(text: str, secrets: Sequence[str] = ()) -> str:
    """Known secret values, longest first, then well-known token shapes become `[REDACTED]`."""
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            text = text.replace(secret, REDACTED)
    return _TOKEN.sub(REDACTED, text)


class ToolCallObservation(StrictModel):
    tool: str = Field(max_length=64)
    status: ToolStatus
    started_at_ms: int = Field(ge=0)
    duration_ms: int | None = Field(default=None, ge=0)
    # Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise: provider call identity, digest of the arguments, redacted result excerpt.
    call_id: str | None = Field(default=None, max_length=MAX_CALL_ID)
    args_digest: str | None = Field(default=None, pattern=_ARGS_DIGEST.pattern)
    result_excerpt: str | None = Field(default=None, max_length=MAX_RESULT_EXCERPT)

    def safe(self) -> ToolCallObservation:
        if not _TOOL.fullmatch(self.tool):
            raise ValueError("observations_tool_invalid")
        return self


class TranscriptEntry(StrictModel):
    """One redacted transcript entry (Transcript optionnel des tentatives d'agent (opt-in par moteur, masqué, borné)); text already bounded by the worker."""
    role: TranscriptRole
    text: str = Field(max_length=MAX_TRANSCRIPT_TEXT)
    at_ms: int | None = Field(default=None, ge=0)


class AttemptUsage(StrictModel):
    """What one attempt consumed, as its engine reported it. `None`: not reported."""
    input_tokens: int | None = Field(default=None, ge=0)  # cache reads and writes included
    output_tokens: int | None = Field(default=None, ge=0)
    cost_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)  # engine's estimate


class AttemptObservations(StrictModel):
    status: ObservationStatus
    tool_calls: tuple[ToolCallObservation, ...] = ()
    transcript: tuple[TranscriptEntry, ...] = ()
    tool_time_ms: int = Field(default=0, ge=0)
    engine_model: str | None = Field(default=None, max_length=128)
    session_started_at_ms: int | None = Field(default=None, ge=0)
    engine_duration_ms: int | None = Field(default=None, ge=0)
    engine_api_duration_ms: int | None = Field(default=None, ge=0)
    usage: AttemptUsage | None = None
    # Steering messages the worker handed to its engine (Messages de guidage durables injectés dans une tentative d'agent en cours (steering mid-turn)); None: never reported.
    steers_applied: int | None = Field(default=None, ge=0, le=MAX_STEERS_APPLIED)

    def safe(self) -> AttemptObservations:
        if len(self.tool_calls) > MAX_TOOL_CALLS:
            raise ValueError("observations_too_many_tools")
        if len(self.transcript) > MAX_TRANSCRIPT_ENTRIES:
            raise ValueError("observations_too_many_transcript_entries")
        for tool in self.tool_calls:
            tool.safe()
        return self


def _call_id(value: object, secrets: Sequence[str] | None) -> str | None:
    """A call identity touched by the secret policy is dropped, never kept redacted.
    `secrets` None: the attempt's secret values are unknown, no identity is kept."""
    if (secrets is None or not isinstance(value, str) or not value or len(value) > MAX_CALL_ID
            or not value.isprintable()):
        return None
    return value if redact(value, secrets) == value else None


def _excerpt(value: object, secrets: Sequence[str] | None) -> str | None:
    """Redacted before bounding, so that a cut never leaves part of a secret.
    `secrets` None: the attempt's secret values are unknown, no excerpt is kept."""
    if not isinstance(value, str) or secrets is None:
        return None
    return redact(value, secrets)[:MAX_RESULT_EXCERPT]


def parse_observations(raw: str | None, secrets: Sequence[str] | None = ()) -> AttemptObservations:
    """Parse only documented event fields; unrecognized values never reach output.

    Tool arguments, API request bodies, prompts, user data, raw exceptions and
    unknown JSON keys are discarded, including in partially malformed journals.
    Call identities and result excerpts follow the secret policy (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise): redacted
    at the source by the worker with the injected values, then here again with
    `secrets` (the attempt's secret values) and well-known token shapes. A call
    identity it would change is dropped. `secrets` None means those values are not
    known (e.g. an attempt recovered after a host restart): neither call identity
    nor excerpt is kept.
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
    open_calls: dict[int, tuple[str, int, str | None, str | None]] = {}
    model: str | None = None
    session_started: int | None = None
    duration: int | None = None
    api_duration: int | None = None
    usage: AttemptUsage | None = None
    transcript: dict[int, TranscriptEntry] = {}
    steers_applied: int | None = None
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
                declared_usage = event.get("usage")
                if declared_usage is not None:
                    if not isinstance(declared_usage, dict) or not set(declared_usage) <= set(_USAGE_KEYS):
                        status = "invalid"
                        continue
                    usage = AttemptUsage.model_validate(
                        {_USAGE_KEYS[key]: value for key, value in declared_usage.items()}, strict=True,
                    )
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
                    digest = event.get("argsDigest")
                    open_calls[seq] = (
                        name, at, _call_id(event.get("callId"), secrets),
                        digest if isinstance(digest, str) and _ARGS_DIGEST.fullmatch(digest) else None,
                    )
                else:
                    # A malformed end keeps the call open: it stays `unfinished`.
                    pair = open_calls.get(seq)
                    outcome = event.get("status")
                    if pair is None or outcome not in ("succeeded", "failed", "unknown"):
                        status = "invalid"
                        continue
                    del open_calls[seq]
                    tool, start, call_id, digest = pair
                    calls[seq] = ToolCallObservation(
                        tool=tool, status=cast(ToolStatus, outcome),
                        started_at_ms=start, duration_ms=max(0, at - start),
                        call_id=call_id, args_digest=digest,
                        result_excerpt=_excerpt(event.get("resultExcerpt"), secrets),
                    )
                continue
            if kind == "steer_applied":
                count = event.get("count")
                if type(count) is not int or not 0 <= count <= MAX_STEERS_APPLIED:
                    status = "invalid"
                    continue
                steers_applied = max(count, steers_applied or 0)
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
    for seq, (tool, at, call_id, digest) in open_calls.items():
        calls[seq] = ToolCallObservation(
            tool=tool, status="unfinished", started_at_ms=at, call_id=call_id, args_digest=digest,
        )
    ordered = tuple(calls[seq] for seq in sorted(calls))
    return AttemptObservations(
        status=status, tool_calls=ordered,
        transcript=tuple(transcript[seq] for seq in sorted(transcript)),
        tool_time_ms=sum(call.duration_ms or 0 for call in ordered),
        engine_model=model, session_started_at_ms=session_started,
        engine_duration_ms=duration, engine_api_duration_ms=api_duration, usage=usage,
        steers_applied=steers_applied,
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


PriorCallStatus = Literal["done", "in_doubt"]
PriorOutcome = Literal["succeeded", "failed", "unknown"]


class PriorToolCall(StrictModel):
    """A tool call of an earlier attempt (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise). `done`: its end was observed, with its
    `outcome`; `in_doubt`: started without an observed result, its effect is unknown."""
    tool: str = Field(max_length=64)
    call_id: str | None = Field(default=None, max_length=MAX_CALL_ID)
    args_digest: str | None = Field(default=None, pattern=_ARGS_DIGEST.pattern)
    status: PriorCallStatus
    outcome: PriorOutcome | None = None
    result_excerpt: str | None = Field(default=None, max_length=MAX_RESULT_EXCERPT)


class PriorAttemptOutcomes(StrictModel):
    """Tool calls of the previous attempt of the same step, ended without a valid output (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise).

    Typed input of the next attempt, never a new effect. `observations` is the state of
    that attempt's journal: `unavailable` (no observation stream) means *unknown*, never
    *no effect*; `truncated` means the list is incomplete (journal limit, or calls left
    out to respect the cap or the size budget: `in_doubt` ones are kept first, then the
    most recent `done` ones).
    """
    attempt_id: str = Field(min_length=1, max_length=256)
    observations: ObservationStatus
    # Not strict: also read back from its JSON form, e.g. the worker request (lists).
    tool_calls: tuple[PriorToolCall, ...] = Field(default=(), max_length=MAX_PRIOR_TOOL_CALLS, strict=False)

    @classmethod
    def from_observations(
        cls, attempt_id: str, observations: AttemptObservations,
        *, max_calls: int = DEFAULT_PRIOR_TOOL_CALLS, max_bytes: int = MAX_PRIOR_OUTCOMES_BYTES,
    ) -> PriorAttemptOutcomes:
        calls = tuple(
            PriorToolCall(
                tool=call.tool,
                # Never hand over what the secret policy would change.
                call_id=call.call_id if call.call_id is None or redact(call.call_id) == call.call_id else None,
                args_digest=call.args_digest,
                status="in_doubt" if call.status == "unfinished" else "done",
                outcome=None if call.status == "unfinished" else call.status,
                result_excerpt=None if call.status == "unfinished" or call.result_excerpt is None
                else redact(call.result_excerpt),
            )
            for call in observations.tool_calls
        )
        whole = cls(attempt_id=attempt_id, observations=observations.status, tool_calls=())
        return whole._keep(calls, max_calls).within(max_bytes)

    def _keep(self, calls: tuple[PriorToolCall, ...], max_calls: int) -> PriorAttemptOutcomes:
        """At most `max_calls` calls: `in_doubt` first, then the most recent `done`."""
        if len(calls) <= max_calls:
            return self.model_copy(update={"tool_calls": calls})
        order = sorted(range(len(calls)), key=lambda i: (calls[i].status != "in_doubt", -i))
        kept = sorted(order[:max(0, max_calls)])
        return self.model_copy(update={
            "tool_calls": tuple(calls[i] for i in kept), "observations": "truncated",
        })

    def size(self) -> int:
        """Bytes of the JSON form, as embedded in the worker request."""
        return len(self.model_dump_json().encode("utf-8"))

    def within(self, max_bytes: int) -> PriorAttemptOutcomes:
        """This value if its JSON form fits in `max_bytes`, otherwise a `truncated` copy
        keeping the calls that fit, with the same priority as the cap. The bare value
        (no call) is returned when even it does not fit: the caller decides."""
        if self.size() <= max_bytes:
            return self
        empty = self.model_copy(update={"tool_calls": (), "observations": "truncated"})
        budget = max_bytes - empty.size()
        calls = self.tool_calls
        chosen: list[int] = []
        for i in sorted(range(len(calls)), key=lambda i: (calls[i].status != "in_doubt", -i)):
            cost = len(calls[i].model_dump_json().encode("utf-8")) + 1  # separator
            if cost <= budget:
                chosen.append(i)
                budget -= cost
        return empty.model_copy(update={"tool_calls": tuple(calls[i] for i in sorted(chosen))})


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
    # Inherited from the previous attempt of the step (Conserver dans le journal les appels d'outils terminés d'une tentative d'agent interrompue, exposés à la reprise), kept apart from `observations`.
    prior_attempt_outcomes: PriorAttemptOutcomes | None = None
