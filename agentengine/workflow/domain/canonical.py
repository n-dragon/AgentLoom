"""Canonical JSON of workflow payloads and step identities, with its SHA-256 digest."""
from __future__ import annotations

import hashlib
import json
import math


def assert_json_value(value: object, active: set[int]) -> None:
    if value is None or isinstance(value, (str, bool)):
        return
    if isinstance(value, int):
        if value < -(2**53 - 1) or value > 2**53 - 1:
            raise ValueError("workflow_payload_invalid")
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("workflow_payload_invalid")
        return
    if not isinstance(value, (dict, list)) or id(value) in active:
        raise ValueError("workflow_payload_invalid")
    active.add(id(value))
    try:
        if isinstance(value, dict):
            for key, child in value.items():
                if not isinstance(key, str):
                    raise ValueError("workflow_payload_invalid")
                assert_json_value(child, active)
        else:
            for child in value:
                assert_json_value(child, active)
    finally:
        active.remove(id(value))


def canonical_json(value: object) -> tuple[str, str]:
    """(canonical JSON text, SHA-256 hex digest) of a JSON value; `ValueError` if it is not one."""
    try:
        assert_json_value(value, set())
        result = json.dumps(
            value, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        )
        return result, hashlib.sha256(result.encode("utf-8")).hexdigest()
    except (TypeError, ValueError, OverflowError, RecursionError, UnicodeError):
        raise ValueError("workflow_payload_invalid") from None
