"""Strict runtime boundary: an agent may return arbitrary values; never trust them."""

from __future__ import annotations

import json
from typing import NoReturn, TypeVar

from pydantic import BaseModel, ValidationError

from ..domain.contracts import AgentDefinition, AgentRequest, AgentTransport

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)


MAX_DIAGNOSTICS = 8


class ContractViolation(ValueError):
    """Public reason code without raw LLM output, secrets, or validation details.

    ``diagnostics`` is a private retry channel for the *next* attempt of the
    same step (Contrat d'entrée/sortie des agents : schéma transmis aux moteurs, diagnostics de retry, versionnement). Each entry is derived from the output schema only: a JSON
    Pointer and a Pydantic error type, never an input value or a message that
    could echo business content. It is never journaled nor exposed to handlers.
    """

    def __init__(self, diagnostics: tuple[str, ...] = ()) -> None:
        self.reason = "contract_invalid"
        self.diagnostics = diagnostics
        super().__init__(self.reason)


def _pointer(loc: tuple[int | str, ...]) -> str:
    parts = (str(p).replace("~", "~0").replace("/", "~1") for p in loc)
    return "/" + "/".join(parts) if loc else ""


def _schema_diagnostics(error: ValidationError) -> tuple[str, ...]:
    """Value-free diagnostics: location + error type, bounded and deterministic."""
    found: list[str] = []
    for item in error.errors(include_url=False, include_context=False, include_input=False):
        entry = f"{_pointer(tuple(item['loc'])) or '/'}: {item['type']}"
        if entry not in found:
            found.append(entry)
    found.sort()
    if len(found) > MAX_DIAGNOSTICS:
        rest = len(found) - MAX_DIAGNOSTICS
        found = found[:MAX_DIAGNOSTICS] + [f"... {rest} more"]
    return tuple(found)


def _reject_json_constant(_value: str) -> NoReturn:
    raise ContractViolation(("/: non_finite_number",))


def _validate_output(model: type[OutputT], value: object) -> OutputT:
    try:
        if isinstance(value, (str, bytes, bytearray)):
            # Check JSON grammar separately; preserve Pydantic's JSON-mode typing.
            try:
                json.loads(value, parse_constant=_reject_json_constant)
            except (ValueError, TypeError) as failure:
                if isinstance(failure, ContractViolation):
                    raise
                raise ContractViolation(("/: invalid_json",)) from None
            typed = model.model_validate_json(value, strict=True, extra="forbid")
        else:
            # Constructed models can bypass Pydantic's instance revalidation.
            if isinstance(value, BaseModel):
                raise ContractViolation()
            typed = model.model_validate(value, strict=True, extra="forbid")
        json.dumps(typed.model_dump(mode="json", warnings="error"), allow_nan=False)
        return typed
    except ContractViolation:
        raise
    except ValidationError as failure:
        raise ContractViolation(_schema_diagnostics(failure)) from None
    except (ValueError, TypeError):
        raise ContractViolation(("/: non_json_value",)) from None


async def invoke_agent(
    definition: AgentDefinition[InputT, OutputT],
    transport: AgentTransport,
    payload: object,
    *,
    run_id: str,
    attempt_id: str,
    validation_errors: tuple[str, ...] = (),
) -> OutputT:
    """Only returns OutputT after strict runtime validation of an untrusted result.

    Transport errors propagate separately as engine/backend failures. Retry policy,
    durable journaling, secret resolution, and isolation belong to the orchestrator.
    """

    try:
        # Revalidate native values first: model_construct() can skip checks.
        input_data = (
            payload.model_dump(mode="python", warnings="error")
            if isinstance(payload, BaseModel) else payload
        )
        typed_input = definition.input_model.model_validate(input_data, strict=True, extra="forbid")
        normalized_input = typed_input.model_dump(mode="json")
        # No NaN/Infinity or non-JSON worker inputs.
        json.dumps(normalized_input, allow_nan=False)
    except (ValidationError, ValueError, TypeError):
        raise ContractViolation() from None

    request = AgentRequest(
        run_id=run_id,
        attempt_id=attempt_id,
        agent_id=definition.id,
        engine=definition.engine,
        input_payload=normalized_input,
        output_json_schema=definition.output_model.model_json_schema(),
        validation_errors=validation_errors,
    )
    raw_result: object = await transport.execute(request)
    return _validate_output(definition.output_model, raw_result)
