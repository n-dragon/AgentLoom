"""Types de base partagés par tous les modules."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class StrictModel(BaseModel):
    """Recommended base for payloads: no coercion and no unknown fields."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
