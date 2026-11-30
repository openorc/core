"""Wire DTOs for the Connection-scoped discovery read surface (issue #409).

Thin transport models only: the shared application service owns every
semantic rule (authorization, eligibility, observational read discipline,
failure classification) and these models never duplicate service/domain
validation — FastAPI parses the declared shapes and the router delegates.

The models are explicit safe allowlists of the runtime's own projected
provider/model facts: opaque identifiers preserved verbatim, the native
enabled/configured facts, and the optional native model facts (``null``
when the runtime declares no value — never an invented false/zero). No
credential, settings value, pricing, reasoning-option, promotional, or raw
native-payload field exists here, and no response ever claims inference
readiness or usability.
"""

from __future__ import annotations

from pydantic import BaseModel

__all__ = [
    "ConnectionProviderModelRead",
    "ConnectionProviderRead",
]


class ConnectionProviderRead(BaseModel):
    """One projected provider of the addressed Connection runtime's catalog."""

    id: str
    name: str
    enabled: bool
    configured: bool | None
    model_count: int | None


class ConnectionProviderModelRead(BaseModel):
    """One projected model of one addressed provider's catalog."""

    id: str
    name: str
    description: str | None
    context_window: int | None
    supports_attachments: bool | None
    supports_vision: bool | None
    supports_reasoning: bool | None
    operation: str | None
    operation_modes: list[str] | None
    input_modalities: list[str] | None
    output_modalities: list[str] | None
