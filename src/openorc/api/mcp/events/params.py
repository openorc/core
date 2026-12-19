"""Typed request params for the MCP Events extension methods (issue #544).

The SDK-validated incoming params models for ``events/list``,
``events/subscribe`` and ``events/unsubscribe``, derived from the pinned
SEP-3415 Beta wire schema (snapshot
``537c03d0815f422ce2b347651185164d53abbd32``, MCP 2026-07-28) over the SDK's
public ``RequestParams`` base so ``_meta`` parses uniformly. Validation of
protocol-level shapes happens here, before any external effect; the
semantic filter validation and authorization belong to the shared service.

``ttlMs`` deliberately distinguishes absent from null through
``model_fields_set``: absent means the server default, null requests
no-expiry (Core still grants only a finite TTL). ``maxAgeMs`` and the
``cursor`` replay position are statically validated and then ignored — the
approved event types are emit-only and live-from-now.
"""

from __future__ import annotations

from typing import Any

from mcp_types import PaginatedRequestParams, RequestParams
from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "EventsListParams",
    "SubscribeEventsParams",
    "UnsubscribeDeliveryParams",
    "UnsubscribeEventsParams",
    "WebhookDeliveryParams",
]


class WebhookDeliveryParams(BaseModel):
    """The pinned ``WebhookDelivery`` shape (closed: mode, url, secret).

    ``mode`` is carried as a plain string so a well-formed request for an
    unsupported mode reaches the handler and is answered with the pinned
    Unsupported contract rather than a shape error; ``url`` and ``secret``
    are validated through the #551 seam by the handler."""

    model_config = ConfigDict(extra="forbid")

    mode: str
    url: str
    secret: str


class EventsListParams(PaginatedRequestParams):
    """The pinned ``ListEventsRequestParams``: optional cursor, required envelope."""


class SubscribeEventsParams(RequestParams):
    """The pinned ``SubscribeEventsRequestParams`` shape.

    The numeric fields are **strictly typed integers** at this transport
    boundary: the pinned wire type admits a JSON integer (or null) and
    nothing else, so a numeric string or a boolean is rejected as
    InvalidParams before any service invocation or callback effect — the
    lax coercion the SDK's default model config would otherwise apply is
    never allowed to manufacture a value the client did not send.
    """

    name: str
    delivery: WebhookDeliveryParams
    arguments: dict[str, Any] | None = None
    ttl_ms: int | None = Field(default=None, alias="ttlMs", ge=1, strict=True)
    cursor: str | None = None
    max_age_ms: int | None = Field(default=None, alias="maxAgeMs", ge=0, strict=True)


class UnsubscribeDeliveryParams(BaseModel):
    """The pinned unsubscribe delivery shape: the exact URL only — the secret
    and the mode are deliberately not part of the unsubscribe key."""

    model_config = ConfigDict(extra="forbid")

    url: str


class UnsubscribeEventsParams(RequestParams):
    """The pinned ``UnsubscribeEventsRequestParams`` shape."""

    name: str
    delivery: UnsubscribeDeliveryParams
    arguments: dict[str, Any] | None = None
