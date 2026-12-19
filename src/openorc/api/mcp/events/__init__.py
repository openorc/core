"""The MCP Events extension transport package (issue #544).

The official ``io.modelcontextprotocol/events`` extension (SEP-3415 Beta,
pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``) served on
Core's optional MCP surface: the typed incoming-params models derived from
the pinned wire schema, and the SDK-native ``Extension`` with the static
catalog discovery and the three webhook-mode method bindings. The catalog,
filter validation and occurrence projection seam is the shared service-level
``openorc.services.mcp_event_catalog``; the durable grant-bound subscription
lifecycle is ``openorc.services.mcp_event_subscriptions``. No delivery,
retry or scheduling behavior exists anywhere in this package (issue #529).
"""

from __future__ import annotations

from openorc.api.mcp.events.extension import (
    EVENTS_EXTENSION_IDENTIFIER,
    OpenOrcEventsExtension,
    apply_events_extension,
    build_mcp_events_extension,
)

__all__ = [
    "EVENTS_EXTENSION_IDENTIFIER",
    "OpenOrcEventsExtension",
    "apply_events_extension",
    "build_mcp_events_extension",
]
