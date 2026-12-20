# MCP Events Extension Transport Agent Context

Owns the official `io.modelcontextprotocol/events` extension surface
(issue #544) on the optional MCP transport: the SEP-3415 Beta contract is
pinned to snapshot `537c03d0815f422ce2b347651185164d53abbd32` (MCP
2026-07-28) and applied through the SDK's public `Extension`/`MethodBinding`
seam — never an SDK patch, never a handwritten protocol layer.

- Static catalog, empty settings, no list-change notifications; webhook
  delivery only. No poll/push/stream, no list-subscriptions, no new tools,
  no long-lived MCP SSE, no dynamic event types, no invented pagination.
- Handlers are thin: identity comes only from the per-request verified
  #525 admission; blocking work (authorization re-proofs, persistence, the
  #551 verification challenge) runs off the event loop; every effect
  delegates to `services/mcp_event_subscriptions.py` over the shared
  catalog seam `services/mcp_event_catalog.py`.
- The typed service vocabulary projects onto the pinned error contracts
  (NotFound -32023, InvalidParams -32602, Forbidden -32024,
  ResourceExhausted -32025, Unsupported -32026, CallbackEndpointError
  -32027). Dependency unavailability is the JSON-RPC internal-error code
  with its safe message — never a falsely revoked authority. No receiver
  URL, body, secret, signature or nonce material enters any error, data
  payload or log.
- The approved 44-tool catalog is untouched; this extension is additive
  transport infrastructure. The delivery/retry/scheduling side is C6's
  (issue #529) `services/mcp_event_delivery.py` engine, composed by the
  serving lifespan — this package composes none of it and holds none of
  its state; handlers only subscribe and unsubscribe through the
  subscription service's seams.
