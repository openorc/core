# FastAPI Transport Agent Context

## Boundary

Own HTTP routing, authentication dependencies, request validation, response DTOs, typed error mapping, public OpenAPI and authorized SSE. Routers delegate to shared services; do not own workflow transitions, provider reconciliation, retries, persistence or direct runtime effects.

## Commands and reads

- Resolve authenticated Profile and Workspace scope before invoking operations; service authorization remains mandatory. Foreign/missing resources must not become an oracle. Provider webhooks use their own signature authentication, not Supabase Auth.
- Public commands accept exact authorized subjects and state tokens as defined by their DTOs. Do not derive targets or action menus from client input or reproduce workflow eligibility in HTTP. There is one Task-level Cancel command, including gate offerings.
- Responses project authoritative committed service snapshots, not re-derived current state. Separate post-commit submission/dispatch/close evidence from the committed outcome; refused or uncertain continuation cannot undo approval. HTTP success or 202 is not model completion, interruption settlement, archive/capacity release or merge proof. Never emit workflow audit events from HTTP.
- Discussion admission uses synchronous authorization preflight and typed asynchronous submission; known refusal releases the prepared receipt through its service, uncertainty never claims non-delivery. Conversation is a transient authorized read.
- Runtime telemetry and provider/model discovery are authorized service projections, not runtime administration. No native payloads, credentials or inference-readiness claims; preserve opaque identifiers (including slash-bearing provider IDs). Telemetry degrades honestly to unknown and re-proves binding/authorization after I/O.
- Use the existing typed DTOs, error mappings, composition dependencies and generated OpenAPI for exact endpoint contracts. Do not create a command-status ledger or redundant gate diagnostics.

## Process lifecycle and delivery

- No FastAPI BackgroundTasks for workflow/deferred execution. Use the shared typed operation-submission boundary; regular mode uses a bounded local executor, queue mode RQ/Valkey.
- Synchronous persistence and blocking service/runtime work run off the async event loop. Lifespan creates process resources in the actual serving process, never at import or per request.
- Regular mode owns one executor; both modes own one long-lived detached observer and one dedicated PostgreSQL notification listener. Queue mode exposes the private authenticated observer registration handshake and performs bounded durable restart reconciliation; no local executor in that mode. One serving API instance per deployment for the current in-memory registration topology.
- Start observation before the executor and dispose after executor drain; stop the notification listener last so late committed changes can still notify. Listener uses a session-capable autocommit connection separate from request pools (see notifications guide and development docs).
- Both modes arrange bounded startup queue and authorized-retry recovery off the event loop via the shared services; contain failed passes. Never recreate sessions, rewrite retry authority or blindly replay.

## Provider ingress

Bound raw webhook reads before full buffering, verify exact bytes and provider headers through the owning intake boundary, delegate blocking intake off the event loop and acknowledge only durable acceptance. Uniform detail-free signature rejection. No reconciliation or queue policy in the route. Deployment requirements live in the repository docs.

## Authorized Workspace SSE

- One authorized Workspace live stream; preflight access and listener readiness before response start (unavailable listener is 503, not readiness). Revalidate account/Workspace access on a bounded cadence even when quiet; terminate by verified JWT expiry or fixed maximum lifetime.
- Resolve workflow-event hints through the authorized focused event read; omit unresolvable events. Data-change hints remain identifier-only. Readiness/heartbeat comments are transport, not application messages. No replay/cursor/acknowledgement or durable state ownership.
- Optional Task telemetry interest requires exact Task authorization before runtime access. Acquisition/pulls use the dedicated telemetry executor; slow or failed telemetry cannot stall core delivery, access enforcement or expiry. Project neutral safe variants only and release every acquired handle on all exits.
- Bound per-client buffering and coalesce wakes; overflow or listener loss closes the affected stream. Run blocking projection/revalidation off-loop in short transactions, never across stream lifetime.

## Transport resource protection

- Use the shared per-verified-Profile rate limiter across authentication dependencies, exactly once per request (including SSE connect/reconnect, not frames). Bounded, thread-safe state; no caller identity/IP authority. Refusal is HTTP 429 with Retry-After before effects.
- Bound /api/v1 bodies before inner application effects, including routes without body DTOs; replay accepted bodies intact. Keep separate webhook body bound. One correlated 413, preserving ASGI disconnect behavior.
- Atomically acquire per-Profile and per-process SSE capacity before registration/telemetry; release through the existing single idempotent resource owner on every exit, including before iteration. Keep 429/503 distinctions.
- Limits are process-local transport admission, never workflow failure. Preserve request correlation and CORS exposure of Retry-After. Defaults/configuration and exact middleware ordering live in settings and composition code.

## MCP transport boundary

- The optional MCP surface (issue #525) mounts as plain Starlette routes at exactly `/mcp` and the RFC 9728 metadata path — never a catch-all mount; ordinary REST, health, OpenAPI, webhook, browser-SSE, private, and embedding-application routes stay untouched. Enablement is the operator's resource URL setting only; disabled means no MCP composition at all.
- The SDK's bearer authentication, required-auth challenge, the shared rate-limit charge, and the SDK transport run INSIDE the route, in that order, so authentication precedes the Bearer 401 challenge and no other route's behavior changes. Host/origin protections are scoped to the MCP route and never broaden REST CORS.
- MCP admission projects the shared authentication/admission services through the SDK's external `TokenVerifier` path; this layer never runs an authorization server, never fabricates token claims, and never adds workflow, approval, or event authority. Blocking admission work stays off the event loop.
- The tool-owning AX leaves (issues #541/#542/#543) register their exact approved catalogs on the composed SDK server. A tool handler resolves the caller's Profile only from the per-request verified admission; it delegates every effect to the shared Workspace-scoped services (ownership, currentness and trust boundaries stay there, with the uniform not-found vocabulary hiding foreign subjects), runs blocking service work off the event loop, never calls REST over HTTP and never queries persistence directly. Malformed tool requests (unknown tool, arguments outside the advertised schema) are protocol errors; the typed application-error vocabulary projects onto actionable `isError` results with safe messages. List tools return the owning service's complete authorized collection — no cap, no truncation, no new pagination machinery.

Public OpenAPI prose describes consumer-visible resources, semantics and constraints, not issue numbers, stage history or internal implementation details. Preserve client-independent contracts and compatibility with independently released clients; do not encode UI state or interaction policy in the API. Read service/domain and relevant persistence/notification guides.
