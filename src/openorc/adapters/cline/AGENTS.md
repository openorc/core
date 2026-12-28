# Cline Adapter Agent Context

## Boundary

Use the official pinned Cline SDK/ClineCore public remote-session surface through the narrow Python backend and Node bridge. Read current official SDK documentation before source inspection or qualification. Do not reimplement Hub protocol, parse private files or mirror the SDK. Coordinate CLI/core/SDK upgrades; see the adapter and bridge qualification records and package pins for the supported pairing and affected checks.

## Sessions and configuration

- Preserve exact Task-scoped sessions and distinct working contexts. Initialize once through validated session_ready; never replace identity on failure. Caller owns durable routing, selected checkout and workflow authority.
- Reviewer stays PLAN; Producer ACT only for authorized preparation, implementation and terminal cleanup. Native stop/session.resume reconstructs the exact quiescent ID with Hub-side saved history; authorized stopped recovery positively establishes surviving history first. No transcript re-upload, new session or initialization replay.
- Resolve current safe role config via runtime_config.py; opaque provider/model identifiers preserved verbatim, optional neutral reasoning effort canonicalizes absent/null to omission. Native expansion belongs to the bridge. Unconfigured role cannot construct; fail before runtime effects. Shared layers carry opaque canonical config, no provider catalog.
- Native Cline approvals remain Cline-owned: auto-approve enabled tools, disable ask_question, no OpenOrc approval executor or spawn/team flags. Runtime-owned authentication and native settings stay native.
- Optional control endpoint is validated ws/wss shape only, not proof of safe destination; deployment egress/network isolation owns SSRF protection.

## Delivery and observation

- Unknown send/admission/reconstruction/interrupt outcomes require supported reconciliation, never blind replay. Bridge loss may leave Hub-side work running. Unavailability or bookkeeping state is not positive session loss.
- Detached initialization uses promptless interactive start and one enqueue of composed canonical initialization. Allocation registry proves provisional identity until durable READY context takes over. Native no-prompt completed/ended bookkeeping is not readiness or loss.
- Enqueue admission is distinct from send and not delivery or completion; opaque run reference is correlation evidence. A timeout, transport loss or unproven rejection stays uncertain; accepted failed runs may lack terminal events. Both modes use the same detached service contract.
- hub_observation owns per-Connection attachment, exact-session subscriptions and bounded status-only consultations. hub_projection owns pinned native start identity, sequence/currentness, status and terminal classification. Never synthesize envelope/session identity or silently drop uninterpretable status. Interruption requires the positively qualified native verdict, not guessed event/status; consult qualification evidence and projection tests.
- Event forwarding is gated by the strict native event-type allowlist derived from the qualified consumers (start/terminal run evidence, liveness, safe session activity, the qualifying usage signal), applied in the bridge before serialization and again before Python dispatch queuing. Raw streaming deltas, unqualified nested agent events, and unknown kinds are dropped and never dispatched. Mandatory operational evidence uses an independent, ordered, non-dropping FIFO with its own dispatcher; presentation-only traffic keeps the bounded best-effort queue. A failed operational delivery is reported through the existing type-only observation diagnostics and the subscription loss signal — never silently swallowed, never conflated with presentation overflow, never recovered or synthesized.
- Project each native session event once through the shared activity projection. Neutral usage evidence drives cumulative read; usage is aggregate-scope exact decimal, unknown when absent. Keep native activity/tool/content vocabulary local. Do not reintroduce model-activity watchdog or retired activity/snapshot subscription APIs.
- Optional presentation shares operational attachment/subscription but cannot interfere with settlement or cost attestation. Projection failure/overflow invalidates presentation; dead presentation-only interest cannot block mandatory registration or drop unrelated sessions. Promote safely and release on last interest.
- Native heartbeat attribution, order and invalidation stay local. Unsupported public replay/currentness means freshness/liveness unknown; no polling, expiry or fabricated stall conclusion.
- Activity is read-only, Task/session scoped and allowlisted. Suppress reasoning, prompts, formal envelopes, tool/MCP data, raw errors and credentials. Safe commentary and neutral status/usage only. No duplicate subscriptions or cost checkpoints on read-only attachment.

## Read and review seams

- Conversation read is one exact-session observational history read, no durable transcript or effect latch. Project native message category and recognized text only; consume verified native fixtures.
- Provider/model discovery is session-independent, read-only through the qualified bridge; preserve opaque identifiers and requested-provider scope, no extra validation listing or effect lock. Failure maps to safe unavailable with clean exception chain, never fabricated empty result or readiness claim.
- Review uses exact canonical plan or PR/head in existing Reviewer session. Formal validation and workflow consequences belong above the backend; no private Reviewer checkout or certification of tool inspection.

Use the bridge guide, qualification records, owning projections and focused tests for native details. Shared domain/service changes require a genuine new neutral capability, not an SDK transport revision.
