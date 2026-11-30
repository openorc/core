# Agent Runtime Adapter Contract Agent Context

## Boundary

`agent_runtime/` is the shared runtime-neutral Python contract between
OpenOrc application services and concrete Agent Runtime adapters (the
deterministic fake runtime #69, the official Cline adapter #73). It defines
the universal v1 session operations (`AgentRuntimeAdapter`), their typed
normalized results, and the compact normalized failure taxonomy.

This package owns no runtime mechanics of its own: it is the contract and
the shared formal-validation funnel, not a runtime client. It imports only
the standard library, `openorc.protocol`, and the narrow `WorkflowRole`
domain vocabulary.

## Universal surface discipline

- Exactly three universal operations: `create_session` (one readiness
  handshake), `send` (exact-session formal or non-formal interaction), and
  `realize_control` (already-authorized semantic #129 control). No universal
  close/end/session-status polling operation is ever added; runtime-specific
  cancel/resume, inspection, telemetry, and lifecycle mechanics stay
  optional/local and never expand this interface.
- Detached initialization (issue #324) and the general detached turn
  admission (issue #348) are an optional runtime capability, not a
  universal operation: the `DetachedTurnRuntime` protocol beside
  `AgentRuntimeAdapter` pairs `allocate_detached_session`
  (`AgentSessionAllocation`) with `admit_detached_turn`
  (`AgentTurnAdmission.turn_reference`, the opaque externally admitted
  turn reference — never a runtime's native run-identity concept), and the
  universal surface stays untouched. Application services duck-type the
  capability fail-closed; a runtime without it keeps the blocking
  readiness handshake.
- The session-conversation read (issue #339) is likewise an optional
  runtime capability, never a universal operation: the
  `SessionConversationReader` protocol beside `AgentRuntimeAdapter`
  carries one pure observational `read_conversation` (`ConversationMessage`
  records — the runtime's own projected message shape, never a formal
  response), serving the authorized Owner-facing Reviewer-conversation read
  projection. The read takes no effect, records nothing durable, and a
  runtime without the capability keeps its conversation runtime-owned and
  unread by OpenOrc.
- Provider/model discovery (issue #409) is likewise an optional runtime
  capability, never a universal operation: the `ProviderModelDiscovery`
  protocol beside `AgentRuntimeAdapter` carries the two session-independent
  observational reads `list_providers` (`RuntimeProvider` records) and
  `list_provider_models(provider_id)` (`RuntimeProviderModel` records),
  projecting the runtime's own allowlisted provider/model facts for
  authorized Connection-scoped role selection. Identifiers are opaque
  nonblank strings preserved verbatim; absent optional facts are `None`,
  never invented false/zero, and a present fact outside its declared type is
  a malformed native response (a failed read), never silently rewritten;
  native order is retained. The reads take no
  effect, create no session, record nothing durable, and never imply
  inference readiness or usability. Failure classification is compact:
  `ProviderDiscoveryUnsupportedError` (the runtime offers no capability —
  decided before any I/O) vs `ProviderDiscoveryUnavailableError` (the read
  failed: a native provider error, an attachment/transport failure, or a
  malformed native response — never fabricated empty evidence).
- No provider/model selection, no Cline modes or any runtime's native action
  vocabulary, no telemetry streams, no approvals, no filesystem/Git
  operations, and no capability marketplace on the universal interface.
- Protocol schemas stay in `openorc.protocol` (#65): concrete adapters strip
  their runtime-native outer envelope and funnel candidates through the
  shared `_parse_formal_candidate`; no adapter-local schema copies.
- Semantic controls (#129) arrive distinctly from rendered prose; adapters
  dispatch locally on the semantic control kind and never decide
  authorization. The interaction-to-expected-family mapping stays with the
  application layer.

## Semantics

- Successful `create_session` means fresh exact context + canonical
  initialization + valid `session_ready`; an allocated-but-unconfirmed
  external ID is internal runtime fact, never a successful result. Creation
  mutates no durable persistence.
- `send` with an expected family is formal: envelope-stripped candidate →
  shared #65 parsing → typed result or normalized protocol failure; never
  repaired, reinterpreted, or retried. `send` without an expected family is
  ordinary exact-session conversation (advisory Owner ↔ Reviewer discussion
  uses the existing Reviewer session): the reply returns as
  `AgentTextResponse` and is never protocol-parsed.
- Exact-session discipline: operations address the exact opaque external
  session ID; adapters never silently replace, redirect, merge, or reuse
  sessions. Exact-session loss is a distinct normalized error, never
  conflated with runtime unavailability. Timeout is an uncertain outcome,
  never known non-delivery.
- Normalized messages/results never expose credentials/tokens, Workspace
  guidance, prompt/initialization bodies, raw responses, transcripts, or
  provider-native exception text — and the discipline covers the whole
  exception chain: provider/runtime-native exceptions are handled and
  discarded at the boundary, with the normalized error raised after the
  failing handler exits (``raise ... from None`` inside the handler only
  suppresses the displayed chain and still populates ``__context__``); only
  the deliberately-safe shared #65 ``ProtocolError`` stays chained (inside
  ``AgentRuntimeProtocolFailureError``).

Read the parent adapters guide, the protocol guide, and services/domain
guides for cross-boundary changes.
