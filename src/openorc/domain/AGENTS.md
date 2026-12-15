# Domain Agent Context

## Boundary

Own provider- and transport-independent entities, value objects, enums, validation, semantic identity and lifecycle invariants. No dependency on persistence, services, transport, adapters, SDKs or Cloud. Formal wire schemas belong to protocol. Use existing concepts; no speculative generic entities, workflow nodes or settings bags.

## Identity and configuration

- Profile reuses verified Supabase Auth UUID; ordinary domain references target Profile. Ownership is Profile → Workspace → Project → Repository → Task; Workspace has one Owner in v1, no membership/team abstraction. Explicitly preserve parent and Workspace identity.
- Repository identity is stable GitHub repository ID within Workspace, never mutable names/URLs. The same external repository or installation can exist independently in multiple Workspaces. GitHubInstallation is separate from runtime Connection. Repository routes explicitly to a nullable same-Workspace installation; observed suspension/access facts are not authorization.
- Workspace settings are typed. Review limit counts autonomous Producer revisions/remediations, not review iterations; edits affect future loops. Guidance is one current blank-by-default Owner prose value, not versioned and never protocol/authority. Nullable positive default USD budget: null disables; successful Start freezes Task budget exactly once.
- Connection is a Workspace-scoped runtime route. Enabled means eligibility, not health; capacity is configured admission control, not discovered. Protection (owner_editable) and irreversible retirement are distinct from operational state. Retired means protected, disabled, credential-free, with identity/history retained; only trusted authority retires after its cleanup.
- Raw credentials never belong in domain objects. Control authentication is opaque reference; runtime-native credentials remain runtime-owned. Safe config is non-secret canonical JSON, adapter owns concrete validation. Missing endpoint is unattachable; syntactic validity is not network safety. Runtime provenance belongs to TaskAgentSession, not Connection.
- One binding per Workspace/role; roles may share a Connection. Nullable canonical adapter-owned runtime_config and nullable verbatim prompt override; adapter defines schema, domain validates canonical form. No runtime pools/failover or provider catalog.

## Task and session lifecycle

- One current Task per stable repository issue, any number of archived attempts. Task.status is coarse lifecycle only; gates, reviews, blocks, session health, CI and telemetry have separate canonical homes. Terminal status and archival commit together; terminalization commitment is a separate set-once authority barrier, not a new status. Administrative purge is separate.
- queued_at is DB-clock FIFO entry fact, stable while queued and cleared on exit. Source requirements fingerprint is null until successful Start (also null for cancelled-never-started); present digest is lowercase SHA-256. Only exact Owner-authorized Ignore may replace the accepted comparison fingerprint; GitHub changes cannot. Retain original block evidence.
- Rotate opaque state_token on authoritative Task mutation; stale operations fail. Current plan/gate pointers identify, not duplicate; no current Execution pointer. Canonical branch binds once after authoritative observation, exclusive among current Tasks in Repository, reused for retries/remediation.
- One TaskAgentSession per Task/role; distinct sessions/working contexts. CONNECTING → READY or ENDED; READY → LOST or ENDED; LOST/ENDED absorbing. External ID, initialization timestamp and non-secret historical snapshot become coherent together at readiness; exact ID immutable. Provisional allocation facts belong to initialization receipt, not READY binding.
- Snapshot is not a freeze of live role config for reconstruction and never holds credentials/prompts/schemas/transcripts/guidance. Unavailability is not loss; positive exact-context loss blocks, never silently replaces. Each reserved role consumes capacity even on shared Connection.
- Detached evidence vocabulary is runtime-neutral; forward-only receipts/staging, opaque native references and typed attribution/freshness/outcome evidence. No native event keys or status semantics in domain. Inspect detached_turns.py for exact types.

## Review and human authority

- PlanRevision immutable/versioned per Task, including base SHA as context. ReviewLoop has fixed effective autonomous revision/remediation budget; an in-budget CHANGES_REQUESTED consumes one revision, not a cap on ReviewIterations. Exhaustion keeps loop open in sticky Owner-mediated REVIEW_RESOLUTION on same Reviewer session.
- ReviewIteration binds exact PlanRevision or canonical TaskPullRequest + reviewed head; immutable when finalized. ACCEPTED has no findings, CHANGES_REQUESTED has findings. Operational/protocol failure is not a decision. Head change invalidates PR acceptance, base-only change does not. Discussion prose grants no authority.
- One canonical PR per Task lifetime; closed-unmerged is not automatically replaced. GitHub observations update same record.
- Gate exact subjects: implementation → PlanRevision; PR authorization → committed Producer head; merge → canonical PR + head; review resolution → exhausted exact plan/PR-head; exceptional gates → exact unresolved TaskBlock. Resolved gates immutable, one current gate. Reviewer-driven REVIEW_RESOLUTION settlement is SETTLED, not Owner approval; superseded pending ordinary gate may lose currency without invented terminal decision.
- Exceptional blocking uses one typed condition vocabulary with minimum evidence and one service classification policy. GITHUB_STATE_MISMATCH retained for historical compatibility only, never newly installed; PR authority mismatches use Type B BLOCK_RESOLUTION. No Try Again/RETRY action.
- Execution is historical Producer-session attempt, not hidden Task phase or singular active pointer. RuntimeRequest is scoped Producer runtime-originated ACTION_APPROVAL only for adapters that need it; Cline native approvals do not create one.
- TaskBlock retains reason/context after resolution; no universal resume transition. Current BLOCKED normally requires exact unresolved block/current pending exceptional gate; terminalization commitment is the narrow gate exemption. Terminal cause (e.g. confirmed unmerged PR closure) is distinct immutable archived cancellation provenance.
- Level 2 failure episode roots at exact original durable attempt, at most three additional authorized attempts with persisted backoff and set-once escalation reference. No duplicated claim/Execution outcomes. Merge episode roots at approved gate; PR-authorization presentation at successful Execution, never label successful Execution failed. Preserve exact retry consumption and typed pre-effect evidence; inspect operational_failures.py and owning services.

## Audit and deletion

WorkflowEvent is append-oriented audit, not event sourcing, state or telemetry. Preserve truthful logical actors and small safe event-specific context; never raw secrets, prompts, transcripts or duplicated records. Missing/foreign resources must not expose an oracle. Deleting OpenOrc state never mutates GitHub/runtime artifacts. Permanent account deletion converges on hard Auth-user deletion after credential cleanup, with durable exact-attempt reconciliation; no soft delete or blind replay.

Read services, persistence, protocol and relevant transport/adapter guides for cross-boundary changes.
