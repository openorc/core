# Domain Agent Context

## Boundary

The domain is the semantic heart of OpenOrc. It owns provider- and transport-independent entities, value objects, enums, validation, authority semantics, exact-subject invariants, and lifecycle coherence.

Do not import FastAPI, RQ, Supabase/GitHub/Cline SDKs, persistence, adapters, bridge mechanics, or Cloud code. Formal agent-response schema validation belongs to src/openorc/protocol/, not the domain.

## Adopted v1 model

Use the settled concepts rather than inventing parallel abstractions: Profile, Workspace, Project, Repository, Connection, WorkflowRoleBinding, GitHubInstallation, Task, TaskAgentSession, PlanRevision, ReviewLoop, ReviewIteration, OwnerGate, Execution, RuntimeRequest, TaskBlock, TaskPullRequest, and WorkflowEvent.

Do not add speculative generic entities, settings bags, workflow nodes, credential records, or replacement abstractions without a demonstrated product requirement.

## Ownership and identity

- Profile is the canonical OpenOrc application identity and reuses the corresponding Supabase Auth user UUID. Ordinary domain references point to Profile, never directly to auth.users.
- Ownership is Profile → Workspace → Project → Repository → Task. Workspace is the v1 security/configuration boundary.
- A Workspace has exactly one Owner Profile in v1. Membership, invitations, team RBAC, and organization abstractions are out of scope.
- Workspace configuration is typed. review_iteration_limit is positive and affects future ReviewLoops only; it is the autonomous Producer revision/remediation budget for a planning ReviewLoop (default 5), not a cap on ReviewIterations. Guidance is one current blank-by-default Owner-authored prose value. Guidance has no template/version/hash/history semantics and cannot redefine protocol, authority, session, or workflow behavior. default_task_budget_usd (issue #240) is the Owner-authorized default USD Task budget: NULL disables spending policy (never zero, never an implicit limit); each Task copies the then-current value as its immutable authorized budget exactly once, at its successful Owner Start, and later edits affect future Tasks only.
- Repository identity is its OpenOrc UUID plus the stable GitHub repository ID used for reconciliation. Mutable GitHub names, URLs, visibility, default branch, issue numbers, and similar presentation/address data are never sole identity.
- The same external GitHub repository may exist independently in different Workspaces; within one Workspace it is canonicalized by stable GitHub identity.

## Connections and role bindings

- Connection is a Workspace-scoped Agent Runtime route. It carries only safe Owner configuration, adapter type, enabled eligibility, Owner-configured session_capacity, the runtime-neutral configuration-authority fact owner_editable (default true; false marks a wholly operator-configured Connection — never a runtime or infrastructure state), an opaque nullable auth_reference, and the runtime-neutral permanent-decommissioning fact retired (default false, issue #486): true only after the trusted server-internal configuration authority finished its external cleanup for the Connection and released its protection against aggregate deletion. Retired is never an Owner-writable field, is independent of owner_editable (protection) and enabled (eligibility), is never implied by disabled/disconnected/uninitialized/unreachable/permission-revoked state, and is irreversible: a retired row is permanently protected, disabled, and credential-free while keeping its UUID, Workspace scope, and historical role/session references.
- enabled means OpenOrc may use the Connection; it is not runtime health or reachability.
- session_capacity is OpenOrc admission control, default 2 (issue #200: one shared Connection serves a Task's Producer and Reviewer sessions), and is never discovered from the runtime.
- Raw credentials never appear in domain objects. Runtime-owned provider/MCP/tool credentials remain runtime-owned. OpenOrc-owned control-endpoint authentication is represented only by auth_reference.
- Connection-level reported_provider/reported_model observations are retired (issue #188): no Connection-level runtime-reported configuration metadata exists. Optional runtime-reported provenance lives only on TaskAgentSession.
- safe_config contains canonical non-secret JSON only. The v1 Cline adapter schema defines its concrete fields (issue #188): repository_base plus an optional, adapter-validated control_endpoint — a complete ws:// or wss:// control URL the Core process reaches through the public SDK. A Connection without one stays stored but is not attachable until the Owner configures it; no endpoint value is ever invented. Parsing the endpoint is never a safety property — a syntactically valid endpoint says nothing about where it leads. The Core SDK attachment performs no application-level egress/SSRF screening: protecting internal services from Owner-configured endpoints is a deployment-operator obligation (infrastructure isolation and network controls, issue #190).
- Exactly one WorkflowRoleBinding exists per (Workspace, role) in v1. Producer and Reviewer bindings may reference the same Connection or separate Connections. The concrete role configuration is a nullable adapter-specific `runtime_config` mapping (issue #433) — the domain validates canonical form only and the concrete adapter owns the typed schema — plus a nullable Owner role-prompt override; no provider catalog or generic settings framework is implied. Runtime pools/failover are not v1 concepts.

## GitHub App installations and Repository routing (Phase 2B)

- A GitHubInstallation is the durable, Workspace-scoped record of one GitHub App installation available to a Workspace — a separate integration concept from Connection (agent-runtime route). A Workspace may hold several installations, and the same external installation may be represented independently in several Workspaces; Workspace isolation stays explicit.
- The record carries durable routing and observation facts only: stable external installation/account IDs, mutable observed account login/type, and the observed suspended_at. Raw GitHub App private keys, installation access tokens, PATs, and human OAuth tokens never appear in domain or persistence objects.
- Repository.github_installation_id is the explicit route to one installation record of the same Workspace: a durable configuration fact establishing which installation later GitHub operations must use — never an authorization claim, never inferred from mutable GitHub metadata. None means unconfigured: valid historical state that is not usable for GitHub operations until explicitly routed.
- No usability/authorization predicate is derived from observations anywhere in the domain: suspended_at is carried verbatim. Whether a routed installation currently grants access to a routed repository is later GitHub reconciliation work, never a property of the record or route.

## Task identity and lifecycle

- A Task is one governed attempt for one stable GitHub issue inside one Workspace-scoped Repository.
- At most one current/non-archived Task exists for a repository issue. Archived CANCELLED and COMPLETED attempts remain history; a fresh Task may follow cancellation or a later reopened completed issue.
- archived_at and terminal status are coherent: nonterminal Tasks are current; CANCELLED/COMPLETED Tasks are archived. Terminal transition goes through the archival operation.
- Task.status is the canonical coarse lifecycle state only: ready_to_plan, queued, planning, waiting_for_owner, implementing, reviewing, blocked, cancelled, completed.
- queued_at is the durable FIFO queue-entry fact (issue #76): DB-clock stamped exactly once on entering queued, stable across repeated capacity checks, cleared on leaving queued; non-null iff the status is queued. It is the canonical queue order key with the Task id — never creation time, an event timestamp, or queue infrastructure state.
- source_requirements_fingerprint is the Task's single last Owner-accepted comparison value (issue #60, corrected by issue #233, resumed by issue #289): NULL until a successful Owner Start freezes it atomically with the ready_to_plan → queued/planning transition; NULL is admitted only for ready_to_plan and a cancelled attempt that never started, every present value is a lowercase hex SHA-256 digest, and a frozen value is never rewritten by GitHub requirements changes — it is overwritten only by the Owner's guarded Ignore of an exactly-matched GITHUB_ISSUE_CHANGE gate, whose observed value becomes the acknowledged comparison value (the resolved TaskBlock retains the original before/after fingerprints).
- Do not encode gate type, review outcome, block reason, session health, CI, or runtime telemetry into Task.status. Those facts have their own canonical homes.
- state_token is an opaque optimistic-concurrency token. Every authoritative Task-state mutation rotates it; stale callers must fail without applying effects.
- current_plan_revision_id and current_owner_gate_id are pointers only. They never duplicate target content/outcomes. There is no singular current Execution pointer.
- The canonical feature branch is Task-level state. It starts unbound, is bound once after authoritative verification, remains exclusive among current Tasks in the Repository, and is reused by retries/remediation. Executions do not own branches.
- Ordinary lifecycle archives history. Explicit administrative purge is separate and never implies GitHub mutation.

## Task agent sessions

- Exactly one TaskAgentSession exists per (Task, role). Re-establishment is idempotent only when it agrees with the existing binding; never repoint or replace a binding silently.
- external_session_id is opaque. It is absent while CONNECTING and immutable after successful initialization.
- Lifecycle is CONNECTING → READY | ENDED and READY → LOST | ENDED. LOST and ENDED are absorbing.
- Recoverable runtime/Hub unavailability is not session loss. Genuine loss of the exact bound conversational context is LOST on the same binding and becomes a recovery/blocking concern.
- external_session_id, initialized_at, and effective_config_snapshot form one coherent initialization fact set. Before successful initialization they are all absent; afterward they are all present.
- effective_config_snapshot is caller-assembled, non-secret, immutable historical runtime/session configuration for facts deliberately captured there. It is never a credential, prompt, schema, transcript, Workspace-guidance snapshot, or requirement to freeze live role provider/model/prompt configuration for later reconstruction.
- Producer and Reviewer sessions sharing one Connection each consume its capacity.
- The detached-turn vocabulary (issue #348, `domain/detached_turns.py`) is transport-independent: the receipt and staged-completion models with their forward-only status coherence, the neutral terminal-outcome and evidence/attribution vocabulary (`DetachedTurnObservationKind`, `TurnEvidenceFamily` — start/terminal plus the issue #341 usage pulse family; issue #444 removed the model-activity pulse family and the `TurnActivityAttestation` vocabulary in favor of receipt/operation/start correlation, `TurnAttribution`, `TurnFreshness`, `TurnStatusEvidenceVerdict`, `TurnTerminalClassification`, the issue #341 `SessionUsageReading` sanitized-reading value, the issue #342 positive `TurnTerminalOutcome.interrupted` verdict, and the opaque `NativeTurnEvidence`/`ObservationLease` markers), and the settlement/refusal outcome labels (including `interrupted_turn`). No runtime event name, payload key, or status token appears here; the concrete integration maps its native evidence onto this vocabulary behind the adapter boundary.

## Planning and review

- PlanRevision is immutable, versioned per Task, and stores the exact Producer plan plus repository_base_sha as audit/context. Base movement alone does not invalidate a cleared plan.
- ReviewLoop purposes are PLANNING and PR_REVIEW only. The loop stores the effective iteration limit used for that loop; later Workspace configuration changes do not rewrite it. That limit is the autonomous Producer revision/remediation budget, not a cap on ReviewIterations: the fifth CHANGES_REQUESTED still routes to the Producer, and further disagreement continues in Owner-mediated REVIEW_RESOLUTION.
- ReviewIteration binds one exact subject and becomes immutable when its result is finalized.
- Reviewer outcomes are exactly ACCEPTED and CHANGES_REQUESTED. Operational/provider/protocol failure is not a Reviewer outcome.
- ACCEPTED has no findings. CHANGES_REQUESTED has at least one finding.
- Planning review binds a PlanRevision. PR review binds the canonical TaskPullRequest plus exact reviewed head SHA. A changed PR head invalidates acceptance; target/base movement alone does not.
- Review findings are durable historical evidence. The wire-envelope schema is protocol-owned and is not duplicated in domain state.
- ReviewLoop exhaustion leads to Owner REVIEW_RESOLUTION. The loop remains OPEN across autonomous-budget exhaustion and Owner discussion; the Owner-mediated mode is sticky and continues with the same Reviewer session. New formal Reviewer results append immutable ReviewIterations; only a schema-valid, exact-subject Reviewer decision advances the workflow. Owner discussion prose is never workflow authority, and Reviewer acceptance after discussion is Reviewer acceptance — never an Owner APPROVED verdict.

## Human authority and subordinate records

- TaskPullRequest is the one canonical PR record for a Task in v1. A closed-unmerged PR is not replaced automatically. Mutable observed GitHub state updates the same record.
- OwnerGate types are IMPLEMENTATION_AUTHORIZATION, PR_AUTHORIZATION,
  MERGE_DECISION, REVIEW_RESOLUTION, plus the five exceptional blocked-Task
  types BLOCK_RESOLUTION, GITHUB_ISSUE_CHANGE, and GITHUB_STATE_MISMATCH
  (issue #258) and COST_LIMIT and OWNER_ABORT (issue #286, the F8a Level 3
  blocking-case types; their fixed Owner decision menus are completed in
  F8c, issue #288, and until then no action vocabulary exists for them).
  GITHUB_STATE_MISMATCH is legacy vocabulary retained for schema
  compatibility (F8e, issue #290): the Level 3 catalog never newly
  selects it, the installer rejects it for new blocks, and its fixed
  menu is Cancel Task only — no v1 gate advertises Try Again/RETRY.
  Statuses are PENDING, APPROVED, REJECTED, CANCELLED,
  SETTLED; SETTLED (issue #211) is the Reviewer-driven settlement outcome of
  a REVIEW_RESOLUTION gate, representable only for that gate type and
  reachable only through the settlement services — never an Owner-attributed
  resolution.
- Gates bind exact subjects: implementation authorization → PlanRevision; PR authorization → exact committed Producer head; merge decision → TaskPullRequest + exact head; review resolution → exhausted PlanRevision or TaskPullRequest + exact head; the five exceptional types (issues #258, #286) → exactly one unresolved TaskBlock as their only subject, installed atomically with the Task's `blocked` transition by the exceptional blocking service.
- The Level 3 blocking-case vocabulary (issue #286) is the fixed typed
  condition set the authoritative classification policy recognizes, each
  with its minimum positively-evidenced facts validated
  transport-independently beside it. The policy — one fixed, fail-closed
  application-service decision — alone selects the exceptional gate case
  or the Type B `BLOCK_RESOLUTION` diagnostic fallback; callers never
  choose exceptional gate types, and the policy performs no recovery and
  executes no action. Since F8e (issue #290) both proven GitHub
  authority-mismatch conditions (PR publication and merge head)
  deliberately classify to that Type B fallback — their typed origin and
  exact authorized PR/head context ride the block, and the Try Again flow
  stays retired.
- Resolved gates are immutable and never recycled. Only one gate may be current at a time; resolution clears currency before another is installed. Currency can also clear without any terminal stamp (issue #219): a Reviewer-triggered change request at an accepted-plan implementation gate supersedes the pending gate — pointer cleared, gate kept as pending history, never stamped with an Owner outcome or the REVIEW_RESOLUTION-only SETTLED status.
- Execution is historical attempt data inside the Producer Task session. It is not a hidden workflow phase and does not imply one active execution globally.
- RuntimeRequest remains a scoped Producer/runtime-originated ACTION_APPROVAL correlation only for adapter contracts that actually require OpenOrc participation. Cline v1 native tool approvals do not create RuntimeRequests. It is never free-form Owner ↔ Producer conversation.
- TaskBlock stores one durable block reason and recovery context. Resolving a block does not erase why it existed and does not imply one universal resume transition.
- The Level 2 operational-failure disposition state (issue #251) is one failure episode per original durable logical attempt identity, with at most three durably authorized automatic additional attempts (1..3 ordinals, persisted exponential-backoff due times) and a set-once terminal escalation disposition referencing the exact exceptional TaskBlock. The stable typed error-code and effect-evidence vocabularies live beside it; neither the episode nor its attempts duplicate canonical claim/execution outcomes. F5d (issue #267) adds the one explicit exact-head GitHub merge family: its episode roots at the approved MERGE_DECISION gate UUID (never re-approved or mutated), and an authorized merge attempt carries a set-once `consumed_at` consumption stamp instead of a resulting-Execution binding — only the failure of an actually consumed attempt is reportable to its episode. F5f (issue #269) adds the one explicit exact-head PR-authorization presentation family: its episode roots at the durably SUCCEEDED successful E6 Execution UUID under the existing `execution` identity kind (never labelling that execution failed), an authorized re-presentation attempt carries the same set-once `consumed_at` stamp (no resulting-Execution binding), and the presentation's retry-eligibility is limited to the narrowly typed transient GitHub transport classification with positively proven pre-effect evidence.
- TaskTerminalCause (issue #229) is the canonical terminal cause of an externally established cancellation, carried on the archived Task row itself. It is separate from TaskBlock: an active TaskBlock describes a recoverable condition on a current Task, while a terminal cause describes immutable archived CANCELLED history whose truthful external provenance lives on the terminal event.
- WorkflowEvent is append-oriented audit history for consequential OpenOrc facts. It is not event sourcing, current workflow state, operational logging, or runtime telemetry.
- Logical WorkflowEvent actors are owner, openorc, producer, reviewer, runtime, github. Event context stays small and safe; never store raw credentials, request bodies, prompt/guidance prose, transcripts, or duplicated canonical records.

## Security and deletion invariants

- Workspace scope is explicit on Workspace-owned operational records and must agree with parent ownership.
- Missing, cross-Workspace, and cross-Task resources should not become an information oracle at service boundaries.
- Deleting OpenOrc state never deletes or mutates GitHub engineering artifacts or runtime-owned files/configuration/credentials.
- Runtime-control credentials are represented only through opaque references and secret-bearing values must remain outside ordinary domain objects.
- Permanent account deletion converges on hard Supabase Auth-user deletion after required OpenOrc-owned credential cleanup. Supabase soft deletion is not equivalent because the Auth row remains.
- Account deletion has a durable attempt identity/state used to prevent unsafe concurrent or blind replay. Recovery decisions bind to the exact attempt being reconciled.

Read the relevant services, persistence, protocol, adapter, transport, and Supabase guides for cross-boundary changes.
