# Persistence Agent Context

## Boundary

Persistence owns durable representation and explicit data-access mechanics for OpenOrc control-plane state. It enforces database invariants and exposes focused repository operations. It does not define product workflow policy merely because a table, constraint, or query exists.

## Core rules

- Postgres is the durable source for OpenOrc workflow/control state.
- OpenOrc application tables live in the openorc schema; Supabase-managed Auth remains in auth.
- Workspace-owned operational rows carry explicit workspace_id where the model requires direct scoping; durable constraints keep that scope consistent with parent ownership.
- Stable external IDs and exact commit SHAs are persisted where reconciliation needs them. Mutable display/address fields are never sole identity.
- Raw secrets, agent transcripts, private reasoning, runtime conversational context, and arbitrary request/response bodies do not belong in ordinary application tables.
- Persistence returns database/domain facts. Translation into application errors, workflow consequences, authorization, and retry policy belongs to services.
- Schema changes stay aligned with supabase/migrations/ and relevant tests.

## Driver, pools, and transactions

- Use synchronous psycopg 3 with psycopg_pool.ConnectionPool. Do not introduce a parallel async persistence stack.
- Pools are process-local and must be created in the OS process that uses them, never inherited across an RQ fork boundary.
- The notification listener (issue #397) owns a dedicated autocommit LISTEN connection outside this pool boundary (`openorc.notifications`): an ordinary pooled connection is never held across a subscription, pool bounds are unaffected, and the listener's single extra connection is counted separately in deployment sizing.
- Pool access fails closed on PID change. Do not reuse, replace, or close a stale inherited pool.
- Pool bounds are per process; deployment sizing accounts for process count × pool size.
- Keep persistence pooler-neutral: prepare_threshold=None, no search_path dependence, no session-local GUC/state when transaction-scoped behavior suffices.
- READ COMMITTED is the normal isolation level.
- Transactions are short and composable. Repositories may use focused SELECT ... FOR UPDATE operations where semantics require a lock.
- No GitHub, Supabase Auth HTTP, Cline/runtime, model, or other external call occurs while a database transaction is open.
- Do not invent generic locking/query-builder abstractions when a focused repository operation expresses the invariant clearly.

## SQL and data conventions

- Use explicit parameterized SQL against fully-qualified openorc.* tables. Never interpolate values with f-strings.
- Use psycopg.sql only for genuinely dynamic identifiers.
- Internal records use UUID primary keys except deliberate 1:1 infrastructure identity such as Profile reusing the Supabase Auth UUID.
- Domain vocabularies use Python enums/value objects plus database text/CHECK constraints, not native Postgres ENUMs.
- Real-world instants use TIMESTAMPTZ. Python datetimes crossing this boundary are timezone-aware and normalized to UTC; reject naive datetimes.
- JSONB writes use explicit Jsonb adaptation and canonical JSON shapes defined by the domain boundary.

## Ownership and Workspace configuration

- profiles.id is the Supabase Auth user UUID. The sanctioned auth.users → profiles cascade is the account-root deletion relationship; ordinary domain foreign keys point to openorc.profiles.
- Repository identity is canonicalized by stable GitHub repository ID within a Workspace.
- Composite foreign keys are the standard durable backstop when a child stores both parent identity and workspace_id.
- Workspace settings are first-class typed columns, not a generic JSON settings bag.
- review_iteration_limit is positive and guidance defaults to blank text. Same-value configuration writes are no-ops and must not fabricate audit changes.
- default_task_budget_usd (issue #240) is a nullable positive exact numeric amount: NULL disables spending policy. A Task's authorized budget is captured atomically with its guarded start transition (coalesce, never rewritten) and its observed expenditure is derived by summing the role-agnostic retained per-session cost checkpoints, never duplicated on the Task.
- Authorization policy never moves into SQL repositories merely because persistence can join the necessary rows.

## GitHub installation routing (issue #57)

- github_installations carries direct Workspace scope, stable external installation/account IDs, and mutable observed account/suspension facts; one canonical record exists per (Workspace, external installation ID), and the same external installation may exist independently in other Workspaces.
- Repository routing is a single nullable github_installation_id column: one route by construction, and the composite (github_installation_id, workspace_id) foreign key hooked on github_installations (id, workspace_id) makes cross-Workspace routing unrepresentable.
- The route FK is NO ACTION DEFERRABLE INITIALLY DEFERRED: hard installation deletion is blocked while a Repository routes to it (forced IMMEDIATE inside the delete transaction, mirroring the Connection-reference pattern), and unbinding the route is the explicit operation. Workspace aggregate deletion removes installation records in its ordered sequence.
- Reconciliation upserts observations (login/type, suspended_at) and never rewrites stable identity — the OpenOrc UUID, Workspace, external installation ID, or the stored GitHub account ID (trusted facts reporting a different account ID fail closed at the service boundary as a conflict). Datetimes cross into TIMESTAMPTZ columns only UTC-normalized; naive values are rejected at the persistence boundary. No GitHub token, private key, PAT, or human OAuth credential is persisted.

## Connections and runtime-control credentials

- connections and workflow_role_bindings carry direct Workspace scope.
- Exactly one role binding exists per (Workspace, role) in v1. Its concrete role-session configuration is one nullable `runtime_config` JSONB column (issue #433) carrying the adapter-specific nested configuration as an opaque canonical mapping — the concrete adapter (v1: Cline) owns the authoritative typed schema, and no field-specific SQL constraints or provider catalog tables exist — plus a nullable verbatim role-prompt override.
- Connection.auth_reference is opaque and nullable. Raw credential material never appears in openorc.* tables.
- Connection.safe_config is non-secret canonical JSON only. Its concrete v1 fields are the Cline adapter schema (issue #188): repository_base plus the optional adapter-validated control_endpoint; an absent endpoint leaves a stored Connection unattachable until configured, and no SQL layer validates URL contents.
- The Phase 1 Connection-level reported_provider/reported_model observation columns are retired (issue #188): no Connection-level runtime-reported columns exist; runtime-reported session provenance lives on task_agent_sessions.
- enabled is Owner eligibility, not runtime health. session_capacity is Owner-configured admission control, not runtime-discovered state.
- owner_editable (issue #483) is the runtime-neutral configuration-authority fact: default true preserves the established bring-your-own behavior for every row; false marks a wholly operator-configured Connection that only trusted server-internal provisioning may create, maintain, or remove. It is never a public write target — ordinary update paths never write the column — and aggregate-deletion guards read it under the same row locks.
- retired (issue #486) is the permanent-decommissioning fact: `NOT NULL DEFAULT false`, pure additive, written only by the dedicated `retire_connection` primitive (`enabled = false`, `auth_reference = null`, `retired = true` atomically under the caller's row lock); no statement ever writes it back to false. The durable `connections_retired_invariants` constraint makes a retired row permanently protected, disabled, and credential-free, so a later re-enable or credential install is unrepresentable. Aggregate-deletion guards read it under the same row locks.
- Supabase Vault is the sole encrypted store for OpenOrc-owned secret purposes. Raw secret values never live in ordinary openorc.* tables.
- The shared exact-ID Vault storage primitive, persistence/vault_exact_id.py (issue #141), is the only module that queries vault.*: create, decrypt-on-read, decrypt-free existence, in-place update, and targeted delete by exact secret UUID, with no browsing or search surface. Purpose-specific modules call the primitive and own their own reference codecs and service semantics — persistence/runtime_control_secrets.py owns the v1 Connection auth_reference today, and a later Profile-scoped GitHub user-refresh credential module will define its own distinct opaque reference format over the same primitive. Purpose references are never cross-parseable.
- Existence checks do not decrypt. Decrypted values cross this boundary only for immediate wrapping by the trusted secret-bearing service/adapter boundary.
- Browser-facing roles have no Vault access. vault must remain outside exposed Data API schemas.

## Tasks and sessions

- At most one current Task exists per (Repository, stable GitHub issue ID); archived attempts remain unrestricted history.
- archived_at is coherent with terminal Task status. archive_task is the terminal mutation path; ordinary status updates are nonterminal.
- Every authoritative Task-state write is conditional on expected state_token and rotates it atomically.
- The canonical feature branch is nullable initially, bound once, and unique among current Tasks in a Repository.
- current_plan_revision_id and current_owner_gate_id are pointers only. Never duplicate target content/outcomes on Task and never add a singular current Execution pointer.
- Exactly one TaskAgentSession exists per (Task, role). Establishment never silently repoints an existing binding.
- Session initialization facts external_session_id, initialized_at, effective_config_snapshot move coherently. The snapshot does not freeze live role provider/model/prompt values solely for reconstruction. LOST/ENDED never create a successor binding.
- A non-null external_session_id is unique within its Connection.
- `list_task_agent_sessions_by_external_session_id` is the read-only exact external-session lookup for the durable construction-context resolver (issue #189): zero matches and multiple matches (possible only across Connections) are returned as plain facts and classified by the calling service — never guessed in persistence.
- Active Connection occupancy is CONNECTING or READY; services own admission decisions.

## Planning, review, gates, attempts, requests, blocks, and PRs

- PlanRevisions are insert-only immutable history with per-Task revision numbering.
- ReviewLoops preserve their effective iteration limit. ReviewIterations bind one exact subject and become immutable when finalized.
- Planning-review subjects and PR-review subjects are structurally distinct. PR review binds TaskPullRequest + exact head SHA.
- Reviewer outcome/finding coherence is enforced durably: ACCEPTED has zero findings; CHANGES_REQUESTED has one or more.
- OwnerGates are one-shot immutable decisions after resolution. Their subject coherence must match gate type.
- Resolving a gate requires it still be pending/current and the Task state_token still match; stale attempts apply nothing.
- Executions are historical attempts anchored to the Producer session. Do not add a single-active-execution or current-execution persistence assumption.
- RuntimeRequest correlation identity is full-history within the Producer session; resolution/expiry/cancellation is one-shot.
- TaskBlocks retain reason/context after resolution; block resolution does not encode a universal next state.
- Since the F7c cutover (issue #282), the universal BLOCKED invariant is durable: `task_blocks_task_unresolved_uniq` forbids two unresolved TaskBlocks per Task (multiples only — zero unresolved blocks on a non-BLOCKED Task is legitimate), and deferred constraint triggers validate at commit that every current BLOCKED Task carries exactly one unresolved TaskBlock plus one exact current pending exceptional gate bound to it. The shared assertion (`assert_blocked_task_gate_invariant`) runs through a no-argument trigger wrapper over Task, gate, and block mutations; archived Tasks and non-blocked Tasks assert nothing beyond the backstop, so historical pending exceptional gates and superseded ordinary gates remain legal. Since the #491 forward corrective migration, the current-BLOCKED requirement carries exactly one narrow exemption: a Task whose set-once #317 terminalization commitment is durably committed is exempt from the pending-exceptional-gate requirement — the legitimate two-stage intermediate state (gate resolved, current-gate pointer cleared, nonterminal primary status retained) between the terminal decision and the finalizer's archival — while the universal backstop and every other check stay in force for Tasks without the commitment.
- TaskPullRequest is unique per Task for the Task lifetime. Observed head/base/state/merge data updates in place; exact review identity lives on ReviewIteration, not on the mutable current head.
- Use only query-driven indexes and durable uniqueness constraints that serve demonstrated access/invariant needs.

## Workflow events

- WorkflowEvent persistence is INSERT-only append history. No ordinary update/upsert/rewrite path exists.
- Events are not event sourcing and never reconstruct canonical current Task state.
- task_id, when present, must agree with Workspace scope.
- Generic subject_type/subject_id is a both-or-neither pair for distinct modeled subjects; do not duplicate Task identity there when task_id already expresses the subject.
- Event context is small canonical JSON and never contains credentials, tokens, Workspace guidance, prompts/templates, transcripts, or duplicated canonical records.
- Read paths are bounded and deterministically ordered.

## Deletion ownership

- ON DELETE CASCADE is reserved for true ownership edges. Scope-consistency, cross-reference, historical-linkage, and upward current-object edges are restrictive/deferred where required. Do not add cascades mechanically.
- OpenOrc deletion never calls external systems and never mutates GitHub/runtime-owned artifacts.
- Aggregate deletion is explicit and ordered. Clear upward current pointers where required, remove owned descendants through the sanctioned ownership graph, then remove the aggregate root.
- Only archived Tasks are purgeable through the administrative purge path.
- Connection hard deletion is restrictive when historical/configuration references exist. Disconnect is the explicit revoke of enabled/auth_reference state; it is not equivalent to deleting history.
- The account root is auth.users. Permanent account deletion relies on hard Auth-user deletion after external cleanup; Supabase soft deletion leaves the OpenOrc graph in place.

## Administrative deletion concurrency

- Destructive administrative reads use explicit row locks so credential cleanup and aggregate deletion inspect the current protected state they mutate.
- Workspace deletion takes the Workspace root lock before enumerating/deleting children, preventing concurrent child insertion from entering the aggregate mid-delete.
- Account deletion takes the Profile root lock for the claim/cleanup transaction.
- The account-deletion attempt state is a coherent tuple: either no attempt state exists, or state + exact attempt UUID + establishment timestamp all exist.
- Attempt-state writes are compare-and-swap against the exact attempt they own. One invocation must never clear or advance another attempt.
- Lease comparisons use the database clock.
- Owner-mutation barrier reads use FOR KEY SHARE so ordinary guarded mutations serialize correctly against the account-deletion FOR UPDATE claim while remaining compatible with one another.

Read supabase/AGENTS.md for migration/Auth/Vault deployment rules and domain/services guidance for semantic changes.

## Focused concurrency and reconciliation contracts

- Webhook delivery records deduplicate by GitHub delivery GUID, retain only bounded safe classification/routing metadata, and are distinct from durable Workspace routing fan-out rows. A duplicate delivery never becomes a second effect; dispatch must recheck the current repository route.
- Canonical TaskPullRequest observations update only the already-created record. Lock and verify Task/Workspace/PR identity, never upsert a replacement PR or turn a different stable GitHub PR ID into the canonical one; a changed head and base-only movement are distinct observations.
- Task role-session capacity admission locks all distinct relevant Connection rows in stable order and counts CONNECTING and READY bindings. An already-admitted role binding is reused; a terminal LOST/ENDED binding cannot be replaced.
- FIFO Task admission uses `tasks.queued_at` set by the database clock exactly on queue entry and cleared on exit. Serialize queue arbitration through its durable database lock; process memory, RQ order, and Task creation time are not authority for FIFO.
- The Profile-scoped GitHub user authorization record stores only stable human identity, an opaque Vault refresh reference, and forward-only lifecycle/generation facts. Refresh rotation and revocation are compare-and-swap guarded; raw credentials never enter ordinary rows. Vault deletion and pointer clearing must not leave a dangling active authorization.
- Role binding configuration writes are whole-record and Workspace/Owner-scoped; the adapter-specific `runtime_config` is validated through the addressed Connection's adapter-specific contract, with a nullable verbatim role-prompt override. Do not treat an existing TaskAgentSession as mutable configuration.
- `REVIEW_RESOLUTION` settlement is a distinct Reviewer-driven terminal gate outcome, not an Owner APPROVED/REJECTED stamp. A Reviewer-driven change request at an ordinary pending approval gate may retire its currency without falsely resolving it as an Owner decision.
- One-shot external-effect intents (Interrupt and PR close) persist their exact Task/session/PR/Owner identities atomically with the controlling Task transition. Never discard a pending or uncertain effect merely because the Task is archived.
- The Task's immutable terminal cause for a confirmed closed-unmerged canonical PR is separate from a recoverable TaskBlock. Keep archival, status, terminal cause, and current-Task uniqueness coherent.
- Terminalization (issue #317) is one authoritative model: every terminal authority commits the exact-Task set-once commitment (`terminalization_outcome`/`terminalization_origin`/`terminalization_established_at` plus the one-shot `cleanup_send_claimed_at`/`cleanup_send_settled_at` evidence) atomically with its existing decision composition instead of archiving inline, and the shared terminal finalization owns the bounded optional Cline cleanup and the mandatory archival. The commitment is never cleared and stays truthful history after archival; the commitment columns are written only by the guarded conditional commit (expected state token, non-archived, NULL commitment) and the claim/settle CAS pair. The detached terminal cleanup (issue #344) commits the claim CAS and its `terminal_cleanup` receipt companion (the Task-UUID-rooted `terminal_cleanup_claim` identity, expecting the canonical `workspace_result` family) in one composed transaction strictly before the admission, only after the read-only eligibility/safety establishment passes; the attributable settlement (issue #345) closes the claim exactly once — atomically with the receipt's truthful settlement — and a settled or past-deadline claim never re-dispatches, while the claim/settle CAS pair remains the only claim writer. No second cleanup ledger exists.
- Detached-turn receipts (issues #322/#348) are the durable claim-to-turn evidence binding an existing one-shot claim identity to the exact authoritative TaskAgentSession binding and, after admission, to the acknowledged opaque turn reference. The partial unique index keeps at most one unsettled (claimed/admitted) receipt per session binding and one bound turn reference per binding; the forward-only claimed→admitted→settled/refused transitions and the unique-per-receipt staged early-completion handoff (consumed exactly once by the attach, then deleted) are conditional writes that never rewrite terminal rows. The set-once `contradicted_at` marker records an explicitly observed contradictory turn identity and permanently blocks that receipt's settlement; stale replays are rejected at the service boundary against the consumed ordering markers the settled receipts already record. Receipts and staged candidates carry safe identity/outcome facts only — never prompts, transcripts, or SDK payloads. The historical table/column names (`openorc.task_hub_run_receipts`, `run_id`) and the stored `kind` tokens (`run.completed`/`run.failed`) are retained physical encoding: the persistence layer maps the runtime-neutral domain vocabulary onto them, and no runtime-specific schema change is ever required by the detached-turn boundary.
- Detached session establishment (issue #324) adds the `session_initialization` receipt operation with the minimum separate provisional establishment evidence a CONNECTING binding deliberately does not carry: a nullable `created_external_session_id`, the dispatch-composed non-secret `effective_config_snapshot`, and optional reported provenance — nullable at table level, conditionally required for initialization receipts and forbidden for every other operation. The authoritative binding keeps its NULL external identity until a validated `session_ready` finalizes CONNECTING→READY through the existing lifecycle primitive; settlement resolves an initializing session through the receipt's provisional identity joined within the binding's own Connection scope. The bootstrap stage chain gains `prepare_dispatched` — the durable PREPARE-dispatch marker committed strictly before the send, so a replayed or raced post-readiness continuation can never re-dispatch a possibly-delivered control. With the detached workspace PREPARE (issue #334) the same marker is the outstanding `planning_bootstrap_prepare` receipt's stage evidence: the marker and the receipt commit in one transaction strictly before the registration/admission, the observed completion records the claim-bound `prepared` stage inside its own settlement transaction, and the durably dispatched state is the Level 2 bootstrap family's still-current failed operation — a confirmed failure escalates through the existing disposition machinery instead of being rejected as stale, and a settled PREPARE receipt without a newer stage stays the never-re-dispatched honest unresolved state.
- The stranded-initialization maintenance read (issue #496) is the exact-Task enumeration behind the deployment-operator maintenance command: only a current Task's outstanding `admitted` `session_initialization` receipts joined to their bindings — with the provisional external identity and the acknowledged turn reference the consultation consumes — are candidates; claimed, settled, refused, contradicted, and terminal-Task receipts never surface, and the read is never a poll.

## Notification publication (issue #398)

- The committed change-notification triggers (migration `20261126120000_add_notification_publication_triggers.sql`) are the only publication mechanism: narrowly scoped PostgreSQL triggers publish identifier-only hints on the fixed G4a channel; no persistence or service code publishes notifications, and no additional notification ledger exists. See `src/openorc/notifications/AGENTS.md` for the contract and the coverage-map rules.
- Trigger functions live in the private openorc schema, fully qualified, not SECURITY DEFINER, no dynamic SQL, revoked from PUBLIC. They publish hints only — no business writes, state inference, or audit generation — and existing DB invariant triggers are untouched.
- Retained cost checkpoint writes on `task_agent_sessions` (`retained_cost_usd`/`cost_observed_at`/`updated_at`) are included in task notifications: G4 communicates canonical retained application cost facts through G2 re-reads, while raw transient usage/activity stays out of scope. Cost accounting, budget enforcement, and Continue are unchanged by publication.
- Deletion publishes OLD row identities through the ordered aggregate-deletion sequences and ownership cascades; workspace removal publishes its own identity for stream invalidation. Publication introduces no new foreign keys and no deletion-graph change.

Read `supabase/AGENTS.md` for schema and migration requirements and services/domain guidance for authority semantics. Prefer concrete repository functions, schema constraints, and regression tests over embedding issue implementation narratives here.
