# Persistence Agent Context

## Boundary

Persistence owns durable representation, database invariants and focused data-access operations. Services own authorization, workflow policy, application-error classification, retries and external effects.

- Postgres is the control-plane source of truth. Application tables live in `openorc`; Supabase-managed Auth remains in `auth`.
- Scope operational rows explicitly by Workspace where required. Use composite foreign keys to keep parent identity and Workspace scope coherent; constraints are not caller authorization.
- Persist stable external identities and exact commit SHAs, not mutable display/address fields as identity. Never store raw secrets, prompts, transcripts, private reasoning, runtime-owned conversational state or arbitrary provider payloads.
- Keep schema, migrations, domain types and regression tests aligned. Prefer demonstrated query-driven indexes and focused repository operations over generic query/locking frameworks.

## Driver, SQL and transaction discipline

- Use synchronous psycopg 3 and psycopg_pool.ConnectionPool. Pools are process-local, created in the process that uses them; PID change fails closed. Never reuse, replace or close inherited pools after an RQ fork. Size by process count × pool bounds.
- The notification listener uses a separate dedicated autocommit LISTEN connection, not a pooled connection held across subscription; account for it separately in deployment sizing.
- Remain transaction-pooler neutral: prepare_threshold=None, fully qualified tables, no search_path or unnecessary session-local state. READ COMMITTED is normal.
- Use explicit parameterized SQL, never interpolated values; psycopg.sql only for dynamic identifiers. UUID primary keys except intentional 1:1 infrastructure identity. Domain enums map to text/CHECK constraints, not native Postgres ENUMs.
- Use TIMESTAMPTZ and UTC-normalized aware datetimes; reject naive values. Adapt canonical JSONB explicitly with Jsonb.
- Keep transactions short and composable. Use focused row locks where required; never hold transactions across external HTTP, runtime, model or other I/O.

## Workspace configuration and GitHub identity

- Profile identity is the Supabase Auth UUID. The sanctioned account-root cascade is auth.users → profiles; ordinary domain FKs reference profiles. Repository identity is stable GitHub repository ID within Workspace.
- Workspace settings are typed columns. Review limit is positive; guidance defaults to blank. Same-value configuration writes are no-ops. Nullable positive exact numeric default_task_budget_usd disables policy when NULL. Freeze authorized Task budget atomically at Start, never rewrite; derive retained spend from all session checkpoints, never duplicate the total on Task.
- GitHub installations are unique per (Workspace, external installation ID); stable account ID is immutable. Reconcile only observed mutable facts; different account identity is a service conflict. Repository has one nullable installation route, with composite Workspace FK. Restrictive deferred FK is forced IMMEDIATE on installation deletion; unbind explicitly before deleting. Aggregate deletion uses the ordered ownership path.
- Webhook delivery deduplicates by delivery GUID; retain bounded safe metadata separately from Workspace routing fan-out rows. Recheck the current route before dispatch.
- Profile GitHub user authorization stores stable human identity, opaque Vault refresh reference and forward-only lifecycle/generation facts. Rotation/revocation use CAS; Vault removal and pointer clearing cannot leave dangling active authorization.

## Connections and credentials

- Connections and role bindings carry Workspace scope; one role binding per (Workspace, role). Configuration uses opaque canonical nullable adapter-specific runtime_config JSONB and verbatim nullable role-prompt override. No provider catalogs or provider-field SQL policy. Role configuration writes are whole-record and scoped; existing Task sessions are not mutable configuration.
- Connection safe_config is non-secret adapter-owned JSON; missing control endpoint is unattachable, not an SQL URL-validation concern. Reported runtime provenance belongs on session records, not Connection. enabled expresses eligibility, not health; configured capacity is admission control.
- owner_editable defaults true; protected rows are operator-configured. Ordinary updates cannot write protection. Only dedicated retire_connection sets retired irreversibly, atomically disabling and clearing auth_reference under the caller's lock. Retired rows are permanently protected, disabled and credential-free; no re-enable/credential install. Aggregate protection/retirement reads use the same mutation locks.
- Supabase Vault is the sole encrypted store for OpenOrc-owned credentials. Ordinary rows carry opaque nullable references only; browser roles have no Vault access and Vault is outside exposed Data API schemas.
- `vault_exact_id.py` alone queries vault.*: create, exact-ID decrypt/read, decrypt-free existence, in-place update and targeted delete. No browse/search. Purpose-specific modules own distinct non-cross-parseable reference codecs; decrypted values cross only into the trusted redacted service/adapter boundary.

## Tasks, sessions and admission

- At most one current Task per (Repository, stable GitHub issue ID); retain unrestricted archived history. Terminal status and archived_at are coherent; archive_task is the terminal mutation path. Authoritative Task-state writes require expected state_token and rotate it atomically.
- Canonical branch is initially nullable, bound once and unique among current Tasks in a Repository. Current plan/gate pointers do not duplicate subject content; no singular current Execution pointer.
- Exactly one TaskAgentSession per (Task, role). Never silently repoint or replace a LOST/ENDED binding. Initialization identity, timestamp and effective snapshot are coherent; snapshot is not a freeze of role configuration for later authorized reconstruction. External session ID is unique within Connection; cross-Connection exact-ID lookup returns all matches as facts, never guesses.
- Capacity counts CONNECTING and READY. Lock all relevant distinct Connection rows in stable order and reuse existing reservations. Services decide admission. Serialize FIFO arbitration through durable Workspace locking; queued_at uses database clock on entry, cleared on exit. Process memory, RQ order and Task creation time are not FIFO authority.

## Review, gates and workflow records

- PlanRevisions are insert-only immutable numbered history. ReviewLoops preserve effective limits; ReviewIterations bind one exact subject and become immutable at finalization. Planning and PR review subjects are distinct; PR review binds canonical TaskPullRequest and exact head SHA. ACCEPTED has no findings; CHANGES_REQUESTED has at least one.
- OwnerGate subjects match their type. Resolution is one-shot, pending/current and state-token guarded. REVIEW_RESOLUTION can settle via Reviewer decision; retirement of superseded ordinary gates must not fabricate Owner approval/rejection.
- Executions are historical Producer-session attempts; no single-active or singular-current persistence assumption. RuntimeRequest correlation is full-history within Producer session and settlement is one-shot.
- TaskBlocks retain reason/context after resolution; resolution is not a universal next-state instruction. At most one unresolved block per Task. Deferred commit-time constraints require every current BLOCKED Task to have one unresolved block and exact current pending exceptional gate bound to it. The narrow exemption from the pending-gate requirement is the committed set-once terminalization intermediate state, not ordinary BLOCKED Tasks. Preserve the uniqueness backstop and historical gate legality.
- TaskPullRequest is unique for Task lifetime. Reconciliation locks and verifies exact Task/Workspace/PR identity, updates observations on that record only; never replace identity. Exact reviewed head lives on ReviewIteration; base-only movement is distinct from changed head.
- WorkflowEvents are append-only, not event sourcing. Scope nullable task_id to Workspace; subject_type/subject_id are both-or-neither for distinct modeled subjects. Small safe event-specific JSON only, no credentials, prompts, transcripts or duplicated canonical state. Bound reads with deterministic ordering.

## Durable effects, terminalization and detached turns

- Commit one-shot effect claims (including Interrupt and PR closure) with their exact controlling Task/session/PR/Owner identities. Preserve pending/uncertain evidence even after archival; never infer non-delivery from silence.
- One set-once terminalization commitment (outcome/origin/established_at), written by guarded conditional commit, never cleared. Preserve closed-unmerged terminal cause separately from recoverable blocks. Shared finalization owns optional cleanup and mandatory archival; cleanup claim/settle CAS pair is the only claim writer.
- Terminal cleanup claim and exact detached receipt commit atomically before admission, after eligibility/safety proof. Use the Task-rooted terminal_cleanup_claim and workspace_result family. Settle claim and receipt atomically. Never redispatch settled, expired or uncertain cleanup; no second ledger.
- Detached receipts bind the existing authorized attempt to the exact TaskAgentSession and admitted opaque turn reference. At most one unsettled claimed/admitted receipt per binding and one bound turn reference per binding. Forward-only claimed → admitted → settled/refused conditional writes never rewrite terminal rows. Unique staged early completion is consumed once on acknowledgement attach, then deleted. Set-once contradicted_at permanently prevents settlement; preserve consumed ordering markers for service stale-evidence checks.
- Receipts/staging store safe evidence, never raw SDK payloads or prompts. Historical physical names task_hub_run_receipts/run_id and stored run.completed/run.failed tokens map to neutral domain vocabulary; do not leak concrete runtime semantics into shared contracts.
- Initialization receipts alone carry provisional created_external_session_id, non-secret effective configuration and optional provenance, with conditional coherence. CONNECTING binding external identity remains NULL until validated session_ready establishes READY. Join provisional identity to exact binding/Connection scope.
- Bootstrap PREPARE dispatch marker and planning_bootstrap_prepare receipt commit together before external effects; attributable settlement records prepared under the claim. A dispatched PREPARE without a newer stage remains outstanding; never redispatch a possibly delivered control.
- The offline stranded-initialization maintenance query enumerates only exact current Task admitted initialization receipts with provisional identity and acknowledged turn reference, joined to authoritative bindings in scope; excludes contradicted receipts and terminal history. Not a polling surface; services re-prove eligibility and settlement.

## Deletion and concurrency

- CASCADE only for true ownership. Keep cross-reference, historical and upward-current-object edges restrictive/deferred as needed. Aggregate deletion is explicit and ordered: clear upward pointers, remove owned descendants, then root. No external system mutations.
- Only archived Tasks are administratively purgeable. Connection hard deletion remains restrictive for historical/configuration references; disconnect revokes enabled/auth_reference, not history.
- Destructive reads lock the current subject. Workspace deletion locks its root before child enumeration to serialize child insertion; account-deletion claim/cleanup locks the Profile root. Account deletion uses hard Auth-user deletion after credential cleanup, never Supabase soft deletion or a competing graph delete.
- Account-deletion attempt state is all-or-none state + attempt UUID + established timestamp. CAS only the exact owned attempt; lease comparisons use database clock. Owner-mutation barrier reads use FOR KEY SHARE against the deletion FOR UPDATE claim.

## Notification publication

- Only the committed PostgreSQL notification triggers publish identifier-only hints on the fixed channel. No service/repository publication or notification ledger. See `src/openorc/notifications/AGENTS.md` for channel and coverage-map rules.
- Trigger functions are private, fully qualified, not SECURITY DEFINER, no dynamic SQL, revoked from PUBLIC. Hints never perform business writes, infer state or generate audit; preserve invariant triggers.
- Retained session-cost checkpoint writes invalidate canonical Task cost reads, not raw runtime telemetry. Deletion publishes OLD row identities through ordered deletions/cascades; Workspace removal invalidates the stream. No new deletion graph or FKs for publication.

## Cross-boundary guidance

Read `supabase/AGENTS.md` for schema/Auth/Vault migration rules and domain/services guides for authority semantics. Consult focused repository functions, migrations and regression tests for exact implementation details. Runbooks own operational procedures; issues and PRs own implementation history. Amend durable invariants rather than append issue narratives or superseded migration stages.
