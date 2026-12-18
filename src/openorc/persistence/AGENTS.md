# Persistence Agent Context

## Boundary

Own durable representation, database invariants and focused data access. Services own authorization, workflow policy, error classification, retries and effects. Postgres is canonical control truth; product schema openorc, Auth managed separately.

- Explicit Workspace scope and composite identity FKs; constraints are not caller authorization. Stable external IDs/exact SHAs, not mutable presentation identity.
- No raw secrets, prompts, transcripts, private reasoning or arbitrary provider payloads. Preserve one canonical storage home per fact. Keep migrations, models and tests aligned; query-driven indexes, no generic repository/locking framework.

## SQL and transactions

- Synchronous psycopg 3 / psycopg_pool.ConnectionPool, PID-scoped and process-local; fail closed on PID change, never use/replace/close inherited pools after fork. Dedicated autocommit LISTEN connection separate from pool.
- Transaction-pooler neutral: prepare_threshold=None, qualified tables, no search_path/session-local state. READ COMMITTED normally. Parameterized SQL, psycopg.sql only for identifiers.
- UUID keys except deliberate 1:1 infrastructure identity; text/CHECK enums; TIMESTAMPTZ and aware UTC datetimes; explicit Jsonb adaptation.
- Short composable transactions/savepoints, focused locks and conditional writes; never external I/O in transaction. Use DB clock for durable due/lease/queue facts.

## Durable identity and configuration

- Profile identity equals Auth UUID; sanctioned auth.users cascade, ordinary FKs to profiles. Stable Repository/GitHubInstallation identities within Workspace; installation route composite FK, restrictive deferred deletion forced IMMEDIATE; unbind explicitly first. Webhook GUID dedupe independent of scoped fan-out; safe classification only.
- Profile GitHub authorization preserves stable human identity, opaque Vault reference and forward-only generation; rotation/revocation CAS and atomic pointer/secret coherence.
- Typed Workspace settings and immutable authorized Task budget at Start; no duplicate retained spend total. Same-value writes no-op.
- One role binding per Workspace/role; opaque nullable adapter-specific runtime_config and verbatim prompt override, no provider-specific SQL. Connection safe_config non-secret, not endpoint validity or health proof. Session provenance separate.
- Protection immutable by ordinary updates; only trusted retirement writes retired irreversibly, disables and clears credential reference under lock. Preserve historical links and serialize routing/retirement/deletion.
- Vault exact-ID access only through vault_exact_id.py; distinct purpose reference codecs, no enumeration, raw secret only in trusted redacted path. Decrypt-free existence check; atomic creation/rotation/targeted removal. See Supabase guide for grants.

## Workflow storage

- Current Task uniqueness by Repository/stable issue, unrestricted archived history. Guard state mutations by expected token and rotate atomically; archive_task owns terminal mutation. Canonical branch set once/exclusive, current plan/gate pointers identify only.
- One binding per Task/role; exact external ID unique within Connection; cross-Connection lookup returns matches without guessing. READY initialization facts coherent; provisional identity on receipt only. Never replace LOST/ENDED or freeze future role config.
- Capacity counts CONNECTING and READY; lock distinct Connections in stable order, reuse reservations. Workspace arbitration serializes FIFO; queued_at DB-clock entry/exit.
- Immutable PlanRevision and finalized ReviewIteration, exact subjects, fixed ReviewLoop budget. Gate resolution one-shot pending/current/token-guarded; preserve Reviewer SETTLED and superseded pending history. Execution and RuntimeRequest retain full scoped history; no singular-active assumption.
- At most one unresolved TaskBlock, deferred commit-time current BLOCKED invariant with exact pending exceptional gate; only set-once terminalization commitment exempts pending gate. Preserve legitimate historical gates. Canonical PR unique for Task lifetime, scoped updates to same record; review head separate from base.
- Append-only WorkflowEvents with scoped nullable Task and coherent modeled subject type/id; safe context, deterministic bounded reads.

## Effect evidence and concurrency

- Commit one-shot claims and exact controlling identities before effects; preserve unresolved/uncertain evidence even after archival. Level 2 episode/attempt uniqueness, exact successor and consumption bindings, set-once escalation; inspect owning repositories and migration constraints.
- Detached receipt binds original authorized attempt, exact TaskAgentSession and opaque turn reference. At most one unsettled receipt per binding, unique reference per binding. Forward-only conditional writes, no terminal rewrite; staged early completion unique and consumed once at acknowledgement. Contradiction set-once vetoes settlement; retain ordering evidence.
- Physical legacy Hub names map to neutral domain vocabulary. No raw SDK payload/prompt storage. Initialization receipt provisional ID/config/provenance coherent with scoped CONNECTING binding. PREPARE dispatch marker/receipt commit together; outstanding marker never authorizes replay.
- Terminalization commitment set-once; cleanup claim/receipt atomic, settle together; unsettled claim defers archival, expired/settled/uncertain never redispatched. Exact Interrupt and PR-close obligations retain forward-only history.
- Offline stranded-initialization enumeration only scoped current admitted initialization receipt with provisional identity and acknowledged reference; exclude contradicted/terminal history. Not a polling surface; services re-prove.
- CASCADE true ownership only, restrictive/deferred cross-reference/current pointers; ordered aggregate deletion, clear pointers first. Only archived Tasks purgeable. Connection hard deletion restrictive; disconnect clears eligibility/credentials, not history.
- Destructive reads lock exact subject; Workspace root before enumeration/insertion races; account claim/cleanup locks Profile root. Account deletion exact attempt CAS/DB-clock lease, all-or-none state/id/time; barrier FOR KEY SHARE against deletion FOR UPDATE. Hard Auth deletion after cleanup, no competing graph delete.

## Notifications

Only committed SQL triggers publish identifier hints, not service/repository calls. Private qualified functions, no SECURITY DEFINER/dynamic SQL, PUBLIC revoked. Preserve invariant triggers, cost invalidation and OLD identity on deletion; no notification ledger or additional deletion graph. See notifications guide and migration coverage map.

## Supabase-owned schema reads

Core reads the Supabase-owned Auth schema read-only where an authoritative current fact must be consulted directly — the MCP admission's live-session lookup (issue #525) reads `auth.sessions`/`auth.oauth_clients` through `auth_sessions.py`: exact parameterized correlation (session ID, user ID, OAuth client ID, authoritative `not_after`), no mutation of Supabase-owned rows, no parallel grant store, and no caching of positive revocation authority. Translating an infrastructure failure of such a lookup into the unavailable vocabulary — never into a revoked-credential claim — is the service layer's concern.

Read supabase, domain and service guides. Exact columns, queries and constraints belong to migrations, repositories and focused tests.
