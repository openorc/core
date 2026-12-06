# OpenOrc developer guide

This guide contains the development, configuration, testing, and local-stack reference for the current implementation. The product overview lives in [the repository README](../README.md). For persistent standalone deployments, follow the [self-hosting guide](self-hosting.md), not the devserver or the developer migration workflow. Keep production credentials out of the development `.env`.

**Execution-mode status:** Both execution modes are implemented over one shared operation-invocation boundary: `regular` (default) executes operations through the API process's bounded local executor and needs no Valkey or worker, and `queue` delivers the same operations through RQ/Valkey workers. The commands below describe the tooling that exists now.

## Local development (Python)

The Python control plane targets Python 3.13. The repository commits a portable toolchain contract that developer workstations, agent runtimes, CI, and hosted deployment environments consume identically; only environment bootstrap differs:

- `pyproject.toml` — direct dependencies (exact-pinned) and tool configuration
- `uv.lock` — the committed, solver-resolved transitive dependency graph
- `.python-version` — the exact default interpreter version
- uv itself is governed by `[tool.uv] required-version`, a **minimum** supported version (`>=0.13.7`) rather than an exact pin: the floor is what externally managed dependency automation (Dependabot) stays compatible with. CI pins the exact uv version explicitly in its setup-uv step, and lockfile operations must run under that version

### One-time setup

```bash
# Install a uv version satisfying the repository requirement
# (see [tool.uv] required-version; CI pins 0.13.7 exactly).
uv --version   # must satisfy the repository requirement
uv sync        # creates or updates the local .venv from uv.lock (dev group included)
```

### Canonical commands

```bash
.venv/bin/python -m pytest                 # tests
.venv/bin/python -m ruff check .           # lint
.venv/bin/python -m ruff format --check .  # format check
.venv/bin/pyright                          # static type checks
.venv/bin/python apps/api/main.py          # API process (GET /healthz)
.venv/bin/python apps/worker/main.py       # RQ worker process
```

uv is the dependency/build tool, not a runtime dependency: environments that receive a prepared environment run the same entrypoints with their own interpreter (`python apps/api/main.py`). API and worker configuration comes from environment variables (see `.env.example`); the launchers do not load `.env` themselves. Neither process requires persistent local filesystem state.

### Execution modes

`OPENORC_EXECUTION_MODE` selects where logical operations are delivered; both modes invoke the same shared application services, and Postgres remains the durable authority.

- **`regular` (default):** the API process executes operations through one bounded local executor per serving process (`OPENORC_LOCAL_EXECUTOR_WORKERS`, default 2, minimum 1; `OPENORC_LOCAL_EXECUTOR_PENDING`, default 8, minimum 1 — both running and waiting work are bounded). No RQ worker and no queue backend are required, started, or contacted. The RQ worker refuses to start in regular mode.
- **`queue` (opt-in):** operations are delivered through RQ/Valkey to independently deployed workers. This mode requires an explicitly supplied `VALKEY_URL` and fails configuration/startup without one; no implicit localhost backend is ever selected. It additionally requires the detached-turn observation registration transport — `OPENORC_QUEUE_OBSERVER_REGISTRATION_URL` (the serving API/control-plane base URL hosting the one long-lived observer) and `OPENORC_QUEUE_OBSERVER_REGISTRATION_SECRET` (the deployment-level shared secret for its private authenticated handshake). The serving API process hosts the observation host, never an RQ workhorse; the v1 deployment assumption is one API instance per deployment.

### Detached-turn dispatch, the queue observer, and cutover (issues #346/#347)

Both execution modes dispatch every ordinary agent turn (planning bootstrap and prepare, initial PLAN and REVISE, planning REVIEW, authorized implementation and its F4-authorized retry, PR compose, PR review and remediation, Owner↔Reviewer discussion, Owner Resume, and terminal cleanup) through the same shared detached-dispatch services. The mode selects only the transport and the observation registrar seam:

- **`regular`:** the serving process hosts exactly one detached-turn observation host; its bounded local executor runs the F1 operations, and its late-bound continuation submitter feeds follow-on work back into that executor.
- **`queue`:** short RQ jobs decode the same strict operation envelope, resolve their process-local dependencies after any RQ fork (the database pool is the PID-scoped lazy boundary; no pool, client, or handle crosses a fork), register the exact session through the private authenticated handshake against the serving API process's long-lived observer (`OPENORC_QUEUE_OBSERVER_REGISTRATION_URL` + `OPENORC_QUEUE_OBSERVER_REGISTRATION_SECRET`), record the accepted/known-refused/uncertain admission outcome on the durable receipt, and exit — the worker never waits for a model response, never hosts an observer, and never implements a second receipt/settlement/continuation policy. The independently observed completion settles through the same shared correlation seam, and the observer's post-commit completion handoff submits the next F1 operation through the API process's queue-mode submitter (back onto `openorc:default`).

Lifecycle and cutover assumptions:

- **Startup:** the API process (either mode) hosts the observer and, in queue mode, additionally runs the bounded durable restart reconciliation once after start — READY bindings re-registered through their immutable identity, CONNECTING initialization receipts through their provisional identity, unprovable candidates skipped without recreation or redispatch. The worker refuses non-queue startup and fails fast against an unreachable backend.
- **Shutdown:** the worker's RQ loop drains through the ordinary RQ shutdown; the API's executor drains within its bounded timeout and the observer disposes after it. A worker that dies after admitting but before attaching leaves the accepted v1 unresolved state (no silent-worker-death recovery in v1); the durable claim/receipt stays the honest outstanding state.
- **No automatic RQ retries:** nothing in the queue layer re-enqueues a failed job. An uncertain admission stays conservatively claimed and is never replayed; recovery belongs to the durable state and the explicitly invoked seams.
- **Regular↔queue cutover:** switch one process surface at a time with the deployment stopped or drained. Unsettled work is durable (Task claims, detached-turn receipts, cleanup claims); the fresh queue-mode API startup reconciles outstanding receipts through the registration gates, and regular mode retains its accepted v1 restart limitation. RQ job IDs and Hub run references are transport evidence only — never workflow truth — so no replay or reconciliation is performed on the queue itself.

### Runtime workspaces

Reviewer sessions run in Cline's native neutral chat workspace (issue #455): OpenOrc intentionally omits both the `cwd` and `workspaceRoot` construction fields on the supported SDK baseline, so Cline itself selects a neutral, non-repository runtime-side chat working context for the fresh promptless Reviewer construction, for its same-ID native `session.resume` reconstruction, and for the identity-only Reviewer attachments used by ordinary operations and read-only conversation reads. There is no deployment-side Reviewer directory configuration: a shared neutral context within a runtime is an accepted topology, and independent Task conversations do not require separate neutral directories. Producer construction keeps the explicit, composition-selected repository-base and Task-checkout paths unchanged.

### Queue backend (queue mode only)

In queue mode, the worker connects to any Redis-compatible backend selected through the explicitly supplied `VALKEY_URL`.

- `openorc:` is the stable application-level RQ queue prefix. Deployment isolation is provided by the Redis/Valkey namespace selected by `VALKEY_URL`. In the current reference/local setup this may be a Redis DB index; another deployment may use a dedicated instance/service.
- The canonical default queue is `openorc:default` (defined in `src/openorc/workers/queues.py`); future OpenOrc queues derive from the same prefix.
- `VALKEY_URL` is queue-mode-only configuration and is always explicitly supplied (private `.env` or the deployment environment); the tracked `.env.example` template intentionally contains no endpoint value.
- No server binary or server version is pinned: the queue backend contract is Redis-compatibility through `VALKEY_URL`. The exact-pinned `rq` and `redis` Python packages are application dependencies under the repository dependency policy, not server-version indicators.
- RQ is asynchronous execution machinery, not workflow truth; durable workflow state belongs in Postgres, not queue payloads.
- GitHub webhook dispatch and the scoped on-demand GitHub refresh (the reconciliation/recovery sweep behind it) are delivered through the shared operation-invocation boundary (F1): both kinds are registered handlers, the authenticated webhook route submits accepted deliveries through the serving process's active `OperationSubmitter` (issue #255), and a trusted/internal caller submits a refresh execution through `openorc.workers.github_operations.submit_github_reconciliation_sweep` with the durable `refresh_id` (issue #375) — the queued payload carries only the refresh identity, never authorization, and the executing job re-derives the authorized scope from durable state. There is no recurring internal timer, polling loop, or deployment-wide/partition-tick sweep contract; reconciliation work is admitted and recovered strictly on demand. Every sweep unit re-derives its bounded current-work set from Postgres and re-reads fresh authoritative GitHub state, so replayed, delayed, or reordered invocations are harmless.

### Postgres (persistence)

API and worker processes access OpenOrc's dedicated `openorc` Postgres schema through shared persistence code (`src/openorc/persistence/`), using synchronous psycopg 3 with a bounded `psycopg_pool.ConnectionPool`. In devserver runs, `DATABASE_URL` is exported per-run from the local native Supabase environment; when unset, the application falls back to the documented Supabase local-stack default (`postgresql://postgres:postgres@127.0.0.1:54322/postgres`).

- Pool bounds are **per process**, not deployment-wide: `OPENORC_DB_POOL_MIN` / `OPENORC_DB_POOL_MAX` (defaults 1 / 10) and `OPENORC_DB_POOL_TIMEOUT` seconds (default 30). Size deployments for process count × pool size.
- Connections are pooler-neutral by default (`prepare_threshold=None`; no session-local state), so direct, session-pooler, and transaction-pooler endpoints work identically.
- A pool belongs to exactly one OS process and is created by the process that uses it — never inherited or reused across an RQ fork boundary. The durable invariants live in `src/openorc/persistence/AGENTS.md`.

### Notification listener (live-update transport, issue #397)

The API serving process additionally owns one process-local PostgreSQL notification listener — the shared G4a transport consumed downstream by G4b trigger publication and G4c authorized Workspace SSE. Both execution modes run it exactly once per serving process; regular mode needs no Valkey or queue backend for it, and it never starts in workers.

- **Endpoint:** `OPENORC_DB_LISTENER_URL` is the dedicated listener DSN (optional). When unset, the listener falls back to `DATABASE_URL` — safe for the documented local stack and any direct/session-mode endpoint. LISTEN is session-bound: a known Supabase transaction-pooler port (`6543`) is refused at serving startup instead of silently used, and an explicitly supplied listener DSN must carry the same database name as `DATABASE_URL`. Database-name agreement is a guard against demonstrable misconfiguration, **not** proof of database identity: both endpoints must target the same PostgreSQL deployment and database — an operator configuration invariant that cannot be verified generically, so readiness never proves it. The DSN is credential material: a supplied-blank value fails configuration, and the value is never logged or echoed. When the devserver provisions a local native Supabase environment for an **API-serving** invocation (issue #453), it exports `OPENORC_DB_LISTENER_URL` itself: the local stack's direct loopback database URL (inherently session-capable; no pooler exists on the native stack), derived from that exact invocation-owned environment and replacing any inherited value for the run's process tree so the API listener can never target a different deployment. Worker-only runs and `--no-supabase` runs never derive it — the operator owns the listener configuration in those cases.
- **Sizing:** the listener contributes exactly one extra database connection per API serving process, on top of process count × pool size.
- **Channel and envelope:** one fixed channel `openorc_notifications`; two identifier-only message kinds — `workflow_event` (`workspace_id`, `workflow_event_id`) and `data_changed` (`workspace_id`, `resource_type`, `resource_id`) over the closed resource vocabulary `workspace, project, repository, issue, task, connection, role_binding, refresh` (the workspace resource's ID equals the workspace ID). Payloads are strict compact JSON with fixed key order — the byte-exact shape documented in `src/openorc/notifications/contract.py` that G4b SQL must produce. No raw rows, content, credentials, URLs, or provider payloads ever appear in a notification; malformed or unknown shapes are rejected fail-closed with sanitized diagnostics. Notifications are internal hints: not authorization input, not workflow authority, not public DTOs.
- **Delivery:** live-only best effort with generation-based continuity. Connection loss, delivery overflow, and reconnect invalidate the old delivery generation and emit typed loss signals requiring fresh downstream synchronization; readiness is published only after LISTEN is active and only for a generation that is actually ready, and shutdown is irreversible (a late connection establishment after the stop can never restore readiness). There is no replay, cursor, sequence, notification persistence, or subscriber ledger. Registered consumers must be non-blocking and own their own resynchronization; message deliveries are generation-bearing (`NotificationDelivery(generation, message)`) and each consumer handoff is individually gated on generation currentness, with the documented downstream currentness check (a delivery is current only while its generation equals the listener's current generation) covering the residual race between the gate and any single callback.
- **Transaction-coupled `pg_notify` semantics (for G4b):** the outer commit makes a transaction's notifications visible; rollback or savepoint rollback suppresses them; identical channel+payload pairs signaled within one transaction deliver exactly once (PostgreSQL collapses them); there is no historical catchup. A full PostgreSQL notification queue fails the notifying transaction at commit — a documented native limitation: keep listener-adjacent transactions short, never add automatic business retries, and never swallow an ambiguous commit. Notification-consumer failure never rolls back already committed work or initiates Level 2/3 workflow handling.

### Workspace live updates (authorized SSE, issue #399)

The public client contract includes exactly one live surface: `GET /api/v1/workspaces/{workspace_id}/stream` — an Owner-authorized `text/event-stream` subscription over the shared process-local notification listener. One subscription covers every Task and Repository in the Workspace and carries exactly two named application message kinds:

- `event: workflow_event` — the durable WorkflowEvent audit fact in the exact G2c `WorkflowEventRead` shape (`id`, `workspace_id`, nullable `task_id`, `event_type`, `actor_type`, nullable `actor_id`, paired nullable `subject_type`/`subject_id`, safe context, `created_at` UTC). Each hinted event UUID is resolved per delivery through the focused authorized event read (the `require_workspace_event` guard plus the G2c safe context projection); a hinted event that no longer resolves (deleted, absent, foreign) is omitted — never forwarded raw. Clients deduplicate by the event `id`; there is no SSE sequence ID.
- `event: data_changed` — the identifier-only invalidation envelope `{"workspace_id", "resource_type", "resource_id"}` over the closed resource vocabulary `workspace, project, repository, issue, task, connection, role_binding, refresh`. All IDs are internal UUIDs; the workspace resource's ID equals the Workspace ID and the role_binding resource ID is the binding row's own identity (or the broader Workspace hint as published). The resource may already be deleted: a correctly scoped invalidation never requires the resource to still exist. No full resources, patches, frontend cache keys, table names, or raw metadata are ever carried.

Invalidation guidance: clients invalidate dependent list/detail/history/action queries per the table-to-public-resource coverage map in the tracked migration `supabase/migrations/20261126120000_add_notification_publication_triggers.sql` — including the conservative broader-scope hints (installation changes publish workspace hints; issue changes publish issue + workspace hints; Task queue-membership changes publish a workspace hint covering derived queue positions). Retained cost checkpoint changes arrive as ordinary `task` `data_changed` hints; the canonical accumulated Task/session cost always comes from the G2 Task read.

Authorization and lifecycle:

- Ownership is re-proved before the response starts (off the event loop), re-proved on a fixed bounded cadence for the stream's whole lifetime including quiet streams (composing the established FK-backed account-identity check with the Workspace ownership resolver), and the stream ends no later than the earlier of the verified session-JWT expiry and a fixed maximum stream lifetime (900s, non-configurable). Known access loss ends the stream. No mid-stream token re-verification or refresh exists: the documented reconnect is the credential-renewal path.
- The consumer is registered and listener readiness is positively checked before the initial `: openorc workspace stream ready` comment — the transport-level readiness signal; an unavailable listener fails closed (503) instead of reporting a healthy stream. SSE comment lines are transport-level only (`: heartbeat` keeps quiet streams observable); they are never a third application message.
- The complete per-client handoff is bounded (a fixed-depth staging buffer plus a single coalesced wake in the subscription service): a slow subscriber's buffer overflow closes only that stream; the shared listener dispatcher never blocks and other clients are unaffected. Every blocking database step (preflight, per-batch projection, revalidation) runs off the event loop in short transactions; no transaction or pooled connection is held across a stream's lifetime.
- Delivery is best-effort: messages may be lost, duplicated, or reordered; there is no Last-Event-ID, cursor, watermark, replay, acknowledgement, or subscriber state. Client reconnect: establish a fresh subscription first (with a fresh session JWT), then reload relevant current resources and bounded audit history through the existing G1/G2 reads, buffering and coalescing incoming invalidations during those reads; durable reads are always authoritative. No automatic GitHub Refresh is triggered by the stream; the transient G5 observation snapshot is a separate surface.

### Authentication (Supabase Auth)

API and worker authentication verifies Supabase Auth access tokens against the project's asymmetric signing keys (JWKS) and resolves the verified user to the canonical OpenOrc `Profile` (idempotently bootstrapped on first use; see `src/openorc/services/authentication.py`).

- `SUPABASE_URL` — the Supabase project URL; the Auth issuer (`<url>/auth/v1`) and JWKS source (`<url>/auth/v1/.well-known/jwks.json`) derive from it. In devserver runs it is exported per-run from the local Supabase environment; production deployments must supply it, and `OPENORC_ENV=production` fails startup when it is missing or malformed.
- `OPENORC_SUPABASE_JWT_AUDIENCE` — the expected authenticated audience (default `authenticated`).
- `SUPABASE_SECRET_KEY` — the deployment's Supabase secret API key (`sb_secret_...`), the non-JWT administrative credential for the server-side Auth Admin boundary (permanent account deletion; see `src/openorc/services/account_lifecycle.py`). Deliberately optional on the shared environment surface: it is required only by the component that constructs the Auth Admin client (that construction fails fast without it), so no other process — the worker included — needs to receive it. It travels on the `apikey` request header only, is never browser-visible, never persisted in `openorc.*` tables or Vault, and never logged.
- v1 is GitHub-only sign-in: configure Supabase Auth with GitHub as the only enabled user sign-in provider and asymmetric JWT signing keys (ES256/RS256). The verifier enforces the trusted `app_metadata` GitHub-origin checks as defense-in-depth and has no symmetric/HS256 shared-secret path.

### Public `/api/v1` HTTP contract

The public client contract is the versioned `/api/v1` namespace: the role-binding configuration routes (`GET`/`PUT /api/v1/workspaces/{workspace_id}/role-bindings/{role}`, issue #162) and the Task discussion/conversation routes (issue #339). Deterministic health (`GET /healthz`), GitHub webhook ingress (`POST /api/github/webhooks`), and the private queue-mode registration handshake (`POST /internal/observer/registrations`, operational but excluded from the published schema) stay outside the versioned public namespace.

- The FastAPI-generated `/docs`, `/redoc`, and `/openapi.json` on the API process are the v1 reference (`OpenOrc API v1`). They declare the `SupabaseSessionJwtBearer` HTTP security scheme: requests authenticate with a Supabase Auth session JWT (GitHub-only sign-in) in the `Authorization: Bearer` header — publishable/secret Supabase keys are not user JWTs, and there is no separate OpenOrc login or token system. The software release version (OpenAPI `info.version`, from the canonical Core version in `src/openorc/__init__.py`) is independent of the URL-major `v1` and of the OpenAPI specification version.
- Public operations document representative responses of the existing typed-error mapping (401/404/409/503 as applicable) and keep the plain `{"detail": "..."}` error body; every response carries `x-openorc-request-id`. Operation IDs and tags are stable contract metadata.
- Authorized WorkflowEvent audit reads (issue #377): `GET /api/v1/workspaces/{workspace_id}/events` and `GET /api/v1/workspaces/{workspace_id}/tasks/{task_id}/events` page the durable audit history for the authenticated Owner — bounded (default 50; the shared API paging maximum), optionally filtered by canonical `event_type`/`actor_type` values and a `from` (inclusive)/`to` (exclusive) UTC range, ordered newest-first by `(created_at, id)`, and advanced by an opaque keyset `next_cursor` bound to the exact scope and filter set. The ordering is historical over visible committed records — not a frozen multi-request snapshot and not a commit-order/replay sequence; the live Workspace SSE stream (issue #399) delivers these same audit facts best-effort with no replay. A WorkflowEvent is a consequential committed audit fact, never a generic notification. The start audit vocabulary includes `task_started` — the Owner-attributed queue-first Start authorization recorded in the same transaction as the guarded queue entry; no `task_queued` scheduler event exists by design.
- Authorized Task telemetry snapshot read (issue #424): `GET /api/v1/workspaces/{workspace_id}/tasks/{task_id}/telemetry` returns one read-and-discard, Task-scoped collection of the current runtime telemetry for the authenticated Owner — one bounded on-demand consultation per existing Task role session through the optional runtime-neutral `RuntimeTelemetryReader` capability (G5a, issue #418) over the existing authorized attachment path. Entries are keyed by the internal TaskAgentSession identity with its explicit `WorkflowRole` and durable lifecycle status; every fact carries its own availability/freshness envelope verbatim from G5a (absence is unknown/unsupported/unavailable, never a zero, an idle state, or health — heartbeat freshness stays honestly unknown per the merged adapter limitation), and a session that cannot be read reports honestly unknown facts rather than failing the otherwise authorized read. Authorization (account-operational barrier plus exact Owner Workspace/Task scope) runs strictly before any attachment, credential resolution, or runtime access, and is re-proved together with each read binding's exact identity after the external I/O — a changed binding fails closed with 409 and no stale observations. No presentation interest is registered, no second observer exists, nothing is recorded durably, and retained costs plus configured provider/model remain the G2b Task read's facts; the runtime-reported usage and provenance here are separate observations.
- Ordinary OwnerGate decision commands (issue #379): the Owner invokes the G2b (#376) ordinary gate `approve` action through three thin authenticated commands addressed to the exact current gate — `POST /api/v1/workspaces/{workspace_id}/tasks/{task_id}/owner-gates/{owner_gate_id}/approve-implementation-authorization` (the review-cleared PlanRevision boundary; the Task moves to `implementing`), `.../approve-pr-authorization` (the authorized committed head before a canonical PR exists; the Task stays `waiting_for_owner`), and `.../approve-merge-decision` (the canonical PR plus the exact Reviewer-accepted head; the exact-head merge runs under the approving Profile's own GitHub user-write authority with the source-issue-open check preserved). Each command body is exactly `{state_token}` — the optimistic-concurrency token the guarded resolution is conditional on; a projected `approve` action never grants authority by itself. The gate action-to-command mapping for the ordinary menus: IMPLEMENTATION_AUTHORIZATION `approve`/`discuss`/`cancel_task`, PR_AUTHORIZATION `approve`/`cancel_task`, MERGE_DECISION `approve`/`discuss`/`cancel_task`, and REVIEW_RESOLUTION `discuss`/`cancel_task` only — the formal Reviewer decision, never an Owner approve, resolves it; `discuss` maps to the existing issue #339 discussion route and `cancel_task` is the shared command exclusively owned by G3c (#380, absent from this surface). Responses are the services' authoritative post-write snapshots, never blanket 202: the two pure-decision approvals carry the separately-typed E5→E6 / E7→E8 continuation delivery evidence (`accepted_for_delivery`/`known_refused`/`uncertain` — a refused or uncertain continuation never fails or reverses the committed approval), and the merge command maps its classified outcome kinds verbatim — `completed` confirms the GitHub-confirmed merge and commits the Task's terminalization while the mandatory archival remains the F10 terminal finalizer's follow-up (`merge_commit_sha` stays `null` when the merge was confirmed through authoritative reconciliation without that SHA), and `retry_gate_installed`, `retry_authorized`, and the `blocked_*` kinds are committed durable dispositions, not HTTP errors. Approval alone never certifies implementation completion, PR publication, or merge; subsequent state comes from the G2b Task reads.
- `OPENORC_CORS_ALLOWED_ORIGINS` — optional comma-separated allow-list of absolute http(s) origins enabling the browser-CORS mechanism for the API process (response headers for configured origins, preflight handling, and exposure of `x-openorc-request-id`). Unset/blank keeps CORS disabled in every environment; wildcards, path-bearing values, and malformed entries fail startup like other configuration errors. It is HTTP mechanism only — never application authorization policy — and stays unset when an edge proxy already owns CORS.
- Owner Abort and the shared Cancel Task commands (issue #380): the Owner invokes the G2b (#376) Task-level `abort` action through `POST /api/v1/workspaces/{workspace_id}/tasks/{task_id}/abort` (operation `abort_task`) and the shared `cancel_task` action — Task-level and from any current gate's menu — through exactly one command `POST /api/v1/workspaces/{workspace_id}/tasks/{task_id}/cancel` (operation `cancel_task`; no gate identifier and no gate-scoped cancel route exist, and G3d #381 reuses the same command). Both bodies are exactly `{state_token}`. Abort delegates to the ONE Owner Abort service (`task_abort.abort_task_activity_for_owner`): the service derives the exact interruption targets from the durable admitted-operation evidence inside its establish transaction — a durably OPEN Execution anchoring producer activity, an OPEN ReviewLoop carrying an unfinalized ReviewIteration, the same facts the authorized read's offer evaluates; never a client-selected role list — resolves and validates only the relevant exact session bindings fail-closed (an unrelated inactive role's non-READY binding never blocks a valid target, and a relevant target that cannot be safely resolved still fails closed), applies the atomic `OWNER_ABORT` blocking composition (the `owner_action_required` TaskBlock, its pending Level 3-selected `OWNER_ABORT` gate, and the one-shot exact-session Interrupt intents) before any runtime I/O, and dispatches each registered Interrupt strictly post-commit through the composition-rooted `cline_attachment.OwnerAbortInterruptDispatcher` seam — which handles expected attachment-stage failures within the per-target dispatch boundary (a definitive failure records the durable non-delivery `failed`; an uncertain attachment outcome records `unknown` — neither ever settlement, and every remaining registered target is still dispatched) — never settlement evidence (an already-`blocked` Task aborts to the typed unresolved-interruption conflict; settlement stays with the D6b evidence flows) and no native Hub Abort endpoint. Cancel delegates to the ONE unified Cancel service (`task_cancellation.cancel_task`, the only blocked-cancellation admission path) with the GitHub App and Profile user-token boundaries and the F10 terminal-finalization seam composed per request; the service re-proves the exact current gate under the Task lock itself. Responses project the services' authoritative post-write snapshots and the separately-typed per-target dispatch / close-obligation facts verbatim, through G0's shared typed-error mapping (401/404/409/422/503): the committed Abort/terminalization, the acknowledged-or-uncertain per-target Interrupt submissions, and the independently established Interrupt settlement/archival are distinct facts — an acknowledged Interrupt is never settlement, a committed terminalization (either `cancelled` or the `completed` confirmed-merge routing) never implies archived or capacity-released status before the final archival transaction (`archived_at` stays `null` until the F10 terminal finalizer's archival commits), Cancel does not mean Interrupt, and no event is ever emitted from HTTP. Subsequent state comes from the G2b Task reads.

### Baseline API resource protection (transport admission)

Every authenticated public `/api/v1` request is admitted through three process-local transport safeguards (issue #429), shared by both execution modes. All are scoped to **one serving API process**: there is deliberately no distributed enforcement claim, no mandatory Valkey dependency, and no new durable state. Admission refusal is a transport outcome, never a workflow failure; deployment owns edge/IP/DDoS protection beyond these bounds.

- **Authenticated request rate** — `OPENORC_API_RATE_LIMIT_PER_MINUTE` (default 300): one fixed per-minute budget per verified Profile across all Workspaces, shared across the Profile (`authenticated_profile`) and session (`authenticated_session`) authentication seams so a request is charged exactly once. SSE connection and reconnection requests are charged like any other authenticated request; individual SSE frames never are. Excess is refused with HTTP 429 and a meaningful `Retry-After` (whole seconds to the window boundary) before the route's expensive/effectful services run. Accounting memory is bounded with expiry and a finite key capacity; saturation fails closed instead of silently disabling limiting. Health, GitHub webhook ingress, the OAuth callback ingress, and private observer registration keep their separate contracts.
- **Public request body** — `OPENORC_API_MAX_REQUEST_BODY_BYTES` (default 1 MiB): inbound `/api/v1` request bodies are bounded on the **actual received bytes** while receiving (chunked and untruthful `Content-Length` input included), and admission completes before any route handler or effectful service runs — including endpoints that never declare a request body. Oversized input is refused with exactly one correlated HTTP 413. The GitHub webhook ingress keeps its own separate 25 MiB bounded reader and raw signature verification.
- **Concurrent Workspace SSE subscriptions** — `OPENORC_API_MAX_SSE_SUBSCRIPTIONS_PER_PROFILE` (default 10, across all Workspaces) and `OPENORC_API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS` (default 100): both maxima are acquired atomically before the stream registers its listener consumer or allocates telemetry presentation resources, held for the subscription lifetime, and released on every exit path (normal termination, disconnect, cancellation, setup failure, shutdown — including exits before stream iteration starts). Profile exhaustion is HTTP 429; process exhaustion is HTTP 503. Mandatory runtime observers and cost/settlement processing are unaffected.

Supplied values must be positive integers; malformed or sub-minimum values fail startup like every other configuration error. `Retry-After` is exposed to browser clients through the optional CORS layer.

### GitHub integration (OpenOrc GitHub App)

Durable repository automation authenticates as the deployed OpenOrc GitHub App and mints short-lived installation access tokens for the exact installation routed to each Repository (see `src/openorc/adapters/github/` and `src/openorc/services/github_repository_access.py`). GitHub authorization is two-mode: installation authentication supports routing, infrastructure reads, reconciliation, and recovery; Profile-scoped GitHub App user-to-server authorization represents the accountable human Owner for engineering-record GitHub writes (arriving in the #142/#143 remediation leaves), while Supabase GitHub sign-in establishes the OpenOrc Profile identity only. Internal agents keep their OpenOrc provenance and never act as GitHub actors; there is no PAT or human OAuth token fallback anywhere in the boundary.

- `OPENORC_GITHUB_APP_ID` — the deployed OpenOrc GitHub App's numeric App ID. Optional on the shared environment surface: the requirement is enforced where the GitHub App client is constructed (`HttpGitHubAppClient.from_settings`), which fails fast without it, so unrelated processes never need it.
- `OPENORC_GITHUB_APP_PRIVATE_KEY` — the GitHub App's PEM private key. Deployment/bootstrap secret material: never Workspace data, never stored in `openorc.*` tables or Supabase Vault, never returned through ordinary APIs, never logged or attached to telemetry. Optional on the shared environment surface for the same construction-point reason; a supplied-but-blank value fails closed without echoing it.
- `OPENORC_GITHUB_WEBHOOK_SECRET` — the GitHub App's webhook secret. It authenticates inbound webhook deliveries at `POST /api/github/webhooks`: the exact raw request bytes are verified against the configured secret (SHA-256, constant-time comparison) before any payload-derived effect. The same secret-material discipline as the App private key applies (never Workspace data, never `openorc.*` tables or Vault, never returned, never logged or attached to telemetry; optional on the shared surface and enforced at the verification boundary, so an unconfigured deployment rejects webhook deliveries rather than accepting unverified ones). A re-delivered GitHub delivery GUID is acknowledged idempotently and durably deduplicated.
- `OPENORC_GITHUB_APP_USER_FLOW_CLIENT_ID` — the GitHub App's user-flow client ID (identity material; it is public in the OAuth authorize URL). Optional on the shared environment surface: it is consumed by the Profile-scoped user-to-server authorization components, which fail fast when a required value is absent. A supplied-but-blank value fails closed.
- `OPENORC_GITHUB_APP_USER_FLOW_CLIENT_SECRET` — the GitHub App's user-flow client secret. Deployment/bootstrap secret material with the same discipline as the App private key: never Workspace data, never stored in `openorc.*` tables or Supabase Vault, never returned through ordinary APIs, never logged or attached to telemetry; optional on the shared surface and enforced at the consuming component, with a supplied-but-blank value failing closed without echoing it.
- Profile GitHub user-authorization flow APIs (issue #373): an authenticated Owner starts a pending OAuth flow (`POST /api/v1/profile/github-user-authorization/flows` or `.../reauthorization`), receives the documented GitHub authorize URL (public identity/correlation material only: client ID, unpredictable state, S256 PKCE code challenge — the verifier stays server-side in Supabase Vault), completes it through the provider callback, and reads status/revokes through `GET`/`DELETE /api/v1/profile/github-user-authorization`. The durable correlation state is unpredictable, expiring, single-use, and bound to the initiating Profile and intended flow purpose; the PKCE verifier lives only behind the Vault boundary until the atomic consume.
- Callback deployment requirement: point the GitHub App's configured Callback URL at OpenOrc's provider ingress route `GET /api/github/user-authorization/callback` (outside the versioned `/api/v1` public namespace and excluded from the published OpenAPI schema, like the webhook ingress). Documented callback authentication strategy: the route is unauthenticated by design — a browser redirect cannot carry the Owner's session JWT to this origin, and no browser-supplied actor ID is trusted. Completion authority comes exclusively from the authenticated-start-created correlation (Profile- and purpose-bound), its atomic single-use consumption, its bounded expiry, the captured durable revocation evidence checked under the authorization row lock at the final installation (any Owner revocation committed after the flow started permanently defeats it, including an idempotent revoke of an already-revoked authorization), and the #142 same-human binding proof against the bound Profile's trusted Supabase sign-in identity. The state alone never proves Owner identity; wrong human, replay, expiry, and intervening revocation all fail closed with nothing stored.
- Callback non-disclosure requirements: no credential value, verifier, reference, or correlation state ever appears in any response body (the browser receives one of two static, credential-free outcome pages) or in any log or telemetry attribute. The API process's own access logging redacts this route's request target by construction (`openorc.api.access_logging`, wired by `apps/api/main.py`), so the OAuth code and state never reach the process access log. Reverse proxies and hosting layers in front of the API must equally not persist (or must redact) this route's query string — a deployment expectation of this boundary, like the webhook HTTPS/SSL requirements.
- Webhook delivery deployment expectations (the provider-facing requirements the secure intake boundary assumes): the public GitHub webhook URL uses HTTPS and GitHub's SSL verification remains enabled; the webhook secret is high-entropy deployment/bootstrap secret material; the synchronous authenticated durable intake is expected to complete within GitHub's 10-second delivery deadline under normal operation — OpenOrc never acknowledges a delivery before its delivery GUID is durably accepted, and an intake failure fails the request rather than acknowledging and losing the notification. Source-IP filtering is optional deployment-layer defense in depth, never an application-level GitHub IP allow-list synchronizer: HMAC signature verification remains the authentication boundary.
- The supported GitHub REST API version is pinned in one adapter location (`SUPPORTED_GITHUB_API_VERSION` in `src/openorc/adapters/github/transport.py`) and sent on every request through `X-GitHub-Api-Version`.
- Installation tokens and the App private key are held in memory only, redacted in ordinary representations, and never persisted in domain objects, events, logs, or telemetry attributes.

### Application observability (OpenTelemetry)

OpenOrc's own Python control-plane code emits operational telemetry through OpenTelemetry with OTLP as the vendor-neutral export boundary (`OpenOrc API / worker / services / adapters → OpenTelemetry traces + logs + metrics → OTLP → deployment-selected collector/backend`). The destination is deployment configuration, not a core dependency; core ships no backend-specific SDK.

- `OPENORC_OTLP_ENDPOINT` — optional OTLP collector base URL (http/https). Per-signal paths (`/v1/traces`, `/v1/logs`, `/v1/metrics`) are derived from it. Unset means unconfigured telemetry: processes run with the local stderr log baseline and no OpenTelemetry export runtime. Malformed values fail startup like other configuration errors.
- API and worker processes share one contract with distinct service/resource identity (`openorc-api` / `openorc-worker`, `service.version`, deployment environment). Initialization happens exactly once per serving process and is terminal after shutdown; runtime export failures never crash the application.
- Every API response carries an `x-openorc-request-id` header — a safe opaque correlation ID for operator/frontend diagnostics that is observational only (never authority or idempotency). Ordinary Python `logging` participates in the configured pipeline and correlates with the active trace/span context.
- Durable `WorkflowEvent` audit history remains in Postgres and is not operational logging; connected-runtime telemetry stays runtime-owned. See `src/openorc/AGENTS.md` for the canonical rules.

## Local development (frontend)

`apps/app` is the product SPA (Vue 3 + Vite + TypeScript) and targets Node 24. Its toolchain contract mirrors the Python one:

- `apps/app/package.json` — direct dependencies (exact-pinned), scripts, and toolchain declarations
- `apps/app/package-lock.json` — the committed, resolved transitive dependency graph
- `apps/app/.node-version` — the exact Node 24 development/default patch
- npm-native `devEngines` enforces the supported Node 24 line and the exact npm version before `install`, `ci`, and `run` commands; `"packageManager"` is ecosystem metadata only
- `apps/app/.npmrc` pins `save-exact=true` so dependencies stay exact-pinned

### One-time setup

```bash
# Use the Node 24 patch from apps/app/.node-version (for example via nvm).
node --version   # must satisfy apps/app/package.json engines/devEngines
cd apps/app
npm ci           # installs exactly from package-lock.json
```

### Canonical commands

```bash
cd apps/app
npm run dev        # development server
npm run build      # type-check + production build (dist/)
npm run typecheck  # vue-tsc strict type checks
npm test           # Vitest
```

### API base configuration

The SPA never assumes it is served by the API process or that API calls are same-origin. The API base URL is externalized through `VITE_API_BASE_URL` (see `apps/app/.env.example`); an unset or invalid value fails closed when the application needs the API base URL rather than silently falling back to same-origin behavior.

## Local development (Supabase migrations)

`supabase/` owns the product Postgres schema. Repository migrations are the authoritative schema-evolution source (see `supabase/AGENTS.md`); the supported developer workflow is documented in [`docs/supabase-migrations.md`](docs/supabase-migrations.md).

The Supabase CLI version is pinned exactly in `supabase/cli-version` and is enforced (strict equality, no version floor) by the tooling:

```bash
supabase migration new <name>                                       # author a migration
scripts/supabase-apply-migrations.sh --dry-run --branch my-branch   # validate (no writes)
scripts/supabase-apply-migrations.sh --branch my-branch             # apply to a non-production branch
```

The tooling refuses any target that cannot be reliably proven non-production; applying migrations to production is intentionally outside this developer workflow. Configuration (project refs, access token) comes from the environment (see `.env.example`); credentials are never committed.

## Continuous integration

The `CI` GitHub Actions workflow (`.github/workflows/ci.yml`) runs the same canonical commands developers run locally. It triggers on pull requests to `main`, pushes to `main`, and manual dispatch. Baseline runs are deterministic: they require no secrets and no live Supabase, Valkey, Cline Hub, GitHub-integration, or other external infrastructure.

The workflow has four jobs. Their display names are the stable names to configure as required status checks:

- **Python checks** (`python-checks`) — `uv sync --locked` (verifies the committed `pyproject.toml`/`uv.lock` pair is consistent rather than re-resolving it), then pytest, `ruff check`, `ruff format --check`, and pyright. The Python version comes from the repository toolchain contract (uv provisions the interpreter from `.python-version`). The uv version is pinned explicitly in the workflow (`version: 0.13.7` on the setup-uv step) because `[tool.uv] required-version` expresses a minimum supported version, not an exact pin.
- **Frontend checks** (`frontend-checks`) — bootstraps the exact npm version declared in `apps/app/package.json` (`devEngines`) before any app-local npm command, runs `npm ci` from the committed lockfile, then `typecheck`, Vitest, and the production build. Node resolves from `apps/app/.node-version`.
- **Cline SDK bridge checks** (`bridge-checks`) — `npm ci` from the committed lockfile, then `typecheck`, Vitest, and the production build for `packages/cline-sdk-bridge`.
- **Persistence integration checks** (`persistence-integration-checks`) — runs on every PR (no path filtering): it installs the exact Supabase CLI version read from `supabase/cli-version` (the official versioned release binary; the value is never duplicated in the workflow), then runs the canonical Owner command `./scripts/devserver.sh --testdb` unchanged against a Docker-free ephemeral **native local Supabase** stack on a standard GitHub-hosted Linux runner. The devserver applies the committed migrations, executes every persistence integration suite under `tests/integration` against the real database baseline, and destroys the stack on exit. No hosted Supabase account, secrets, production Environment, or privileged workflow is involved, the job has a bounded `timeout-minutes`, and opt-in live suites skip cleanly while the persistence suites execute. This job is the automatic isolated persistence tier (issue #473); the Owner-run local `--testdb`/live E2E remains a separate, explicit validation tier.

Third-party actions are pinned to the immutable commit SHA of their current stable release, with the release version noted in a comment. Dependency caches (uv/npm) accelerate runs but are never required for correctness: installation always verifies against the committed lockfiles.

The ordinary pytest baseline excludes tests marked `integration` by default; `pytest -m integration` overrides that explicitly (see [`tests/README.md`](tests/README.md)).

## Manual local E2E (devserver)

`scripts/devserver.sh` starts the local stack against a fresh disposable **native local Supabase environment** (issue #469) — a Docker-free, local-only Supabase stack managed by the pinned Supabase CLI's experimental stack backend — following the configured execution mode (issue #86): **regular mode (default)** starts the API and the Vue app only — no RQ worker and no queue backend — while **queue mode** (`OPENORC_EXECUTION_MODE=queue` from the environment or `.env`) additionally starts the RQ worker and the local Redis-compatible queue backend using the exact `VALKEY_URL` you supply (no default is selected; queue mode fails without it). It is a **human-run** tool for the Owner's manual E2E verification; agents do not run it during ordinary implementation work.

The orchestration is implemented in Python (`src/openorc/devtools/devserver/`, a package of focused modules: CLI, environment, logging, subprocess mechanics, native Supabase stack lifecycle, queue-backend ownership, and the orchestrator); `scripts/devserver.sh` is a deliberately small stable wrapper that resolves the repository root, requires the repository `.venv` (`uv sync`), and execs the Python entrypoint with all arguments unchanged. Signals (Ctrl-C/SIGTERM) only request shutdown — exactly one dependency-aware cleanup path performs all teardown.

```bash
bash scripts/devserver.sh                 # regular mode: local Supabase + API + app (foreground)
OPENORC_EXECUTION_MODE=queue bash scripts/devserver.sh   # queue mode: + worker + queue backend at your VALKEY_URL
bash scripts/devserver.sh --help          # component modes, --testdb, --no-* controls
```

What a default (regular mode) run does:

1. claims the single devserver environment (a claim file, `.openorc-devserver-supabase.lock`, at the repository root) and verifies no residual devserver-owned stack exists;
2. starts a unique ephemeral **native** local Supabase stack (`supabase stack start --runtime native`) with Postgres plus Auth and the shared API gateway only — Realtime, Storage, Functions, Studio, Mailpit, analytics, and the pooler stay disabled;
3. probes bounded database readiness through the CLI's own local tooling;
4. exports stack credentials (`SUPABASE_URL`, `SUPABASE_PUBLISHABLE_KEY`, `SUPABASE_SECRET_KEY`, `DATABASE_URL`) — and, for API-serving runs, a session-capable `OPENORC_DB_LISTENER_URL` (issue #453: the local stack's direct loopback database connection, replacing any inherited listener DSN so the listener cannot escape this run's environment) — to the stack process tree only, never to tracked files;
5. applies current-checkout migrations with the CLI's supported local `db push` path (fails hard on error) and applies `supabase/seed.sql` when present;
6. starts the API from the repository `.venv` (`uv sync`) — the API executes operations through its bounded local executor — and runs the Vue dev server in the foreground; no worker, no Valkey access, and no Redis DB flush happen in this mode;
7. on any exit (including Ctrl-C or failure) runs a single dependency-aware cleanup that stops the started processes and destroys only the native stack created by that run, then releases the claim file.

In queue mode the run additionally ensures the local queue backend at the supplied `VALKEY_URL` and flushes the selected local DB before the worker starts, then starts the API and RQ worker with the Vue dev server in the foreground; cleanup stops the app/worker/API first, allows the worker to finish its RQ shutdown while the queue backend is still alive, and stops a devserver-started queue server only after that.

Lifecycle and safety properties:

- In queue mode, a queue server already responding at `VALKEY_URL` is reused and left running; the selected local DB is still flushed. A devserver-started queue server runs `redis-server` directly (never `brew services`) with persistence disabled and is stopped on exit. Non-local URLs are never flushed or managed.
- One disposable devserver Supabase environment is supported at a time: a competing automatic-provisioning run is rejected before any provisioning, residual devserver-owned stacks are reported for manual cleanup instead of being adopted or destroyed, and existing or foreign stacks are never attached to, reset, or stopped. Bypassing runs (`--no-supabase`, `--app-only`) never touch the claim.
- Automatic provisioning requires no Docker daemon, hosted Supabase login, project ref, management access token, linked project, or hosted DB credentials, and never issues hosted management/migration operations. The pinned CLI downloads its native service artifacts into its local cache on first use and reuses them.
- `--keep-supabase` is rejected before provisioning: the local environment is disposable and data is never reused between runs.

Recovery from a failed cleanup: if a run crashes or the stack destroy fails, the claim file (and possibly a residual stack) remain. Destroy the named stack with `supabase stack destroy --stack <name> --yes`, remove `.openorc-devserver-supabase.lock`, and run again.

Prerequisites: the pinned Supabase CLI (see `docs/supabase-migrations.md`; the native runtime supports Apple Silicon macOS and Linux x64/arm64), `.venv` from `uv sync`, npm dependencies, the Cline SDK bridge built once for workflow sessions (`npm install && npm run build` inside `packages/cline-sdk-bridge` — the Python adapter launches its built `dist/cli.js`, and that package pins Node `>=24 <25` and npm `>=11.19.0`; the API itself starts without it, but Cline workflow sessions require it), a local `redis-server` plus an explicitly supplied `VALKEY_URL` only for queue mode, and optionally `NGROK_RESERVED_URL` for webhook/callback testing. No hosted Supabase configuration is required.

Normal sign-in is GitHub-only: configure the local stack's Auth with GitHub as the only enabled sign-in provider using developer-owned GitHub OAuth credentials (no production secrets). See the Authentication section above for how `SUPABASE_URL`, the publishable/secret key contract, and the asymmetric JWKS verification consume the local stack.

### Running the integration suite against a disposable local database (`--testdb`)

`--testdb` reuses the same local-environment lifecycle for an explicit Owner-controlled persistence workflow: it provisions a disposable **Postgres-only** native local stack (the real Supabase database baseline including the Auth schema, roles/grants, Vault, and required extensions — with every application service disabled), applies committed migrations (never seed data), runs the canonical persistence integration suite, and destroys the environment on exit:

```bash
./scripts/devserver.sh --testdb
```

Supply a command after `--` to run something else against the same local database instead (for example, one integration module):

```bash
./scripts/devserver.sh --testdb -- \
  .venv/bin/python -m pytest -o addopts=--strict-markers \
  -m integration tests/integration/test_task_agent_session_persistence.py
```

The built-in suite command targets the whole `tests/integration` directory and replaces the repository pytest marker defaults (`-o addopts=--strict-markers`) so the integration tests are actually selected while strict marker checking is preserved; ordinary runs keep excluding them and remain DB-free. Future integration modules are included by the directory automatically.

The command receives `OPENORC_TEST_DATABASE_URL` (the local stack's direct loopback database connection, injected into its environment only and never logged). Nothing else starts in this mode: no app, API, worker, queue backend, or ngrok. Surface-selection flags cannot be combined with `--testdb`, and `--keep-supabase` is rejected. See `tests/README.md` for the integration-suite contract.

## Agent context

Repository implementation guidance is carried by the root `AGENTS.md` plus nested `AGENTS.md` files at architectural boundaries. Agents working across boundaries must read every applicable local guide before editing.
