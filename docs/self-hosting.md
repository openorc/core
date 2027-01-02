# Self-hosting OpenOrc Core

This guide deploys the standalone **headless Core** from a selected release. The operator supplies an authorized API client and any browser sign-in surface, using their own Supabase Auth project and GitHub integration, and independently manages their Cline runtime. The proprietary first-party UI is not part of Core. The optional OAuth-based MCP interface is implemented; to enable it, self-hosters supply their own trusted authentication and connection-consent frontend and qualify their issuer and MCP client (see [Optional MCP transport](#optional-mcp-transport)). No private repository, managed hosting subscription, or provider-specific deployment service is required.

## Prerequisites

- A persistent host with Python 3.13, uv satisfying the selected release's `pyproject.toml`, Node 24, and the exact npm version declared in `packages/cline-sdk-bridge/package.json`.
- A dedicated Supabase deployment with Postgres, Auth, and the Supabase Vault extension available. Use a separate production project, not a development preview branch.
- The exact Supabase CLI version in the release's `supabase/cli-version`, installed on the operator's migration machine.
- A public HTTPS API origin for GitHub webhook deliveries and user authorization callbacks, and outbound connectivity to GitHub, Supabase, and your Cline Hub.
- An externally operated Cline Hub with a compatible native Cline SDK/runtime version, configured model providers, tools, Git credentials, and repository access. The supported runtime pairing is documented in the [Cline SDK bridge](../packages/cline-sdk-bridge/README.md); use the pairing qualified for the selected release.

Regular execution mode is the default and recommended starting point. It runs the API and bounded local executor in one serving process without Valkey or RQ workers.

## Build the release

Check out a specific reviewed release tag or commit, rather than deploying a moving branch. Run from the repository root:

```sh
uv sync --locked --no-dev
cd packages/cline-sdk-bridge
node --version
npm --version
npm ci
npm run build
npm prune --omit=dev
cd ../..
```

Check the Node and npm versions against the selected release before running npm commands. Keep the Python environment, built bridge `dist/cli.js`, and its runtime Node dependencies available to the API process (and workers if used). The bridge is a child process, not a separately exposed service. A normal source checkout with Node on PATH does not require a bridge path override.

Use the release's committed locks; do not resolve or upgrade dependencies as part of deployment. Use the SDK version pinned by the selected release's bridge manifest and a compatible Cline Hub rather than assuming an arbitrary newer runtime is supported.

## Configure Supabase

Create or designate the intended production project and verify its identity before provisioning credentials or applying migrations.

- Configure GitHub as the only enabled user sign-in provider in Supabase Auth. Create a GitHub OAuth App for this purpose and register the Auth callback URL shown by Supabase (typically `https://<project-host>/auth/v1/callback`). Configure the application's allowed sign-in redirect URLs for the actual client origins; do not use a broad production wildcard.
- Configure asymmetric Auth signing keys (ES256 or RS256). Core validates the Supabase issuer, audience (default `authenticated`), and signature against the project's JWKS; the verified identity must originate from GitHub sign-in.
- Obtain a Postgres connection URL for runtime access to the database, a separate operator-controlled migration credential, the project URL, and the server-side Supabase secret API key (`sb_secret_...`). Use TLS for remote database connections and restrict runtime credentials to their required access. The runtime role needs the committed schema's required access, including the direct Postgres Vault path. Do not substitute the Supabase HTTP secret API key for a database credential.
- Keep `vault` and OpenOrc workflow data outside the exposed Data API schemas. Clients reach workflow data through the OpenOrc API, not Supabase's Data API. The migrations establish the Vault grants; deployment configuration must preserve that isolation. See [Supabase agent guidance](../supabase/AGENTS.md).

The Supabase publishable key is for clients performing Auth operations; it is not required by the Core backend. Never give the server-side secret key or database credential to clients.

### Apply the release migrations

Production migrations are an explicit deployment-operator responsibility. The repository's developer migration helper (`scripts/supabase-apply-migrations.sh`) and devserver are non-production tooling; do not bypass their guards.

Use the exact CLI pin and the complete committed `supabase/migrations/` chain from the same release you intend to run. Preserve the no-op baseline and all subsequent migrations. For upgrades, take a restorable backup first and drain/stop the serving processes before applying schema changes.

1. Confirm the exact target project/database, database identity of both the migration and runtime URLs, and the migration credential's authority. Use a direct or session-capable endpoint. Keep the migration credential in the operator's protected environment, separate from the application.
2. Inspect remote migration history with the pinned CLI and compare it with the release's committed versions. Remote history must match the applied prefix of the release chain, with only the expected pending suffix. Stop on divergence or unexpected versions. Never delete history, use repair/reset or `--include-all` to force convergence.
3. With the verified migration URL already securely injected as the operator-local variable `MIGRATION_DB_URL`, preview the pending migrations from the release checkout:

   ```sh
   supabase --version
   supabase migration list --remote "$MIGRATION_DB_URL"
   supabase db push --dry-run --remote "$MIGRATION_DB_URL"
   ```

4. Verify the exact CLI version and review the target and dry-run output. Only when the target and pending set are correct and the operator authorizes the write, apply pending migrations:

   ```sh
   supabase db push --remote "$MIGRATION_DB_URL" --yes
   ```

   Skip this command when no migrations are pending. Do not enable shell tracing or expose the credential in logs; run on a trusted operator machine.
5. Recheck migration history and dry-run output against the release; expect no pending changes. Verify database access and Vault isolation before starting the API. On failure, stop the deployment and investigate the actual applied history before proceeding. Reconcile schema changes through reviewed migrations, not ad hoc live DDL.

`MIGRATION_DB_URL` is a local variable for the operator commands above, not a Core configuration setting. It must not be supplied to the API or worker.

**Upgrading from before v0.8.0:** The v0.8.0 Task-owned issue evidence migration backfills legacy issue facts. Stop all old API processes, workers and notification listeners and confirm no queued Starts, webhook retries or reconciliation work can mutate those facts before backfill. Complete and qualify the v0.8.0 cutover before applying `20270101000000_drop_obsolete_issue_mirror_storage.sql`, which physically removes the obsolete mirror tables. Do not run an old serving build against the migrated database. After the new evidence path accepts writes, or after the legacy tables are dropped, application-only rollback to the old mirror-based release is unsafe; use a forward fix or a verified backup/restore procedure.

## Configure the GitHub App

Create a **GitHub App distinct from the GitHub OAuth App used by Supabase Auth**. The former governs repository integration and Owner-accountable GitHub writes; the latter only establishes the OpenOrc Profile identity.

Configure the GitHub App:

| Repository permission | Access |
| --- | --- |
| Contents | Read/write |
| Issues | Read/write |
| Pull requests | Read/write |
| Checks | Read-only |
| Commit statuses | Read-only |
| Metadata | Read-only |

Subscribe to Issues, Pull request, Push, Status, Check run, Check suite, Repository, Sub-issues, and Issue dependencies events. GitHub delivers installation and installation-repositories events by default; issue-comment subscriptions are not required. The exact adapter contract is in [capabilities.py](../src/openorc/adapters/github/capabilities.py).

- Webhook URL: `https://<api-host>/api/github/webhooks`. Keep SSL verification enabled and generate a high-entropy webhook secret.
- User authorization callback URL: `https://<api-host>/api/github/user-authorization/callback`. Enable expiring user access tokens so the App can issue refresh credentials.
- Obtain the App ID, PEM private key, webhook secret, user-flow client ID, and client secret. Install the App only on the repositories that the relevant Owners intend to connect.

App installation authority does not replace the Owner's Profile-scoped GitHub App user authorization, nor does it supply Git credentials to Cline. The Cline environment independently owns its Git and model/provider credentials.

## Configure and start the backend

Inject the following into the process environment using your host's protected service configuration or secret manager. The launchers do **not** load a dotenv file automatically. [.env.example](../.env.example) is a configuration reference; never put production credentials in the development `.env`.

| Setting | Production configuration |
| --- | --- |
| `OPENORC_ENV` | `production` |
| `OPENORC_EXECUTION_MODE` | `regular` (default) |
| `OPENORC_API_HOST` | Bind address appropriate to the HTTPS proxy/network |
| `OPENORC_API_PORT` | Port appropriate to the deployment |
| `DATABASE_URL` | Explicit runtime Postgres DSN, not the migration credential or local default |
| `SUPABASE_URL` | Supabase project origin used for Auth issuer and JWKS |
| `SUPABASE_SECRET_KEY` | Secret API key for server-side Auth Admin |
| `OPENORC_GITHUB_APP_ID` | Numeric App ID |
| `OPENORC_GITHUB_APP_PRIVATE_KEY` | Verbatim PEM, preserving line breaks |
| `OPENORC_GITHUB_WEBHOOK_SECRET` | Webhook signing secret |
| `OPENORC_GITHUB_APP_USER_FLOW_CLIENT_ID` | GitHub App user-flow client ID |
| `OPENORC_GITHUB_APP_USER_FLOW_CLIENT_SECRET` | GitHub App user-flow client secret |

The full serving API configuration includes all five GitHub App settings and the Supabase Auth Admin secret. Requirements are enforced at consuming component boundaries; unrelated processes need not receive every secret.

Optional settings:

- `OPENORC_CLINE_BRIDGE_NODE` and `OPENORC_CLINE_BRIDGE_ENTRYPOINT`: override the Node executable and built bridge path only if the deployment layout requires it.
- `OPENORC_DB_LISTENER_URL`: a dedicated session-capable Postgres DSN when `DATABASE_URL` is not suitable for LISTEN. Both must target the exact same database deployment and database; a matching database name alone does not prove identity. The Supabase transaction pooler port 6543 cannot serve the notification listener. Size connections for each process's pool plus one additional listener connection per serving API process.
- `OPENORC_RESTRICT_OWNER_CONNECTION_CREATION` and `OPENORC_RESTRICT_OWNER_ROLE_REROUTING` (both default off): configuration-authority restrictions for wholly operator-configured deployments. Connection creation restricts ordinary Workspace-owner Connection creation to trusted provisioning; role routing locks each role's routed Connection to its current trusted-provisioned binding while the binding's runtime configuration and role-prompt override stay owner-editable. On such a deployment, Connections can be provisioned operator-side only; aggregate deletion (Workspace/account) fails closed while operator-protected Connections remain, so withdraw them through the deployment's trusted cleanup path first.
- `OPENORC_LOG_LEVEL` (default `INFO`): verbosity of the `openorc` application logger hierarchy for troubleshooting a deployment (`DEBUG` available; the process root baseline stays `INFO`, so dependency and framework loggers never become verbose).
- `OPENORC_MCP_RESOURCE_URL` and `OPENORC_MCP_SUPABASE_COMPAT_PROFILE_ID`: enable the optional MCP transport and its OAuth resource-server foundation; MCP is disabled when the resource URL is unset. See [Optional MCP transport](#optional-mcp-transport).
- CORS, executor/pool sizing, per-process request and SSE bounds, and optional OTLP export are documented in [.env.example](../.env.example).

Run the existing launcher from the prepared release directory:

```sh
.venv/bin/python apps/api/main.py
```

Use a process supervisor to run one API instance, without ASGI reload or extra ASGI workers. This preserves the serving-process observer and notification listener topology. Use the repository launcher rather than replacing it with a generic uvicorn invocation: it installs the callback-query redaction configuration.

### Optional queue mode

To use queue mode, supply `OPENORC_EXECUTION_MODE=queue`, an explicit `VALKEY_URL` on an isolated Redis-compatible queue backend, and both `OPENORC_QUEUE_OBSERVER_REGISTRATION_URL` (the private serving API base URL) and `OPENORC_QUEUE_OBSERVER_REGISTRATION_SECRET` (a shared secret). Configure the API and worker surfaces consistently, including the same Postgres deployment and compatible bridge build. Provide the credentials required by each process; the worker does not need the Auth Admin key or webhook signing secret merely to execute operations.

Run the same API launcher and separately supervise:

```sh
.venv/bin/python apps/worker/main.py
```

Restrict the observer registration endpoint (`/internal/observer/registrations`) to the deployment's private network; do not expose it through public ingress. Keep one API instance hosting the long-lived observer. Workers dispatch operations and do not host observers. Drain or stop all old execution surfaces before changing modes. The queue-mode API performs bounded startup reconciliation of outstanding durable receipts; regular mode does not provide equivalent automatic restart reconciliation. Uncertain admissions remain durable and must never be blindly replayed. Do not flush the queue or use the devserver's provisioning behavior on a deployment.

### Optional MCP transport

MCP is **disabled by default**; the application is unchanged unless you configure `OPENORC_MCP_RESOURCE_URL`. When set, the serving API additionally exposes the Model Context Protocol Streamable HTTP endpoint at the configured resource URL (its path is exactly `/mcp`) and the public OAuth protected-resource metadata at `/.well-known/oauth-protected-resource/mcp` (RFC 9728). Ordinary REST, health, OpenAPI, webhook, browser-SSE and private routes are unaffected.

Operator prerequisites:

- `OPENORC_MCP_RESOURCE_URL`: the canonical absolute public URL of the deployment's MCP endpoint, ending in exactly `/mcp`. HTTPS is required except for explicit loopback hosts in local development. The resource URL is the deployment's identity: serve it at the exact configured origin through your HTTPS proxy, and configure the OAuth issuer to accept it as the RFC 8707 resource indicator. It is never derived from request headers.
- An OAuth authorization server that remains authoritative for issuer discovery, public-client PKCE authorization, dynamic client registration, token exchange, refresh and grant revocation. With the qualified Supabase Auth project this is the project's OAuth 2.1 server; Core runs no authorization server and no OAuth proxy, and supplies no login/consent UI — deploy and secure your own trusted authorization and consent frontend.
- Revocation semantics: MCP admission consults the authorization server's live session (`auth.sessions`) on every request, so a signed-out or revoked grant loses MCP access immediately even while a cached token remains cryptographically valid. An authorization-server outage denies MCP admission with 503 (it never degrades to signature checking).

Credential classes are separated: MCP admits only genuine OAuth-client access tokens (signed subject, OAuth client ID and session ID) bound to the configured resource; ordinary browser session tokens are rejected on `/mcp`, and OAuth-client tokens are rejected on the ordinary REST API. MCP admission grants the authenticated Owner the disclosed **Profile-wide** scope of their currently authorized Workspaces — disclose this scope in your consent frontend. No selectable Workspace grants or additional permissions exist at this layer.

`OPENORC_MCP_SUPABASE_COMPAT_PROFILE_ID` (optional UUID; valid only with the resource URL configured) opts into a **temporary compatibility mode** for deployments whose Supabase Auth project cannot yet bind access tokens to the resource: its access-token audience stays the generic value even when the `resource` parameter is accepted on authorization, exchange and refresh (verified against a real project). In this mode MCP admission is limited to that one existing Profile and additionally accepts tokens carrying the issuer's exact ordinary audience. This is an intentional, documented non-conformance for dedicated single-operator deployments — it is not suitable for public or multi-user onboarding, and the operator owns enabling it, disabling it, and qualifying strict issuer-side resource binding before opening access to other users. Startup diagnostics identify the mode.

For qualification, extend the checks in [Qualify the deployment](#qualify-the-deployment): an unauthenticated `GET /.well-known/oauth-protected-resource/mcp` must return the configured resource and issuer; an unauthenticated `POST /mcp` must return a `401` Bearer challenge naming that metadata; and a representative MCP client must complete initialization with a qualified OAuth credential. Never log `Authorization` headers or token material at any layer.

When a client holds an active MCP Events webhook subscription, the serving process delivers committed selected workflow occurrences to the subscription's verified HTTPS callback asynchronously, after commit and independently of workflow execution. Delivery is **best effort, at-least-once, and live-from-now**: it starts from subscription activation (never scanning history to replay missed events), and notification hints are transient, so occurrences may be lost under pressure or process restarts. There is no delivery guarantee, replay, cursor, or delivery-status query. Each subscription occurrence is attempted once plus at most four bounded-backoff retries within 15 minutes of acceptance (bounded by the subscription's remaining TTL); a receiver `Retry-After` is honored only within that window; HTTP 410/413, destination-safety refusals, TLS failures and exhausted budgets abandon the delivery without affecting the subscription. Internal operating bounds (fixed for this release, not configurable): 1024 queued hints, 4 concurrent outbound requests per process, 1 per destination host per process, 4096 retained delivery bookkeeping rows, and 256 outstanding deliveries per destination host across processes; work beyond a bound is dropped with sanitized evidence rather than queued. Confirmable loss of a subscription's authorization, subject, or event contract deactivates the subscription server-side and attempts one best-effort signed `terminated` notice; TTL expiry, explicit unsubscribe, per-message 410/413, and temporary authorization-server outages never do. No destination URL, body, signature, secret, or token material is ever logged.

## Network and operational requirements

Terminate public HTTPS at the deployment edge and restrict direct access to the backend. Permit the public API, webhook and OAuth callback routes as appropriate; keep internal routes private. Configure CORS only for explicit trusted browser origins if needed (default disabled); CORS is not an authorization mechanism. Avoid buffering SSE responses and configure streaming timeouts appropriately. Provide edge request/IP and denial-of-service protection in addition to the application process's limits.

**Never log the user-authorization callback query string**, including at proxies, hosting layers and telemetry collectors. The callback contains OAuth code and correlation state. Also keep authorization headers, webhook signatures and secret configuration out of logs. GitHub delivery acknowledgement requires authenticated durable intake within its normal delivery deadline.

Use protected secret storage, monitor service logs/health and optional telemetry, and maintain restorable database backups including the supported Vault and Auth data. Keep runtime and deployment credentials separate. During upgrade or shutdown, drain active work where possible and retain the database and external runtime state. Do not blindly replay uncertain external operations following restart; observe the documented recovery limitations. Roll back the application only when the applied schema remains compatible; do not reset a production database to roll back a release.

### Offline stranded-initialization recovery

For a stranded Task that never completed session initialization, the supported maintenance command may account for admitted initialization receipts so ordinary Owner Cancel can proceed. This is not online recovery and does not cancel, replace sessions, fabricate readiness or release capacity.

1. Establish exclusive maintenance: stop and drain every API, local executor, RQ worker and observer that can act on the deployment. Prevent automatic restart and keep the database and runtime/Hub reachable and otherwise untouched.
2. From the deployed release and its locked environment, use the exact internal Workspace and Task UUIDs:

   ```sh
   .venv/bin/python scripts/recover_stranded_initialization.py \
     --workspace-id <workspace-uuid> \
     --task-id <task-uuid>
   ```

   The command refuses anything outside its narrow stranded-bootstrap shape (pristine current Task with both role bindings CONNECTING and outstanding admitted initialization receipts). Exit 0 means the receipts have been positively accounted and the durable Cancel eligibility predicate holds. A nonzero exit means the evidence or eligibility remains unresolved; investigate the reported condition rather than bypassing the refusal.
3. Restart Core normally and invoke ordinary Owner Cancel for the Task. If Cancel is not offered or is refused, investigate rather than forcing it. Verify the archived Task and released session mapping/capacity before resuming normal operation.

Never edit workflow rows directly or replay uncertain operations to make recovery succeed.

## Qualify the deployment

The following checks are operator-run and are not a substitute for an end-to-end workflow qualification:

1. Confirm the selected build/revision, runtime configuration, migration history and database connectivity. Verify the effective Vault privilege posture for browser-facing roles.
2. Request `GET /healthz` on the HTTPS API origin; expect HTTP 200 and the selected Core version. This proves the health surface, not all downstream integrations.
3. Check the Supabase Auth JWKS endpoint (`<SUPABASE_URL>/auth/v1/.well-known/jwks.json`) and GitHub sign-in configuration. An unauthenticated request to `GET /api/v1/profile/github-user-authorization` must return 401.
4. Verify the GitHub App identity using the deployed credentials without printing them. Send a genuine provider-signed webhook delivery (for example, a GitHub App ping) and inspect the successful response in GitHub's delivery UI.
5. Using a Supabase access token obtained by GitHub sign-in, operate the versioned API according to the running instance's `/docs` and `/openapi.json` (also `/redoc`). Confirm authenticated Profile bootstrap, complete the separate GitHub App user authorization, configure a Workspace with an authorized GitHub installation/repository and an externally managed Cline Hub Connection, and configure the Producer/Reviewer role bindings using the API's supported contracts. The API stores runtime-control credentials via its scoped Connection/Vault boundary; do not inject runtime-owned provider/Git secrets into the backend.
6. With an isolated fixture repository, validate the actual Owner-authorized issue-to-merge workflow, including Cline connectivity, plan/review, implementation, PR review and explicit Owner merge authority. Do not use a real production engineering issue merely to test infrastructure.

The reference deployment has passed backend infrastructure/deployment-flow qualification and, with Core v0.3.17, two consecutive deployed regular-mode issue-to-merge happy-path runs with explicit Owner approvals and verified fixture restoration. This is evidence for the tested reference configuration, not certification of every self-hosted environment or unattended engineering work. Operators must verify their own deployment, runtime compatibility, credentials and workflow behavior; broader adverse-condition and client/product qualification remain separate. A green health endpoint alone does not establish engineering readiness.
