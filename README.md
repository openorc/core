# OpenOrc

**Turn Cline into a persistent, governed software factory.**

OpenOrc coordinates Cline-powered engineering work from GitHub issue through planning, independent review, implementation, and human approval to a reviewed pull request and Owner-controlled merge. It handles the handoffs, durable workflow state, and recovery so you can delegate substantial work without manually managing the Producer/Reviewer loop.

**Keep your runtime, models, and tools.** Cline remains the coding runtime and owns model/provider configuration, credentials, tools, and execution. GitHub remains the durable engineering record. OpenOrc governs the workflow between them. It is Cline-first in v1, with runtime-neutral architecture boundaries for future integrations.

## From issue to merge

```text
GitHub issue
    ↓
Producer prepares a plan
    ↓
Reviewer evaluates the plan
    ↓
Owner authorizes implementation
    ↓
Producer implements and pushes code
    ↓
Owner authorizes PR creation
    ↓
OpenOrc publishes the PR
    ↓
Reviewer evaluates the committed PR head
    ↕
Producer remediates findings as needed
    ↓
Owner requests merge
    ↓
GitHub confirms merge
```

Producer and Reviewer are **separate logical roles with persistent, Task-scoped sessions**. They may share one Cline Hub while keeping independent session context and role configuration. The workflow uses bounded review loops, exact plan/commit review subjects, explicit Owner authority, and safe handling of retries, stale operations, and uncertain external outcomes.

The goal is to automate coordination *between* human decisions, not to automate away the human's responsibility for them.

## Your Cline environment, two ways

- **Bring your own Cline Hub:** connect an externally managed Cline runtime and keep operating its environment, providers, credentials, and tools yourself. The full self-hosted OpenOrc Core workflow does not depend on OpenOrc Cloud.
- **Managed ClineBox (planned OpenOrc Cloud option):** use a persistent, Workspace-scoped development environment running Cline, with repositories, installed toolchains, dependencies, caches, and native runtime configuration retained across Tasks. Eligible idle environments can be hibernated and restored instead of being rebuilt for every task.

**The environment persists; Task conversations do not cross Task boundaries.** Each new Task creates its own isolated Producer and Reviewer sessions and working contexts. Within a Task, those sessions persist across planning, implementation, and review. OpenOrc Cloud manages the ClineBox host lifecycle; Cline remains the owner of its provider credentials and native configuration.

## Headless by design

**OpenOrc Core is the product; no particular frontend is the product boundary.**

Core exposes a client-independent control plane built around shared application services and a canonical HTTP/OpenAPI command-and-query surface. The same workflow authority, authorization checks, and durable state apply regardless of how an Owner interacts with it.

```text
                 Client interfaces
      Vue web UI · API integrations · CLI/SDK
             MCP / conversational clients
                         │
                    OpenOrc API
                         │
               Shared workflow services
                   │             │
             Postgres         Integrations
          workflow state      │         │
                            GitHub    Cline
                                     runtime
```

The Vue interface, direct API consumers, future CLI/SDK tools, and MCP-based clients (including interactive MCP Apps) are ways to operate the same backend, **not separate workflow engines**. Client availability evolves with the project; this diagram describes the architectural boundary, not a claim that every interface is already shipped.

## Architecture and ownership

OpenOrc separates three sources of truth:

- **GitHub:** engineering requirements and dependencies, branches and commits, pull requests, CI, and final merge outcomes.
- **OpenOrc Core / Postgres:** Tasks, plans, reviews, Owner decisions, runtime-session bindings, workflow transitions, and audit history.
- **Connected agent runtimes:** agent conversations, tools, model execution, and working files.

GitHub changes are reconciled against GitHub's authoritative state. Agent output is validated and tied to the exact subject OpenOrc assigned. Neither a queue message nor an agent transcript gets to decide whether a Task is authorized to advance.

Core is **Cline-first in v1, runtime-neutral at its architecture boundaries**. OpenOrc does not implement its own coding agent or model runtime.

### Execution modes

The v1 execution design provides two deployment choices over **one shared workflow implementation**, selected through `OPENORC_EXECUTION_MODE`:

- **Regular mode (default):** a bounded local executor owned by the API serving process, without a separate worker service or Valkey. Capacity is bounded (`OPENORC_LOCAL_EXECUTOR_WORKERS`, default 2; `OPENORC_LOCAL_EXECUTOR_PENDING`, default 8), and saturation or shutdown refuses before acceptance.
- **Queue mode:** RQ/Valkey delivers the same operations to independently deployed workers through an explicitly supplied `VALKEY_URL` (no implicit default backend). The serving API/control-plane process hosts the one long-lived detached-turn observation host itself — never inside a workhorse — and serves the private authenticated registration handshake (`/internal/observer/registrations`) a queue dispatch worker must positively attest before admitting any detached model turn (`OPENORC_QUEUE_OBSERVER_REGISTRATION_URL` + `OPENORC_QUEUE_OBSERVER_REGISTRATION_SECRET`, both required in queue mode). The v1 deployment assumption is one API instance per deployment: multiple API instances must not silently split in-memory session registrations, and a worker that cannot attest a live observer registration refuses before any enqueue. On an observer-host restart, one bounded durable reconciliation re-proves the durable outstanding receipts — READY sessions through their immutable binding, CONNECTING initialization sessions through their receipt's provisional identity — without fabricating results from status-only evidence.

Both modes submit the same typed operation invocations through one shared dispatcher, and both dispatch every ordinary agent turn through the same detached-dispatch services — a queue worker records the admitted/refused/uncertain admission outcome on the durable receipt and exits after the durable admission, while the independently observed completion settles through the same shared correlation and continuation paths in either mode (issue #347). The RQ worker refuses to start in regular mode. Postgres remains the durable authority in both modes; neither local memory nor queue IDs are workflow truth. GitHub webhook dispatch and the on-demand reconciliation sweep are mode neutral: both are registered shared-operation handlers, and the authenticated webhook route and the explicit sweep submission seam use the serving process's active submitter in either mode.

### Baseline API resource protection

Every authenticated public `/api/v1` request is admitted through three process-local transport safeguards (issue #429), shared by both execution modes. All are scoped to **one serving API process**: there is deliberately no distributed enforcement claim, no mandatory Valkey dependency, and no new durable state. Admission refusal is a transport outcome, never a workflow failure; deployment owns edge/IP/DDoS protection beyond these bounds.

- **Authenticated request rate** — `OPENORC_API_RATE_LIMIT_PER_MINUTE` (default 300): one fixed per-minute budget per verified Profile across all Workspaces, shared across the Profile (`authenticated_profile`) and session (`authenticated_session`) authentication seams so a request is charged exactly once. SSE connection and reconnection requests are charged like any other authenticated request; individual SSE frames never are. Excess is refused with HTTP 429 and a meaningful `Retry-After` (whole seconds to the window boundary) before the route's expensive/effectful services run. Accounting memory is bounded with expiry and a finite key capacity; saturation fails closed instead of silently disabling limiting. Health, GitHub webhook ingress, the OAuth callback ingress, and private observer registration keep their separate contracts.
- **Public request body** — `OPENORC_API_MAX_REQUEST_BODY_BYTES` (default 1 MiB): inbound `/api/v1` request bodies are bounded on the **actual received bytes** while receiving (chunked and untruthful `Content-Length` input included), and admission completes before any route handler or effectful service runs — including endpoints that never declare a request body. Oversized input is refused with exactly one correlated HTTP 413. The GitHub webhook ingress keeps its own separate 25 MiB bounded reader and raw signature verification.
- **Concurrent Workspace SSE subscriptions** — `OPENORC_API_MAX_SSE_SUBSCRIPTIONS_PER_PROFILE` (default 10, across all Workspaces) and `OPENORC_API_MAX_SSE_SUBSCRIPTIONS_PER_PROCESS` (default 100): both maxima are acquired atomically before the stream registers its listener consumer or allocates telemetry presentation resources, held for the subscription lifetime, and released on every exit path (normal termination, disconnect, cancellation, setup failure, shutdown — including exits before stream iteration starts). Profile exhaustion is HTTP 429; process exhaustion is HTTP 503. Mandatory runtime observers and cost/settlement processing are unaffected.

Supplied values must be positive integers; malformed or sub-minimum values fail startup like every other configuration error. `Retry-After` is exposed to browser clients through the optional CORS layer.

## Project status

**Phase 2: headless backend control plane, in progress.**

OpenOrc is under active development and is not yet a complete end-to-end product. The repository contains the source-available Core implementation, including its domain and persistence foundations, GitHub integration, and Cline runtime integration. Other client interfaces and workflow capabilities continue to evolve. The managed ClineBox option is not yet generally available.

## Development

Python 3.13 and Node 24 are the primary toolchain runtimes. The detailed setup, environment, test, and local service instructions live in the **[developer guide](docs/development.md)**.

A typical backend setup starts with:

```bash
uv sync
cp .env.example .env
# Configure the required Supabase/development environment values.
./scripts/devserver.sh
```

The devserver provisions an ephemeral Supabase branch for local verification. See the guide for its prerequisites, supported modes, and cleanup behavior.

Additional references: [Supabase migrations](docs/supabase-migrations.md), [testing](tests/README.md), and [repository contributor guidance](AGENTS.md).

## License

Copyright © 2026 Oliver Cheung. OpenOrc is licensed under the **Elastic License 2.0 (ELv2)**. It is source-available and may be self-hosted under that license; providing OpenOrc itself as a hosted or managed service requires a separate commercial license. See [LICENSE](LICENSE).
