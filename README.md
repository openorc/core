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

**The environment persists; Task conversations do not cross Task boundaries.** Each new Task creates its own isolated Producer and Reviewer sessions and working contexts. Within a Task, those sessions persist across planning, implementation, and review. OpenOrc Cloud would manage the ClineBox host lifecycle; Cline remains the owner of its provider credentials and native configuration.

## Headless by design

**OpenOrc Core is the product; no particular frontend is the product boundary.**

Core exposes a client-independent control plane built around shared application services and a versioned HTTP/OpenAPI command-and-query surface (see [`/docs` and `/openapi.json`](docs/development.md#public-apiv1-http-contract) on a running API process). The same workflow authority, authorization checks, and durable state apply regardless of how an Owner interacts with it.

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

The Vue interface, direct API consumers, future CLI/SDK tools, and MCP-based clients are ways to operate the same backend, **not separate workflow engines**. Client availability evolves with the project; this diagram describes the architectural boundary, not a claim that every interface is already shipped.

## Architecture and ownership

OpenOrc separates three sources of truth:

- **GitHub:** engineering requirements and dependencies, branches and commits, pull requests, CI, and final merge outcomes.
- **OpenOrc Core / Postgres:** Tasks, plans, reviews, Owner decisions, runtime-session bindings, workflow transitions, and audit history.
- **Connected agent runtimes:** agent conversations, tools, model execution, and working files.

GitHub changes are reconciled against GitHub's authoritative state. Agent output is validated and tied to the exact subject OpenOrc assigned. Neither a queue message nor an agent transcript gets to decide whether a Task is authorized to advance.

Core is **Cline-first in v1, runtime-neutral at its architecture boundaries**. OpenOrc does not implement its own coding agent or model runtime.

The backend offers two deployment choices over **one shared workflow implementation**, selected through `OPENORC_EXECUTION_MODE`: **regular mode** (default) executes operations through a bounded in-process executor with no separate worker service or Valkey, and **queue mode** delivers the same operations through RQ/Valkey workers with an explicitly supplied `VALKEY_URL`. Postgres remains the durable authority in both modes, and the RQ worker refuses to start in regular mode. Every authenticated public `/api/v1` request is additionally admitted through process-local transport safeguards — a per-Profile request rate limit (HTTP 429 with `Retry-After`), a request-body size bound (HTTP 413), and concurrent live-stream subscription maxima (HTTP 429/503); admission refusal is a transport outcome, never a workflow failure, and deployment owns edge/IP protection beyond these bounds. Configuration and operational detail live in the [developer guide](docs/development.md).

## Project status

**Core 0.2.0: the headless backend control plane is implemented and has passed production infrastructure and deployment-flow qualification. Full deployed issue-to-merge workflow validation and subsequent client/product work are still outstanding.**

OpenOrc is under active development and is not yet a complete end-to-end product. The repository contains the source-available Core implementation: the domain and persistence foundations, the versioned HTTP/OpenAPI control plane, the GitHub integration, and the Cline runtime integration, covering the full issue-to-merge workflow. The managed ClineBox option is a planned OpenOrc Cloud capability, not yet generally available, and the web UI, CLI/SDK, and MCP clients shown in the architecture diagram are planned interfaces, not shipped capabilities.

## Self-hosting

Deploy the standalone Core backend with a Supabase project, a GitHub App, and an externally managed Cline Hub. Regular execution mode needs no separate queue service or worker. The **[self-hosting guide](docs/self-hosting.md)** covers the release build, runtime configuration, database migrations, authentication, integrations, and operational checks. No managed hosting service or private repository is required.

## Development

Python 3.13 and Node 24 are the primary toolchain runtimes. The detailed setup, environment, test, and local service instructions live in the **[developer guide](docs/development.md)**.

A typical backend setup starts with:

```bash
uv sync
cp .env.example .env
# Configure the development environment values (no hosted Supabase
# configuration is required by the devserver).
./scripts/devserver.sh
```

The devserver provisions a disposable Docker-free native local Supabase environment for local verification and is the Owner-run local development smoke test — see the guide for its prerequisites, supported modes, and cleanup behavior. It is not a production installation path; use the [self-hosting guide](docs/self-hosting.md) for a persistent deployment.

Additional references: [Supabase migrations](docs/supabase-migrations.md), [testing](tests/README.md), and [repository contributor guidance](AGENTS.md).

## License

Copyright © 2026 Oliver Cheung. OpenOrc is licensed under the **Elastic License 2.0 (ELv2)**. It is source-available and may be self-hosted under that license; providing OpenOrc itself as a hosted or managed service requires a separate commercial license. See [LICENSE](LICENSE).
