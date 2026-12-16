# OpenOrc

**Turn Cline into a persistent, governed software factory.**

[Website](https://openorc.dev) · [Engineering Notes](https://openorc.dev/notes/)

OpenOrc is a source-available AI software factory that orchestrates engineering work from GitHub issue to independently reviewed, human-authorized merge.

Two independent AI agents autonomously plan, challenge, implement, review, and refine engineering work. OpenOrc coordinates their interaction, maintains durable workflow state, and brings technically reviewed outcomes to you for consequential decisions.

**Agents do the work. Humans own the outcome.**

> **Development status:** OpenOrc is under active development. Core v0.3.17 has passed repeated deployed headless issue-to-merge happy-path qualification. The conversational client, graphical frontend and broader production hardening remain ahead.

## Stop being the message bus between your AI agents

AI coding agents can perform substantial engineering work. Independent AI reviewers can identify mistakes, challenge architectural decisions, and improve implementation quality.

But using them together often creates another job for the human:

- Transferring implementation plans between agents.
- Relaying review findings and requesting revisions.
- Coordinating repeated implementation and review cycles.
- Tracking which plan or code revision was actually approved.
- Managing long-running sessions and recovering from interruptions.

The agents are doing the engineering work. You're doing the orchestration.

OpenOrc is designed to automate that coordination without taking away your engineering authority.

## Autonomous adversarial engineering

OpenOrc goes beyond assigning one agent to write code and another to review it.

It establishes two independent, complementary roles:

- **Producer:** Develops implementation plans, writes code, runs tests, and resolves review findings.
- **Reviewer:** Independently challenges plans, evaluates committed code, identifies material problems, and determines when the work is technically acceptable.

Each role operates within its own persistent, Task-scoped session, with independent context, instructions, and model configuration.

The Producer and Reviewer interact autonomously through iterative review and revision cycles. The Producer addresses findings, the Reviewer evaluates the revised work, and the cycle continues until the review subject is accepted or human intervention becomes necessary.

You don't need to copy messages between agents, coordinate their disagreements, or manually initiate every review round.

This happens twice during the engineering lifecycle: **before implementation and after implementation.**

### From GitHub issue to merge

![OpenOrc autonomous Producer–Reviewer workflow](docs/assets/openorc-workflow.svg)

**Agents iterate. Humans decide.**

Review loops are bounded. If the agents cannot resolve material findings within the configured limits, OpenOrc escalates the matter to the Owner rather than allowing endless autonomous debate.

Reviewer acceptance establishes technical clearance. It does not replace human authorization.

**Maximum automation between gates. Explicit human authority at consequential boundaries.**

## What makes OpenOrc a software factory?

### Independent perspectives

The Producer and Reviewer can use different models and inference providers through Cline.

Rather than relying exclusively on one model to evaluate its own reasoning, OpenOrc enables independent perspectives to challenge and improve engineering outcomes.

### Autonomous review and remediation

Review findings are not simply another list of problems for you to manage.

OpenOrc coordinates revisions and subsequent reviews without requiring you to act as the intermediary.

### Durable engineering workflows

Tasks, plans, review decisions, authorization, runtime-session bindings, workflow transitions, and audit history are maintained independently of transient agent conversations.

OpenOrc is designed to handle interruptions, stale operations, retries, and uncertain external outcomes without relying on an AI agent to remember what should happen next.

### Exact-subject review

A Reviewer evaluates a specific implementation plan or committed pull-request head.

If the reviewed code changes, previous acceptance does not apply to the new revision. The updated work must be reviewed.

Engineering decisions remain tied to the artifacts they actually concern.

### Human authority by design

OpenOrc does not automatically merge code.

The Owner retains authority over implementation, pull-request publication, and merge decisions. GitHub enforces repository policies and confirms merge outcomes.

The objective is not maximum AI activity. It is more useful engineering work per unit of human attention.

## Keep your Cline setup

OpenOrc is not another coding agent, IDE, or inference provider.

Cline remains responsible for model execution, tools, credentials, provider configuration, and native runtime capabilities.

OpenOrc governs the engineering workflow around it.

Connect your externally managed Cline Hub and retain control over your models, inference providers, tools, and development environment.

The Producer and Reviewer are logical engineering roles, not identities tied to particular models.

OpenOrc is Cline-first in v1, with runtime-neutral architectural boundaries for future integrations.

**Change your models, not your engineering workflow.**

## Persistent engineering environments

OpenOrc separates the persistence of your development environment from the persistence of individual engineering tasks.

Your Cline environment can retain repositories, dependencies, installed toolchains, caches, and native runtime configuration across Tasks.

Each new Task establishes isolated Producer and Reviewer sessions and working contexts. Within that Task, those sessions persist across planning, implementation, and review.

Host your Cline environment independently of your personal computer, allowing engineering work to continue remotely without keeping your laptop running.

**The environment persists across Tasks. Agent conversations remain Task-scoped.**

## GitHub-native by design

OpenOrc does not replace your engineering backlog or introduce another proprietary source of truth for your code.

Three systems retain distinct responsibilities:

| System | Responsibility |
|---|---|
| GitHub | Issues, requirements, dependencies, branches, commits, pull requests, CI, repository policies, and merge outcomes |
| OpenOrc Core | Tasks, plans, reviews, Owner decisions, runtime-session bindings, workflow transitions, and audit history |
| Cline | Agent conversations, tools, model execution, provider configuration, and working files |

OpenOrc reconciles external operations against authoritative system state. Agent output is validated and tied to the exact review subject.

Neither an agent transcript nor a queue message determines whether an engineering Task is authorized to advance.

## Headless architecture

OpenOrc Core is the complete source-available **headless** engineering control plane, not a web application. The product boundary is the control plane itself; self-hosted Core is independent of the proprietary first-party OpenOrc Cloud client and hosted extensions.

Core exposes shared application services through a versioned HTTP/OpenAPI command-and-query surface. The same workflow rules, authorization checks, and durable state apply regardless of the client used to interact with it.

```text
Cloud web UI · API clients           External MCP clients
           │                                 │
  REST / OpenAPI                       MCP (planned)
           └──────────────┬──────────────────┘
                  Shared workflow services
                      │             │
                  Postgres      Integrations
               Workflow state     │      │
                                GitHub  Cline
```

The planned MCP server is a Core interface over the same application services as REST, not a separate workflow engine. External agents and any future public CLI/SDK consume the control plane. The proprietary Cloud web UI is a first-party client, not part of Core. The reference deployment already uses a maintained internal command-line regression client against the HTTP API.

Postgres remains the durable workflow authority across both supported backend execution modes:

- **Regular mode:** Bounded in-process execution without a separate worker service or Valkey.
- **Queue mode:** Distributed execution through RQ/Valkey workers.

Both modes use the same workflow implementation.

See the [developer guide](docs/development.md) for API contracts, execution modes, configuration, transport safeguards, and operational details.

## Project status

**OpenOrc Core is under active development.**

The headless backend control plane is implemented, including:

- Domain and persistence foundations.
- Versioned HTTP/OpenAPI control plane.
- GitHub integration.
- Cline runtime integration.
- Issue-to-merge workflow implementation.
- Durable execution and workflow state.

Production infrastructure and deployment-flow qualification have been completed. Core v0.3.17 also passed two consecutive real deployed issue-to-merge happy-path runs in regular execution mode, using independent agent planning and review, actual GitHub publication and merge, explicit human approvals, Task archival and verified fixture restoration without manual workflow intervention.

This establishes the headless happy-path baseline, not comprehensive failure, recovery, concurrency or queue-mode live qualification. The proprietary Cloud graphical frontend, Core MCP server and external MCP client qualification, and any public CLI/SDK remain ahead.

OpenOrc is not yet a complete end-to-end product ready for general onboarding.

## Self-hosting

OpenOrc Core is a standalone, source-available engineering control plane designed for self-hosting.

The backend requires:

- A Supabase project.
- A GitHub App.
- An externally managed Cline Hub.

Regular execution mode does not require a separate queue service or worker. Use the versioned API with your own authorized client; configure GitHub sign-in through your own Supabase Auth project. When OAuth-based MCP support is available, self-hosters will also supply their own authentication and connection-consent frontend. No proprietary Cloud dependency is required.

The [self-hosting guide](docs/self-hosting.md) covers release builds, runtime configuration, database migrations, authentication, integrations, and operational checks.

## Development

Python 3.13 powers the control plane; Node 24 is required for the Cline SDK bridge. Core does not own the product Vue frontend. The legacy scaffold remains in this checkout temporarily pending relocation; the [developer guide](docs/development.md) distinguishes current local commands from the headless architecture.

A typical backend development setup starts with:

```bash
uv sync
cp .env.example .env
# Configure the development environment values.
./scripts/devserver.sh
```

The devserver provisions a disposable, Docker-free native local Supabase environment for development verification. No hosted Supabase configuration is required by the devserver.

This is a local development and smoke-testing path, not a production installation method.

See the [developer guide](docs/development.md) for prerequisites, environment configuration, testing, supported execution modes, and local service lifecycle.

Additional references:

- [Supabase migrations](docs/supabase-migrations.md)
- [Testing](tests/README.md)
- [Repository contributor guidance](AGENTS.md)

## Engineering Notes

OpenOrc originated from practical experience building software with independent AI agents.

Our Engineering Notes explore the ideas, trade-offs, and lessons behind the product.

- [OpenOrc Started as Copy and Paste Between Two AI Models](https://openorc.dev/notes/openorc-started-as-copy-and-paste-between-two-ai-models/)
- [Why AI Review Needs a Stopping Rule](https://openorc.dev/notes/why-ai-review-needs-a-stopping-rule/)
- [Stop Sharing Context Between AI Agents. Start Sharing Contracts.](https://openorc.dev/notes/stop-sharing-context-between-ai-agents-start-sharing-contracts/)
- [AGENTS.md at Scale: A Practical Guide to Nested Instructions](https://openorc.dev/notes/agents-md-at-scale/)
- [A Group Chat Is Not an Engineering Workflow](https://openorc.dev/notes/a-group-chat-is-not-an-engineering-workflow/)

[All Engineering Notes](https://openorc.dev/notes/) · [RSS feed](https://openorc.dev/notes/feed.xml)

## Follow OpenOrc

We're building OpenOrc for developers who want to delegate substantial engineering work to AI agents without becoming full-time agent coordinators.

If you're interested in AI software factories, autonomous engineering workflows, independent agent review, or governed software development, star this repository and follow our progress.

[openorc.dev](https://openorc.dev)

## License

Copyright © 2026 Oliver Cheung.

OpenOrc is licensed under the **Elastic License 2.0 (ELv2)**.

It is source-available and may be self-hosted under that license. Providing OpenOrc itself as a hosted or managed service requires a separate commercial license.

See [LICENSE](LICENSE).
