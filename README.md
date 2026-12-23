# OpenOrc

**Your agents. Your factory. Your rules.**

[Website](https://openorc.dev) · [Engineering Notes](https://openorc.dev/notes/)

OpenOrc Core is the source-available engineering control plane for your AI software factory. It coordinates independent agents and governs engineering work from GitHub issue to independently reviewed, human-authorized merge.

Two independent AI agents autonomously plan, challenge, implement, review, and refine engineering work. OpenOrc coordinates their interaction, maintains durable workflow state, and brings technically reviewed outcomes to you for consequential decisions.

**You manage the product. The factory manages the engineering.**

> **Development status:** Core's headless issue-to-merge workflow and authenticated MCP interface are implemented. Deployed happy-path qualification has established a baseline; broader reliability, recovery, client and product qualification remain in progress. GoblinVM and unattended Operator supervision are target capabilities. Not yet ready for general onboarding.

## Assemble your AI engineering organization

The target operating model has five distinct roles. A human **Owner** sets priorities and retains accountability. A **Planner** translates intent into GitHub issues; an **Operator** supervises tasks on the Owner's behalf; a **Producer** implements work and a **Reviewer** independently verifies it.

```mermaid
flowchart TD
    O["Owner<br/>Human accountability"] --- P["Planner<br/>ChatGPT, Claude, etc."]
    O --- A["Operator<br/>Dot, OpenClaw, etc."]
    P ---|MCP| GH["GitHub<br/>Work &amp; artifacts"]
    A ---|MCP| OC["OpenOrc Core<br/>Workflow &amp; governance"]
    GH --- OC
    OC --- VM
    subgraph VM["GoblinVM — planned Apache 2.0 reference image"]
        PR["Producer<br/>Independent session"]
        RV["Reviewer<br/>Independent session"]
        PR --- G["Goblin · Headless agent runtime"]
        RV --- G
    end
    classDef control fill:#0f766e,stroke:#0f766e,color:#ffffff
    class OC control
```

*Target architecture.* Planner and Operator are external client roles, not agents that Core supplies. Their choice depends on client compatibility and Owner authorization. GitHub is the work and artifact system of record; Core governs the engineering workflow. GoblinVM is the planned first-party reference execution environment, not a required component of Core today. The supported execution integration currently remains Cline.

MCP exposes the governed workflow to authorized external clients; it does not grant them independent or unlimited authority. Unattended supervision, dependency-aware parallel execution and automatic failure recovery are targets, not claims of current general availability.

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

Within each governed Task, it establishes two independent, complementary execution roles:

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

## What makes OpenOrc the factory's control plane?

### Independent perspectives

The Producer and Reviewer can use different models and inference providers through the supported runtime.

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

OpenOrc does not merge code without an explicit, authorized Owner decision.

The Owner retains authority over implementation, pull-request publication, and merge decisions. GitHub enforces repository policies and confirms merge outcomes.

The objective is not maximum AI activity. It is more useful engineering work per unit of human attention.

## Bring your own intelligence

OpenOrc is not another coding agent, IDE, or inference provider.

The agent runtime owns model execution, tools, credentials, provider configuration and native runtime capabilities. Core governs the engineering workflow around it.

The Producer and Reviewer are logical engineering roles with separate sessions, not identities tied to particular models. Core's architecture is runtime-neutral; the currently supported integration is a compatible, externally managed Cline Hub. See the [self-hosting guide](docs/self-hosting.md) for technical prerequisites.

Goblin is the planned independently maintained headless agent runtime derived from the existing Cline source fork. GoblinVM is its planned purpose-built MicroVM image for the reference execution environment, intended for distribution under Apache 2.0. Neither is an independently released Core integration yet. Core's ELv2 license and runtime integration boundaries remain separate.

**Change your models, not your engineering workflow.**

## Persistent engineering environments

OpenOrc separates the persistence of your development environment from the persistence of individual engineering tasks.

Your agent runtime environment can retain repositories, dependencies, installed toolchains, caches, and native runtime configuration across Tasks.

Each new Task establishes isolated Producer and Reviewer sessions and working contexts. Within that Task, those sessions persist across planning, implementation, and review.

Host your agent runtime environment independently of your personal computer, allowing engineering work to continue remotely without keeping your laptop running.

**The environment persists across Tasks. Agent conversations remain Task-scoped.**

## GitHub-native by design

OpenOrc does not replace your engineering backlog or introduce another proprietary source of truth for your code.

Three systems retain distinct responsibilities:

| System | Responsibility |
|---|---|
| GitHub | Issues, requirements, dependencies, branches, commits, pull requests, CI, repository policies, and merge outcomes |
| OpenOrc Core | Tasks, plans, reviews, Owner decisions, runtime-session bindings, workflow transitions, and audit history |
| Agent runtime | Agent conversations, tools, model execution, provider configuration, and working files |

OpenOrc reconciles external operations against authoritative system state. Agent output is validated and tied to the exact review subject.

Neither an agent transcript nor a queue message determines whether an engineering Task is authorized to advance.

## Headless architecture

OpenOrc Core is the complete source-available **headless** engineering control plane, not a web application. The product boundary is the control plane itself; self-hosted Core is independent of the proprietary first-party OpenOrc Cloud client and hosted extensions.

Core exposes shared application services through a versioned HTTP/OpenAPI command-and-query surface and an optional authenticated MCP server. The same workflow rules, authorization checks, and durable state apply regardless of the client used to interact with it.

```text
Cloud web UI · API clients           External MCP clients
           │                                 │
  REST / OpenAPI                           MCP
           └──────────────┬──────────────────┘
                  Shared workflow services
                      │             │
                  Postgres      Integrations
               Workflow state     │      │
                                GitHub  Runtime
```

The MCP server is a Core interface over the same application services as REST, not a separate workflow engine. It exposes discovery, workspace/repository and issue navigation, role configuration, task state, review discussions, and explicit workflow commands including Owner decision gates. Selected committed workflow events can be delivered to subscribed clients using the MCP Events webhook extension on a best-effort basis. Clients must re-read authoritative state before acting.

MCP admits OAuth-client access tokens issued through an authorized user grant, within the authenticated Owner's existing authority; it does not implement finer-grained role delegation or a separate approval policy. Deployment, issuer requirements, the optional single-Profile compatibility mode and client qualification are described in the [self-hosting guide](docs/self-hosting.md#optional-mcp-transport). The proprietary Cloud web UI is a first-party client, not part of Core. A maintained internal command-line regression client exercises the HTTP API.

Postgres remains the durable workflow authority across both supported backend execution modes:

- **Regular mode:** Bounded in-process execution without a separate worker service or Valkey.
- **Queue mode:** Distributed execution through RQ/Valkey workers.

Both modes use the same workflow implementation.

See the [developer guide](docs/development.md) for API contracts, execution modes, configuration, transport safeguards, and operational details.

## Project status

**OpenOrc Core is under active development.**

The headless backend control plane is implemented, including:

- Domain and persistence foundations.
- Versioned HTTP/OpenAPI control plane and optional authenticated MCP server, including governed workflow tools and MCP Events webhook subscriptions.
- GitHub integration.
- Cline runtime integration.
- Issue-to-merge workflow implementation.
- Durable execution and workflow state.

Production infrastructure and deployment-flow qualification have been completed. Core v0.3.17 also passed two consecutive real deployed issue-to-merge happy-path runs in regular execution mode, using independent agent planning and review, actual GitHub publication and merge, explicit human approvals, Task archival and verified fixture restoration without manual workflow intervention.

This establishes the headless happy-path baseline, not comprehensive failure, recovery, concurrency or queue-mode live qualification. The MCP server and its governed workflow tools are implemented; integration with specific external clients, reliable unattended Operator supervision, and broader adverse-condition qualification remain separate from implementation. The full graphical workflow frontend and independent Goblin/GoblinVM distribution remain ahead.

OpenOrc is not yet a complete end-to-end product ready for general onboarding.

## Self-hosting

OpenOrc Core is a standalone, source-available engineering control plane designed for self-hosting.

The backend requires:

- A Supabase project.
- A GitHub App.
- An externally managed Cline Hub.

Regular execution mode does not require a separate queue service or worker. Use the versioned API with your own authorized client; configure GitHub sign-in through your own Supabase Auth project. For optional OAuth-based MCP, self-hosters supply their own authentication and connection-consent frontend and qualify the issuer and client. No proprietary Cloud dependency is required.

The [self-hosting guide](docs/self-hosting.md) covers release builds, runtime configuration, database migrations, authentication, integrations, and operational checks.

## Development

Python 3.13 powers the control plane; Node 24 is required for the Cline SDK bridge. Core does not own the product frontend; see the [developer guide](docs/development.md) for local commands and the headless architecture.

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
- [Beyond UX: Designing Software for Agent Experience (AX)](https://openorc.dev/notes/beyond-ux-designing-software-for-agent-experience/)

[All Engineering Notes](https://openorc.dev/notes/) · [RSS feed](https://openorc.dev/notes/feed.xml)

## Follow OpenOrc

We're building OpenOrc for developers who want to assemble their own AI engineering organization, delegate substantial work and retain accountability without becoming full-time agent coordinators.

If you're interested in AI software factories, autonomous engineering workflows, independent agent review, or governed software development, star this repository and follow our progress.

[openorc.dev](https://openorc.dev)

## License

Copyright © 2026 Oliver Cheung.

OpenOrc is licensed under the **Elastic License 2.0 (ELv2)**.

It is source-available and may be self-hosted under that license. Providing OpenOrc itself as a hosted or managed service requires a separate commercial license.

See [LICENSE](LICENSE).
