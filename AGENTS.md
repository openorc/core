# OpenOrc Core Agent Context

## Product and repository boundaries

OpenOrc is a runtime-neutral control plane for governed GitHub-backed engineering, currently integrated with Cline. It is a component of the wider AI engineering factory: it coordinates work; it does not replace GitHub, CI, coding runtimes, models, external Planner/Operator clients or observability systems.

Core is the complete ELv2 source-available headless product, including Supabase persistence/auth and the supported Cline adapter. Core owns shared identity, authorization, workflow and client-independent API contracts, not a first-party frontend. The proprietary Vue client and hosted extensions belong to Cloud. Self-hosters supply their own client and browser authentication/consent surfaces where needed. Cloud may depend on Core; Core must not depend on Cloud or assume hosted billing or infrastructure. Preserve the Node/TypeScript Cline SDK bridge independently of any frontend tooling.

Goblin is the continuation of the Cline codebase. During the naming transition, Cline and Goblin terminology may coexist in requirements, documentation and implementation. Existing Cline package names, commands, configuration, environment variables and adapter identifiers remain valid until explicitly migrated. Use actual implemented interfaces and preserve compatibility contracts. Do not undertake incidental renaming or treat retained Cline naming as a defect.

- GitHub owns engineering requirements, committed code, PRs, checks and merge policy/outcomes. Webhooks trigger authoritative reconciliation.
- Postgres owns durable OpenOrc workflow and authority. Runtimes own conversations, private execution state and native credentials. Queue state, transcripts and telemetry are not workflow authority.
- API and worker entrypoints are thin transports over shared services/domain. The MCP transport likewise projects the existing services; it must not duplicate authority or proxy REST. Persistence owns durable representation; adapters own external mechanics and normalized evidence. Keep shared workflow runtime-neutral and independent of client presentation.
- Workspace isolation is a security boundary. Fail closed on unauthorized, stale or ambiguous authority. Never commit secrets, log sensitive content or store raw secrets in ordinary application tables. Credentials belong to their direct consumer.

## Workflow invariants

- One current Task per repository issue; archived attempts remain history. Separate Task-scoped Producer and Reviewer sessions and working contexts; no free-form Owner–Producer chat. Never replace a lost session silently.
- Implementation and merge require explicit Owner authority over exact subjects. Review binds immutable plan revisions or exact committed PR heads. Prompt customization cannot alter protocol or authority.
- Use the shared Level 1/2/3 operational failure machinery and existing durable dispositions; no local retry or gate-selection policy. Preserve exact one-shot claims, positive observation registration, truthful effect evidence, atomic settlement and committed-state continuation. Uncertainty never authorizes blind replay.
- Both execution modes use shared detached ordinary-turn services; the serving process owns observation. Queue workers do not wait for model completion.
- Abort, Resume, Cancel, cleanup and archival preserve exact-session authority, accounted effects and immutable history. Cancel is not deletion of GitHub artifacts. Read the service/worker guides for these operations.
- Browser live updates use authorized SSE; runtime telemetry is optional and observational.

## Development and validation

For every Python implementation or remediation, run all three checks from the root in the locked environment after final changes, before pushing or reporting completion:

~~~sh
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m pyright
~~~

Report each actual result separately. Run applicable deterministic tests and affected-surface checks; see `tests/AGENTS.md`, `tests/README.md` and `.github/workflows/ci.yml`. New behavior needs tests; fixes need regression coverage. Reuse existing coverage rather than re-proving dependencies.

Ordinary tests are DB-free and deterministic. CI runs the isolated real-Postgres persistence suite. Agents must not manually run `scripts/devserver.sh` (including `--testdb`) or live-infrastructure qualification; those are Owner responsibilities.

## Dependencies

- Select current stable versions from authoritative upstream releases/registries, not model memory. Verify compatibility with pinned toolchains and supported targets.
- Pin direct dependencies/tools and commit the established lockfiles; no floating transitive resolution or prereleases unless explicitly required.
- `[tool.uv] required-version` is a minimum supported version for automation compatibility; CI pins exact uv. Do not generalize this exception.
- The qualified Cline CLI/core/SDK baseline is coordinated; dependency-update PRs are signals, not authorization to upgrade it. See the adapter and bridge guides.

## Repository and release workflow

- Work on task branches and submit PRs to protected `main`; agents do not merge implementation PRs. Follow actual repository settings and `.github/AGENTS.md`.
- Assess SemVer against current main for each PR. During 0.x, patch covers fixes and release-worthy maintenance/docs, minor significant capabilities or milestones; 1.0.0 is the first production-ready v1. No mechanical bump for internal guidance, test-only or CI-only changes. Explain the decision in the PR.
- Canonical version: `src/openorc/__init__.py`; synchronize derived package/lock metadata as required, verify Python metadata and OpenAPI info.version agree, reconcile concurrent version changes. Do not synchronize unrelated package/Cloud versions or conflate release, API and implementation-phase versions.
- Publishing is separate and Owner-only: validated exact merged revision, matching immutable vX.Y.Z tag and accurate GitHub Release. Agents never create release tags or publish releases.

## Agent guidance maintenance

Read the nearest AGENTS.md and applicable cross-boundary guides before editing. Relevant guides live in `.github/`, `src/openorc/` and its subsystem directories, `packages/cline-sdk-bridge/`, `supabase/` and `tests/`.

- Keep global rules here and local invariants near the code they constrain. Avoid repeating inherited guidance.
- Replace obsolete rules when contracts change; do not append issue histories, implementation-stage summaries, interface/schema inventories or test matrices.
- Use GitHub issues and PRs for task requirements and implementation history, code/schemas/tests for exact implemented contracts, configuration/locks for versions, and qualification records for compatibility evidence. Keep repository setup in README and durable agent rules in the AGENTS.md hierarchy. `docs/` is user-facing documentation only, not a developer handbook, implementation journal, or second copy of API, protocol, or architecture contracts.
- Preserve material security, isolation, authority, correctness and recovery rules. Conciseness must not weaken the required contract.
