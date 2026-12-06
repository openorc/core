# OpenOrc Core Agent Context

## Product and repository identity

OpenOrc is an open, provider-neutral control plane for governed agentic software development. It orchestrates engineering workflow; it does not replace coding runtimes, models, GitHub, CI, or observability systems.

`openorc/core` is the complete Elastic License 2.0 (ELv2) source-available product. Self-hosting must remain complete. `openorc/cloud` may depend on core; core must never import, require, or encode Cloud-only billing or infrastructure assumptions.

Supabase persistence/auth integration and the official v1 Cline adapter belong in core. Concrete OpenOrc Cloud deployment and Polar billing do not.

## Release versioning

OpenOrc Core uses semantic versioning. During 0.x development, patch releases cover fixes, documentation, and maintenance; minor releases mark significant capabilities or meaningful milestones. 1.0.0 is reserved for the first production-ready v1 product release. Software release versions are not mechanically tied to internal implementation phases or to the public API major version (`/api/v1`), and the OpenAPI specification version is independent of both. The canonical Core version lives in `src/openorc/__init__.py`; Python package metadata and the generated OpenAPI `info.version` derive from that single source. Frontend package version coordination waits until the product frontend is being released; do not synchronize unrelated package, SDK bridge, or Cloud release versions here.


- Every PR that changes shipped product behavior or release contents must assess the appropriate semantic version increment against the current `main` version. Include warranted version advancement in the same PR, respecting any explicit Owner-selected release milestone. Patch for fixes and release-worthy maintenance/documentation, minor for significant capabilities or milestones, and major only for an explicitly authorized major release. Test-only corrections, CI-only changes, internal agent guidance and other maintenance that does not warrant a new distributed release do not require a bump. Do not bump mechanically for every PR or internal implementation leaf; explain the version decision in the PR.
- When advancing the version, update `src/openorc/__init__.py` and synchronize derived package/lock metadata only as required by the existing tooling; do not introduce unrelated dependency upgrades. Verify that the canonical version, Python package metadata and generated OpenAPI `info.version` agree. Reconcile the version decision against current `main` before merge if concurrent changes have advanced it.
- The version on `main` is the development version, not proof of a published release. The Owner may publish a validated merged revision or skip intermediate versions and publish a later one. Publication is a separate Owner-only operation: after required checks pass for the selected exact merged revision, create its matching `vX.Y.Z` tag and publish the GitHub Release with accurate notes and release status. Verify the tag resolves to that revision and matches its canonical version. Never move or reuse published release tags. Agents must not create release tags or publish releases; a version bump or PR merge does not authorize publication.

## Mandatory pre-push validation

For every Python implementation or remediation, run all three repository-wide checks from the root using the locked development environment:

```sh
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/pyright
```

Lint, formatting, and type checking are independent mandatory checks. Passing lint does not imply passing formatting. Fix failures and rerun all three after the final changes, before pushing a PR branch or reporting completion. Report each check's actual result separately; do not claim an unrun check passed.

Run the applicable deterministic tests and other affected-surface checks separately, following `tests/AGENTS.md`, `tests/README.md`, the nearest subsystem guide, and `.github/workflows/ci.yml`. The deterministic baseline stays DB-free. Real-Postgres persistence validation is covered automatically by the CI workflow's **Persistence integration checks** job on every PR (issue #473); agents rely on that check and never run live infrastructure validation or `scripts/devserver.sh` (including `--testdb`), which remain Owner-only.

## Sources of truth

- **GitHub** owns durable engineering intent, issue hierarchy/dependencies, committed code, pull requests, CI/check state, branch protection, merge policy, and merge outcomes.
- **OpenOrc/Postgres** owns deterministic workflow/control truth: Tasks, session bindings, reviews, gates, executions, runtime requests, block state, and audit/workflow events.
- **Connected Agent Runtimes** own conversational context, private execution state, model/provider/tool execution, and runtime-owned credentials.
- GitHub webhooks are notifications that trigger authoritative reconciliation; webhook payloads are not a second GitHub truth source.
- Agent transcripts and RQ jobs are never durable workflow authority.

## Global architecture rules

- API routers and RQ jobs are thin transports over shared application services.
- Workflow/domain semantics belong in `src/openorc/domain/` and `src/openorc/services/`.
- Adapters own provider/runtime/API mechanics and normalization; they do not decide workflow meaning or authority.
- Persistence owns durable representation, not product semantics.
- Workflow state belongs in Postgres, never ephemeral queue state or runtime transcripts.
- Browser-facing live OpenOrc updates use authorized SSE. Runtime telemetry is optional adapter capability and is not automatically durable workflow history.
- Core must remain provider/runtime neutral above adapter boundaries.
- Use supported official external abstractions when they satisfy the contract; do not casually reimplement provider/runtime internals.
- Authentication ownership follows direct consumption. OpenOrc is not a universal vault for runtime-owned provider, MCP, Git, tool, or account credentials.

## Dependency policy

- Do not choose dependency or tool versions from model memory.
- When adding or upgrading a dependency or development tool, determine the latest stable release from its authoritative package registry or upstream release source at implementation time.
- Verify compatibility with OpenOrc's pinned runtime/toolchain versions and all supported target environments.
- Pin the selected direct dependency/tool version using the repository's established dependency and lockfile conventions.
- Transitive dependencies must be captured by the repository lock convention; do not rely on floating environment resolution.
- Avoid prerelease, nightly, RC, beta, or development versions unless the task explicitly requires one.
- Exception: `[tool.uv] required-version` is a minimum supported version (`>=`), not an exact pin, so externally managed dependency automation (Dependabot) stays compatible with the uv version it supports. CI pins the exact uv version in the setup-uv step. This relaxation applies to the uv requirement only; do not generalize it to other tooling or dependency pins.

## Cross-cutting workflow invariants

- One GitHub issue has at most one current/non-archived OpenOrc Task.
- Task boundaries are conversation boundaries. Producer and Reviewer use separate Task-scoped sessions and working contexts.
- Allowed conversational topology is Owner ↔ Reviewer ↔ Producer. There is no free-form Owner ↔ Producer chat.
- Human implementation authorization and merge decisions are explicit authority boundaries.
- Prompt customization may change instructions, never protocol, authority, session semantics, or state-machine meaning.
- Repository review is bound to exact committed subjects; PR acceptance is exact-head addressed.
- Stale workflow-changing operations must never be applied to newer subjects or gates.
- Operational workflow failures use OpenOrc's shared Level 1 (authorized operation/evidence) → Level 2 (failure disposition) → Level 3 (exceptional blocking/gate selection) path where applicable. Do not invent per-workflow retry or escalation machinery; read `src/openorc/services/AGENTS.md` before adding a failure path. Direct controls/guards may enter Level 3 without Level 2.
- Lost Task role sessions are blocking/recovery conditions; never silently replace them.
- Both regular and queue execution modes dispatch ordinary workflow agent turns through the same detached application services. Dispatchers return after durable admission; the independently managed serving-process observation host owns completion observation. Queue workers never host the observer or wait for model completion. No legacy blocking fallback for ordinary Cline workflow turns.
- Commit the exact authorized operation's one-shot claim and receipt before external effects; require positive observation registration before detached admission. External session/turn references, admission acknowledgements, and runtime status are evidence, not workflow authority. Missing, ambiguous, or stale evidence must never fabricate a result or authorize blind replay.
- Validate attributable formal completions against the original exact session, operation, and current subject. Settle through the owning service atomically with the receipt; the single shared post-commit completion handoff derives continuation authority from committed state. No second workflow ledger, observer, or per-family continuation framework.
- Owner Abort commits the block before sending the exact-session Interrupt; only positively attributed interruption evidence settles its intent. Unsettled Interrupts veto competing controls. Owner Resume continues the original authorized operation on the same live session with the original expected formal family, not a replacement attempt or replay of the original prompt. A resolved Owner gate stays resolved; later operational failures use the shared failure path.
- Terminal cleanup is optional, bounded, one-shot, and scoped to the original eligible Producer checkout; archival is mandatory and cleanup failure never reverses terminal history. Never redispatch uncertain cleanup.
- For operation-specific dispatch, settlement, recovery, publication, and continuation contracts, read `src/openorc/services/AGENTS.md`, `src/openorc/workers/AGENTS.md`, and the relevant runtime-adapter guide. Preserve the owning issue contracts and existing tests; do not infer current behavior from historical implementation stages.
- Cancellation ends OpenOrc orchestration without implicitly deleting or mutating GitHub issue/branch/commit/PR/CI artifacts.

## Security and quality baseline

- Never commit secrets or log sensitive values.
- Workspace isolation is a security boundary, not merely billing scope.
- Raw OpenOrc-owned secrets do not belong in ordinary application tables.
- Fail closed at authorization and workflow-authority boundaries.
- New behavior ships with appropriate automated tests in the same change.
- Bug fixes ship with regression coverage.
- Ordinary tests should be deterministic and should not require live external infrastructure.

## Repository workflow

During initial repository bootstrap, direct administrative writes to `main` may occur before governance is enabled. After bootstrap governance is configured, normal implementation work must use task branches and pull requests to protected `main`.

Do not assume merge-commit, squash, rebase-merge, or branch-update policy from another repository. Follow the actual GitHub settings documented in `.github/AGENTS.md` once established. Agents do not merge implementation PRs unless repository policy is explicitly changed.

## Context perimeter map

Read the nearest relevant guide before editing, and read all relevant guides for cross-boundary work:

- `.github/AGENTS.md`
- `apps/app/AGENTS.md`
- `src/openorc/AGENTS.md`
- `src/openorc/protocol/AGENTS.md`
- `src/openorc/domain/AGENTS.md`
- `src/openorc/services/AGENTS.md`
- `src/openorc/api/AGENTS.md`
- `src/openorc/workers/AGENTS.md`
- `src/openorc/notifications/AGENTS.md`
- `src/openorc/adapters/AGENTS.md`
- `src/openorc/adapters/agent_runtime/AGENTS.md`
- `src/openorc/adapters/github/AGENTS.md`
- `src/openorc/adapters/cline/AGENTS.md`
- `src/openorc/adapters/supabase/AGENTS.md`
- `src/openorc/persistence/AGENTS.md`
- `packages/cline-sdk-bridge/AGENTS.md`
- `supabase/AGENTS.md`
- `tests/AGENTS.md`

Keep this root file as the concise repository entry vector: enduring cross-cutting rules only. Local implementation rules belong in the nearest relevant `AGENTS.md`; task-specific scope and implementation history belong in GitHub issues/PRs; explanatory detail belongs in README/docs. Update or replace obsolete guidance when a contract changes; do not append issue-by-issue implementation diaries or superseded migration-stage alternatives.
