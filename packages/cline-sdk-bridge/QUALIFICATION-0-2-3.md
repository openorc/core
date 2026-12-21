# SDK 0.2.3 qualification — `@cline/sdk` 0.2.3 bridge (core issue #557)

Status: **deterministically qualified** at the bridge scope. The deliberate
0.2.3 checkout is the supported bridge baseline for the coordinated runtime
trio **CLI 3.0.77 / `@cline/core` 0.2.3 / `@cline/sdk` 0.2.3**. Live D7
acceptance is **pending Owner execution** against the isolated ready
MicroCline 1.2.0 candidate (see "Remaining Owner steps"); no production
release or tag of the new Core baseline is authorized before that acceptance
and the explicit residual-risk disposition. Adapter-level surfaces are
carried by the identical public declarations (below); no adapter source
change was required. Evidence recorded 2026-12-21 against base `main`
`d3babd3`. The D7 fixture subject lives in the public
`openorc/d7-test-fixture` repository (deliberately unmerged PR #2,
single changed file `fixture/d7-review-subject.md`), permanently
separated from the private E2E fixture `openorc/runtime-test-fixture`
by Owner decision during this leaf (test-only commit on this branch).

## Package pins and provenance

- `packages/cline-sdk-bridge/package.json`: exact `@cline/sdk` `0.2.3`
  (previously `0.2.1`). No other direct dependency changed; no overrides, no
  `npm audit fix --force`, no fork packages.
- Resolved tree: `@cline/sdk@0.2.3` → `@cline/core@0.2.3` (same-pairing
  dependency), locked in the committed `package-lock.json` with the
  repository-pinned Node 24 / npm 11.19.0 toolchain.
- Provenance: both published packages carry registry signatures and SLSA v1
  provenance attestations (`dist.attestations`, `dist.signatures` verified
  from the registry at qualification time).

## Static findings (0.2.1 → 0.2.3 pinned-package diff)

1. **Every bridge-consumed public declaration is byte-identical.** Only 11
   `.d.ts` files differ across `@cline/core` 0.2.1 → 0.2.3, all unrelated to
   the consumed surface: additive local-models exports, telemetry
   git-snapshot capture removal, skill-root formatting, connectors feature
   flags, and zod generic-shape churn. `dist/hub/client/index.d.ts` (the
   `NodeHubClient` declaration) is byte-identical.
2. **`CoreRuntimeFeatures` still requires `enableSpawnAgent`/`enableAgentTeams`**
   (types/config.d.ts unchanged): the no-synthesis `start` boundary cast
   remains necessary and correct.
3. **The root declaration still does not re-export
   `NodeHubClient`/`normalizeHubWebSocketUrl`** through this package's
   NodeNext resolution: the documented boundary cast remains necessary.
4. **Consequential-dispatch contract unchanged**: the `command()` recovery
   loop is byte-identical — a single recovery attempt, skipped when
   `retryAfterDispatch === false` after dispatch, gated on
   `recoverLocalHubTransport` (which still requires a remembered local-Hub
   URL that remote-mode construction never registers).
5. **Subscription/re-establishment contract unchanged (#495)**:
   `subscribe`/`adjustSubscriptionCount`/`isConnected` semantics are
   byte-identical; dormant-client re-establishment before subscription
   remains required and is covered by the unchanged controlled-transport
   tests.
6. **`session.resume` contract unchanged**: refusal codes
   (`session_already_exists`, `session_not_found`,
   `session_messages_not_found`, `unsupported_command`) and the identity
   reply shapes (`payload.snapshot.sessionId` / `payload.session.sessionId`)
   are marker-identical in `hub/index.js`.
7. **Additive, unconsumed surface**: a new optional
   `thinkingBudgetTokens` config field and the local-models exports; no
   bridge or adapter action (the neutral reasoning-effort expansion maps
   only `thinking`/`reasoningEffort`, unchanged optional fields).
8. Upstream changes concentrate in unrelated areas (OAuth/WorkOS auth,
   telemetry capture removal, skill formatting, connectors flags, team
   runtime, MCP settings locking, checkpoint/compaction).
</arg_value><arg_key>old_text</arg_key>nil
## Transitive dependency changes (expected from the SDK upgrade)

- Sibling packages re-resolve to their coordinated versions
  (`@cline/agents`/`@cline/llms`/`@cline/shared` 0.2.3).
- One new dependency, `ollama` 0.6.4, backing the new local-models feature
  (unconsumed by the bridge).
- Removals: the `@langfuse/*` telemetry family and `dify-ai-provider`
  (which carried a vulnerable nested `zod` 3.x).
- Within-range re-resolution of `@cline/core`'s provider/transport tree
  (ai-sdk, aws-sdk, sap-ai-sdk, otel, and related packages).

## Audit results and residual risk

Dependencies-only `npm audit` comparison of the selected trees:

- 0.2.1 baseline: 27 findings (4 low / 11 moderate / 8 high / 4 critical).
- 0.2.3 tree: 16 findings (0 low / 10 moderate / 2 high / 4 critical).

The upgrade **reduces** the audit surface (the removed `dify-ai-provider`
nested `zod` and the updated `cross-spawn` account for the drop). No newly
identified exposure was introduced. The residual findings belong to the
retained upstream Cline dependency baseline and require the explicit Owner
risk disposition before any production release adoption.

## Deterministic evidence

- `npm run build` and `npm run typecheck` (both `tsconfig.json` and the
  `tsconfig.contract.json` typecheck island, including negative type
  assertions) clean against the real installed 0.2.3 declarations.
- `npm test`: 12 files / 92 tests green, including the real-installed-SDK
  controlled-transport suite (`tests/transport.test.ts`: exactly-once
  consequential `run.enqueue` with `retryAfterDispatch: false`, read-only
  subscription reconnect, #495 dormant-client re-establishment), the
  call-site option tests, and the typed contract fixture sync — the
  committed `native-fixtures.json` export required **no regeneration**
  (no public shape changed).
- Python bridge-process seam: `tests/test_adapters_cline_bridge_process.py`
  45 passed (`OPENORC_BRIDGE_SEAM_REQUIRED=1`).
- Repository checks: `ruff check` clean, `ruff format --check` clean,
  `pyright` clean; full deterministic pytest suite recorded on the PR.

## Changed/unchanged assumptions

Unchanged (verified): attachment/identity, construction mapping, dispatch
and control semantics, resume identity verification, discovery replies,
event/status shapes, usage projection inputs, transport failure
classification inputs, and every documented cast's justification. Changed:
only the package pin and the transitive lockfile resolution described above.

## Remaining Owner steps

1. Run the maintained D7 suite from the exact built candidate Core checkout
   against the isolated, ready MicroCline 1.2.0 candidate runtime
   (CLI 3.0.77 / core 0.2.3 / sdk 0.2.3, digest-qualified in the Cloud
   qualification catalog) with the verified attestation
   `cline@3.0.77 core@0.2.3 sdk@0.2.3` and the explicit role pair
   `openrouter` / `z-ai/glm-5.3-flash` for both Producer and Reviewer;
   scenarios A, B, C, D1/D2, E, D3 and cleanup, with the fixture PR and
   real Box-check contract preserved. Record the `D7 LIVE EVIDENCE SUMMARY`
   on the PR.
2. Explicit residual-risk disposition of the retained upstream dependency
   audit findings above before any production release/tag of the new Core
   baseline.

Failed or skipped required scenarios do not prove compatibility. The
retired 0.2.1 evidence ([QUALIFICATION-0-2-1.md](QUALIFICATION-0-2-1.md),
adapter SDK2c and SDK3 native-resume records) remains intact and
distinguishable from this record's deterministic results and the pending
live results.
