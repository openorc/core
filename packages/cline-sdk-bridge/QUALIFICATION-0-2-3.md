# SDK 0.2.3 qualification — `@cline/sdk` 0.2.3 bridge (core issue #557)

Status: **qualified at the bridge scope (deterministic + live)**. The
deliberate 0.2.3 checkout is the supported bridge baseline for the
coordinated runtime trio **CLI 3.0.77 / `@cline/core` 0.2.3 / `@cline/sdk`
0.2.3**. The live D7 half was satisfied by the Owner-executed run recorded
below (8/8 scenarios passed). No production release or tag of the new Core
baseline is authorized before the explicit Owner residual-risk disposition
of the retained upstream dependency audit findings. Adapter-level surfaces
are carried by the identical public declarations (below); no adapter source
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

## Live D7 evidence (Owner-executed, 2026-12-21)

Owner-executed `./do-microcline.sh --test` against the retained isolated
MicroCline 1.2.0 candidate (workspace `1cce7997-da1d-48a8-9973-2c4094d3a20f`,
staged digest `sha256:88b710c1…41cb3d`) from the exact built candidate Core
checkout at this branch's qualification head. Result: **8 passed, 0 failed,
exit 0**; the `devserver.sh --testdb` ephemeral Supabase stack was destroyed
on exit. The runner proved the candidate's observed runtime versions before
attesting; the recorded attestation is the live-observed trio. Evidence
summary verbatim (safe identifiers only; the test-scoped durable rows were
removed through the Auth-root cascade at teardown):

```json
{
  "attested_versions": "cline@3.0.77 core@0.2.3 sdk@0.2.3",
  "connection_id": "441fffe9-4102-461f-a3d8-d915b554df7d",
  "fixture_pr_head": "68e687819885776b29ed0c035dc43d63c69899fe",
  "fixture_pr_number": 2,
  "fixture_repository": "openorc/d7-test-fixture",
  "producer_session_id": "1797824291227_s1ipi",
  "reviewer_session_id": "1797824295295_qreaz",
  "scenarios": {
    "A attachment/initialization/binding": "EXECUTED: fresh Producer (ACT at admitted base) and fresh Reviewer (PLAN at the neutral directory) established READY through the production attachment path; distinct external session IDs; bound reattachment reconciled and continued without reinitialization",
    "B producer workspace lifecycle": "EXECUTED: PREPARE/PLAN/IMPLEMENT realized through the production path; checkout verification: OPERATOR-CHECKED; the originally pinned base survived a test-scoped Connection configuration edit (restored)",
    "C reviewer exact-subject review": "EXECUTED: typed review_result released through the exact-subject formal path (outcome ACCEPTED); subject head 68e687819885776b29ed0c035dc43d63c69899fe unchanged after the review turn",
    "D1 adapter-local uncertain-send guard": "EXECUTED: a real transport interruption latched the send-kind uncertain effect; same-ID reconstruction was refused and the settlement attestation gate held on the same adapter instance (no settlement was fabricated)",
    "D2 cross-attachment continuity": "EXECUTED: a fresh BOUND attachment (new adapter, no local guards) reconciled the exact session through public reads and continued it without reinitialization; the empty local guard set is recorded as NOT settlement evidence for the interrupted send",
    "D2 reconciliation observation": "OBSERVED: continuity=accessible; transcript_count=28; beyond_checkpoint=4",
    "D3 credential rotation": "EXECUTED: current Hub credential refreshed through the trusted Vault rotation service",
    "D3 hub-restart recovery": "EXECUTED: current-credential reattachment, transcript survival (pre 30 / post 30 messages), surviving conversation identity preserved=True (prefix projection count 30), native same-ID recover_session with a post-recovery continuation turn, effective ACT construction at the checkout verified Box-side (scratch directory created=OPERATOR-CHECKED), aggregate usage pre [aggregate=cost_nonzero root=cost_nonzero] / post [aggregate=cost_nonzero root=cost_nonzero] (honest per-scope observation; a reset or absence is recorded as such, never as spend or loss)",
    "E observational activity/usage": "EXECUTED: session-scoped typed observations observed (kinds: ['commentary', 'iteration_ended', 'iteration_started', 'runtime_status', 'thinking_ended', 'thinking_started', 'tool_completed', 'tool_progress', 'tool_started', 'turn_finished', 'usage_observed']); usage scopes optional and content-safe; prompt material absent from non-commentary projections",
    "cleanup": "EXECUTED: CLEANUP_WORKSPACE realized through the production path; checkout removal: OPERATOR-CHECKED; original base intact: OPERATOR-CHECKED; the prepared fixture PR stays untouched",
    "state": "CLEANED: test-scoped durable rows removed through the Auth-root cascade"
  },
  "suite": "D7 live Cline runtime validation (issue #149)",
  "task_id": "f0d60e70-711e-4dbc-804c-9d2682e960fa",
  "workspace_id": "757ff346-e2c1-411b-952e-8447bd270389"
}
```

Interpretation: every scenario is EXECUTED (the single OBSERVED line is the
bounded D2 reconciliation observation the suite records as such — honest
observation, not a gap); nothing failed or was skipped, so no scope
exception exists. D3 could not pass vacuously: the runner's controlled
restart hook executed, with the post-restart credential refresh through the
tested Vault rotation path. The exact-subject review ran against the public
`openorc/d7-test-fixture` PR #2 head `68e6878…`, which remained unchanged
after the turn.

## Remaining Owner steps

1. DONE (2026-12-21): the Owner ran the maintained D7 suite from the exact
   built candidate Core checkout against the isolated MicroCline 1.2.0
   candidate with the live-observed attestation
   `cline@3.0.77 core@0.2.3 sdk@0.2.3` and the explicit role pair
   `openrouter` / `z-ai/glm-5.3-flash` for both roles; 8/8 scenarios passed
   (recorded above). The fixture PR stays deliberately unmerged for future
   runs.
2. Explicit residual-risk disposition of the retained upstream dependency
   audit findings above — the only remaining Owner step before any
   production release/tag of the new Core baseline. (Cloud-side catalog
   entry and promotion of the already-qualified MicroCline candidate belong
   to the consuming deployment and are outside this Core leaf.)

Failed or skipped required scenarios do not prove compatibility. The
retired 0.2.1 evidence ([QUALIFICATION-0-2-1.md](QUALIFICATION-0-2-1.md),
adapter SDK2c and SDK3 native-resume records) remains intact and
distinguishable from this record's deterministic results and the pending
live results.
