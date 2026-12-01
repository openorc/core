# Cline SDK Bridge Agent Context

## Boundary

This package is a thin Node/TypeScript language-compatibility shim:

```text
Python ClineAdapter
→ internal backend contract
→ long-lived local Node subprocess
→ JSON-RPC 2.0 over stdin/stdout
→ official @cline/sdk / ClineCore
→ remote Cline Hub
```

The qualified managed path attaches in ClineCore remote mode to the same persistent CLI-owned Hub used by the native Cline Box dashboard.

## Documentation-first rule

Before changing SDK integration code, read the current official Cline SDK documentation relevant to the operation. Start with:

- https://docs.cline.bot/sdk/overview
- https://docs.cline.bot/sdk/clinecore
- https://docs.cline.bot/sdk/architecture/overview
- https://docs.cline.bot/sdk/reference/cline-core
- https://docs.cline.bot/sdk/reference/gateway
- https://docs.cline.bot/sdk/reference/events
- https://docs.cline.bot/sdk/reference/types
- https://docs.cline.bot/sdk/events
- https://docs.cline.bot/sdk/tools
- https://docs.cline.bot/sdk/plugins
- https://docs.cline.bot/sdk/guides/permission-handling
- https://docs.cline.bot/sdk/guides/going-to-production

Documentation defines the candidate public contract. Source inspection/live probes are for pinned-version or remote-Hub qualification, not API discovery.

## Package policy

- Prefer `@cline/sdk` / `ClineCore` for session lifecycle, persistence, messages, events, usage, and controls.
- Do not add an `@cline/llms` or other provider/model catalog client dependency. OpenOrc passes opaque configured provider/model identifiers through the SDK surface.
- The neutral reasoning-effort preference (issue #435) is carried verbatim as an optional `reasoning_effort` wire field and expanded into the pinned SDK's native optional `thinking`/`reasoningEffort` config fields only in `sdk-client.ts`, at the actual `start`/`session.resume` call boundaries: unset omits both native fields, neutral `none` is `thinking: false` with `reasoningEffort` omitted, and any other level is `thinking: true` plus `reasoningEffort: <level>`. The expansion is best-effort — Cline interprets the requested effort with its own model-specific capability and normalization rules; no model compatibility matrix, catalog, or inference-depth guarantee is invented here, and native rejections follow the existing failure handling.
- The one qualified discovery seam (issue #409): the session-independent public Hub commands `providers.list` (ordinary default payload) and `providers.models.list({providerId})` (ordinary defaults; no `includeCloudModels` forced refresh) are invoked through the officially exported `NodeHubClient` like every other hub command, and the replies are projected in Node to the typed allowlisted provider/model facts (`id`, `name`, `enabled`, `configured`, model count; the model's optional declared facts) before anything reaches Python. The native reply's secret-bearing fields (`apiKey`, `configValues`, `configFields`, `auth`, `baseUrl`, `settingsPath`) and the embedded `modelList` are dropped in the projection and never forwarded, logged, or diagnosed; a malformed or unattributable reply fails as an unavailable observation, never a fabricated empty answer. No independent catalog, no caching, no `@cline/llms` substitution, and no inference-readiness claim exists here.
- Do not drop to `@cline/agents` / `AgentRuntime` merely because a lower-level method exists.
- Do not import private Cline packages, private Hub protocol, or private on-disk configuration as product contracts.

## Verified native fixtures and contract checks (issue #443)

- Representative native fixtures for the pinned SDK contract live in
  `tests/contract/native-fixtures.ts`, typed directly against the installed
  `@cline/sdk` public declarations — real `ClineCore` method return signatures
  and the SDK's exported types, never handwritten mirror types. They cover the
  fields and variants the bridge and the Python adapter consume: conversation
  messages, send results (including the pinned `aborted` interruption variant),
  start results, session records, usage summaries, agent usage events, and the
  typed discovery replies.
- `tests/contract/contract.test.ts` keeps the committed JSON export
  (`tests/contract/native-fixtures.json`) byte-for-byte in sync with the typed
  fixtures and carries representative negative cases (`@ts-expect-error`) that
  fail the typecheck when a fixture would silently pass under an incompatible
  contract change. `npm run typecheck` and `npm test` (both run in CI) enforce
  this; regenerate the export deliberately with `npm test -- -u`.
- `tsconfig.contract.json` is a bundler-resolution type-check island for
  `tests/contract/**`: the pinned 0.2.1 declaration files use extensionless
  relative imports, which fail under the repository's strict NodeNext settings
  and silently collapse the whole SDK type surface to `any` (hidden by
  `skipLibCheck`), so the island is where the real declaration checking
  happens. The `@cline/sdk-internal/*` path mapping reads the pinned
  `@cline/shared` declaration files directly because the pinned
  `@cline/shared` index does not re-export the Agent* family (`AgentResult`,
  `AgentEvent`) that `@cline/core`'s own index re-exports brokenly — a
  documented packaging workaround, never a handwritten mirror.
- `tests/helpers/native-fixtures-json.ts` is the bridge-side JSON loader;
  `tests/fakes/native_cline_fixtures.py` (in the repository test suite) is the
  Python-side consumer. When adding a fixture family, extend the typed island
  first, regenerate the export, then update the consumers.
- Opaque surfaces without public types (`run.enqueue`/`run.list`/
  `session.resume` replies, Hub event envelope payloads) deliberately have no
  typed fixture: their shapes stay grounded in pinned-source and qualification
  evidence (`QUALIFICATION-0-2-1.md`, the adapter qualification record, and the
  recorded live probes). Discovery fixtures use the declared
  `ProviderAuthInfo`/`ProviderModel` vocabulary — the typed check rejects
  promotional or invented shapes.

## It may own

Official SDK invocation, request/reply correlation, plain-JSON translation, SDK connection lifecycle, public session/message/history reads, asynchronous ClineCore event forwarding, usage/runtime-state forwarding, and the SDK control/reconstruction calls required by the backend contract. For issue #321 it also owns official public Hub command invocation and Hub event envelope observation through the officially exported `NodeHubClient` for nonblocking `run.enqueue` admission, status-only `run.list` reads, and envelope forwarding — reusing the admitted endpoint, authentication, and exact session identity, never constructing a delivery mode into a hub command payload, and never treating a client-side dispatch timeout (`hub_command_timeout`) or a Hub transport failure as a refusal (both are uncertain outcomes that never authorize a resend). For issue #409 it also owns the session-independent discovery reads `providers.list` and `providers.models.list` through the same public `NodeHubClient` surface with the Node-side allowlisted projection described under Package policy.

## It must never own

Tasks, PlanRevisions, ReviewLoops, OwnerGates, Executions, OpenOrc retry/idempotency policy, formal OpenOrc response validation, GitHub operations, authorization, durable OpenOrc state, workflow transitions, an independent network service endpoint, deployment/scaling identity, provider credentials, Cline plugins/MCP/skills/tools/sub-agent configuration, or a second permission system.

## Process and version rules

- Python starts/lifecycle-manages the bridge locally; it is not a separately deployed service.
- Bridge failure/restart never implies replacement of the external Task session.
- Keep the bridge replaceable by a future native Python SDK implementation without changes above the backend boundary.
- Pin the supported `@cline/sdk` version selected by the Phase 2D baseline; compatibility is qualified against the corresponding supported CLI/core/SDK baseline.
- Consequential-dispatch discipline (issue #407): every effectful Hub command this bridge issues (`run.enqueue` admission and the native `session.resume` reconstruction, issue #408) passes the documented public `retryAfterDispatch: false` per-command option applied authoritatively at the real SDK call site, so no remote configuration can re-enable post-dispatch retransmission; read-only queries (`run.list`, the post-resume pending-prompts wiring consultation) keep the SDK default. Effectful `ClineCore` operations expose no supported suppression at their public surface; never add private frame handling, blind replay, or a second retry layer to compensate — record the evidence and follow the Level 1/2/3 operational path instead.
- Do not register interactive approval/question executors or turn Cline-native tool approvals into an OpenOrc bridge protocol. Contract tests cover only OpenOrc-owned bridge behavior such as request/reply correlation, translation/event forwarding, and restart behavior; do not recreate Cline's SDK test suite.
