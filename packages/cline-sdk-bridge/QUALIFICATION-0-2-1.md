# SDK2a qualification — `@cline/sdk` 0.2.1 bridge (core issue #407)

Status: **qualified** for the SDK2a scope — the deliberate 0.2.1 checkout is
the supported bridge baseline, safe for consequential dispatch and remote
attachment. Adapter-level (ClineAdapter/projection) qualification is NOT
included here and remains owned by #413. Evidence recorded 2026-11-27.

Parent: #404 (Phase 2 Cline upgrade). Baseline pairing evidence:
[SDK1](https://github.com/openorc/cloud/blob/main/deployment/cline/research/sdk1-clinebox-3-0-75.md)
(openorc/cloud#57). Targeted live qualification ran on the existing isolated
SDK1 reference ClineBox (`openorc-cline-runtime-51c919e6`, Droplet 623822957,
CLI 3.0.75 / core 0.2.1, account auth persisted from SDK1) through the
operator SSH loopback forward. No Hub restart, no machine-global change, no
provider secret injection, no paid inference; the verified free pair
(`cline` / `cline-free/nemotron-3.5-super-vl`) carried the only inference.
Disposable probe sessions only; the box finished with zero active runs
(read-back: 5 runs total, all `completed`). The probe tool is committed at
`tools/sdk2a-live-probe.mjs` (sanitized JSON phases; the Hub credential never
left the mode-600 ephemeral file, deleted after use).

## Static findings (pinned-package source/declaration analysis)

1. **Public suppression option**: 0.2.1 `NodeHubClient.command(command,
   payload, sessionId, options?: HubCommandOptions)` adds
   `retryAfterDispatch?: boolean` ("Whether transport recovery may resend a
   request after dispatch"). Without it, the client's retry loop performs one
   transport-recovery resend after dispatch.
2. **Recovery gating**: the resend only happens when
   `recoverLocalHubTransport` succeeds, which requires (a) the current URL to
   be in the remembered local-Hub URL set (`rememberRecoverableLocalHubUrl`)
   and (b) the failure to be a `HubTransportError` — command timeouts
   (`hub_command_timeout`) never trigger it. Every `remember…` call site
   lives in local-Hub adoption/daemon machinery (ensure/discovery/daemon
   startup); remote-mode construction never registers the endpoint.
3. **Runtime-host sharing**: the `ClineCore` remote runtime host issues
   `session.create`, `run.start`, `run.abort`, and `session.detach` through
   the same internal client `command()` mechanism (identical retry loop).
   Its SDK-internal `session.create` deadlock retry additionally requires a
   `hub_command_timeout` for `session.create` plus the remembered-URL check.
   **No suppression option exists at the `ClineCore.start/send/stop/abort`
   public surface** (only `session.mcp_apps.call_tool` is internally
   suppressed).
4. **Unchanged classification contracts**: `HubTransportErrorCode` union
   (`hub_connect_timeout` / `hub_connect_failed` / `hub_connection_closed` /
   `hub_connection_not_open`), `hub_command_timeout`, and the
   `SessionNotFoundError` `session_not_found` shape are unchanged from
   0.0.90. `CoreRuntimeFeatures` still requires
   `enableSpawnAgent`/`enableAgentTeams` (the no-synthesis start cast
   remains). The root declaration still does not re-export
   `NodeHubClient`/`normalizeHubWebSocketUrl` through NodeNext (the
   boundary cast remains).

## Deterministic controlled-transport tests (real pinned client)

`tests/transport.test.ts` drives the **real** installed SDK 0.2.1 against a
local stub Hub over real WebSockets (no bridge wrapper, no fake client):

- With `retryAfterDispatch: false`, a consequential `run.enqueue` whose
  transport dies after dispatch is dispatched **exactly once** (stub Hub
  observes one command frame); the command rejects with the pinned transport
  error shape. The ack path still resolves the Hub reply payload.
- The **real `ClineCore` remote runtime path** (representative consequential
  operation `run.abort`, the shared command mechanism) behaves identically:
  exactly one dispatch, no retransmission, `hub_connection_closed` outcome.
- Read-only subscriptions reconnect to the same admitted endpoint
  (re-register + subscription re-issue) with no local-Hub repoint.

## Live evidence (observed behavior, sanitized probe transcript)

Probe run (committed tool, phases in order):

```json
{"phase":"attach","ok":true,"historyEntries":9}
{"phase":"quiescence","ok":true,"existingRuns":3}
{"phase":"allocate","ok":true,"session_allocated":true}
{"phase":"enqueue_ack","ok":true,"has_run_id":true,"has_accepted_at":true,"has_queue_position":true}
{"phase":"event_forwarding","hub_events":19,"hub_event_kinds":["agent.done","assistant.delta","assistant.finished","cloud.event","iteration.finished","reasoning.delta","reasoning.finished","run.completed","session.updated","usage.updated"],"session_events":24,"session_event_kinds":["agent_event","session_snapshot","status"],"run_statuses":["completed"],"window_timed_out":false}
{"phase":"allocate_fault_session","ok":true}
{"phase":"fault_dispatch","dispatched":true}
{"phase":"fault_transport_outcome","rejected":true,"code":"hub_connection_closed"}
{"phase":"fault_probe","rejected_code":"hub_connection_closed","session2_run_count":1}
{"phase":"cleanup","ok":true}
```

Observed conclusions:

- **Authenticated remote attachment** through the exact admitted endpoint,
  native current Hub credential, and the bridge's own production client
  factory (`dist/sdk-client.js`): `listHistory` and status-only `run.list`
  resolve over the SSH loopback forward.
- **Promptless allocation** (no inference) on the free pair succeeds through
  `ClineCore.start`; the bridge's `SdkStartInput` mapping is compatible.
- **`run.enqueue` acknowledgement** carries the qualified shape
  (`runId` non-empty string, safe-integer `acceptedAt`, non-negative
  safe-integer `queuePosition`) — the bridge's `verifyRunAdmission` contract
  is unchanged and every real admission verifies.
- **Native event/status forwarding**: hub event envelopes
  (`agent.done`, `assistant.delta`, `assistant.finished`, `cloud.event`,
  `iteration.finished`, `reasoning.delta`, `reasoning.finished`,
  `run.completed`, `session.updated`, `usage.updated`) and session events
  (`agent_event`, `session_snapshot`, `status`) forward through the
  subscription surfaces; the status-only `run.list` records carry
  `runId/sessionId/state/acceptedAt/startedAt` (state field, records stay
  opaque). A free-model run completed within the bounded window.
- **Disconnect-after-dispatch safety (live)**: a consequential `run.enqueue`
  dispatched through the probe's own ephemeral tunnel, destroyed immediately
  after dispatch: the command rejected with `hub_connection_closed`
  (closeCode 1006) and a fresh attachment observed **exactly one** run for
  the disposable session — no retransmission of the admitted command.

## Retained behavior and limitations (recorded, not worked around)

- `retryAfterDispatch: false` is applied authoritatively at the real
  `enqueue` call site. Effectful `ClineCore` operations (`start`/`send`/
  `stop`/`abort`) expose no suppression option; their guarantee rests on the
  never-remembered-endpoint gating plus the observed non-retransmission
  behavior above. Any future SDK change to that gating is a compatibility
  signal requiring re-qualification.
- The pinned client retry loops and the `reconnectSubscribedTransport` path
  consult the remembered-URL set for repointing; the bridge never registers
  its endpoint, so no local-Hub fallback/start is reachable.
- Probe sessions remain as disposable history records on the qualification
  Box (no active sessions/runs at the end); no Hub restart was performed.
- `hub_command_timeout` default for unaugmented commands is 8s (unchanged
  semantics: client-side dispatch timeout = uncertain outcome).

## Scope boundary

This leaf qualifies the bridge transport only. D7 Owner database-backed runs
remain SDK2c work (this change never provisions or executes `--testdb`);
Cloud runner defaults/overrides remain openorc/cloud#64; native
`session.resume` remains #408; adapter/session/usage/interrupt qualification
remains #413.

## Discovery seam evidence (issue #409)

Owner-relayed research on the qualified MicroCline v1.0.0-sdk-0.2.1 /
CLI 3.0.75 / Core+SDK 0.2.1 pairing through the public `NodeHubClient` via
a secure relay, recorded here sanitized (no real API key was injected; all
bridge tests use synthetic replies):

- Session-independent `providers.list` (ordinary default payload) returned
  327 providers (328 with the Cline Pass flag), 1.77 MB with the embedded
  `modelList`, 2.58 s first / 0.65 s warm. The pinned reply schema embeds
  every provider's full model list and carries plaintext `apiKey` and
  potentially secret `configValues` — hence the Node-side allowlisted
  projection (`id`/`name`/`enabled`/`configured`/model-count only) that
  never forwards those fields to Python.
- Provider-scoped `providers.models.list({providerId})` (ordinary defaults;
  no `includeCloudModels` forced refresh) returned 0–492 models in
  representative probes (~0.3–0.6 s, largest observed 87 KB). The reply
  carries the requested `providerId`, which the bridge validates verbatim
  before projecting.
- Native schemas have no pagination or search; native caching/external-feed
  paths exist and the cold-fetch path was not separately isolated —
  discovery results are the runtime's own current read, never an OpenOrc
  catalog cache, and no availability guarantee is claimed.
- Error shapes observed: an unknown provider and an unconfigured `openai`
  returned an empty success (projected honestly as `[]`); `ollama` returned
  a `provider_error` refusal (surfaced as the safe machine code and mapped
  to unavailable); an invalid payload returned `invalid_payload` (mapped to
  unavailable, never an empty answer).
- The `ProviderModel` DTO fields exposed by the projection (description,
  context window, attachment/vision/reasoning support, operation, operation
  modes, input/output modalities) are supported by the pinned declarations
  and the live evidence; no pricing, cache pricing, or reasoning options are
  exposed. Discovery/configuration does not imply actual inference
  usability (see the SDK1 evidence link above); no hardcoded free model and
  no test inference exist in the product code.

## Dormant-client re-establishment evidence (issue #495)

Status: **qualified** for the cached-hub-client subscribe path. Evidence
recorded 2026-12-13 against the pinned 0.2.1 installed package (static
bundle analysis plus the committed controlled-transport regression).

Static findings (pinned-bundle source analysis):

1. `NodeHubClient.subscribe` registers only a local listener. Subscription
   frames are sent solely by `adjustSubscriptionCount` while the socket is
   open (`readyState === 1`); while disconnected the count is only recorded.
2. The reconnect machinery (`reconnectSubscribedTransport` / the socket
   close handler / `connect()`'s own failure path) schedules a reconnect
   only when `hasActiveSubscriptions()` is true. A socket closed with zero
   active subscriptions schedules no reconnect — the cached attach promise
   in the bridge adapter outlives the connection and later subscribes on
   that dormant client would silently register a local listener with no
   wire registration (the Phase 3L production defect).
3. `isConnected()` is a documented public member: true only with an open
   socket AND a completed `client.register` (`registered`).
4. `connect()` is a documented public member and the same re-establishment
   seam every hub `command()` already uses (`commandOnce` calls
   `connect()` first — which is why commands survive dormancy while the
   subscribe path did not). On a dormant client it opens a fresh socket,
   re-registers, re-issues `stream.subscribe` frames for every retained
   subscription key, and resets the reconnect attempt counter. Concurrent
   callers coalesce on one in-flight attempt (`connectPromise`), and a
   failed attempt clears that promise so a later call retries. A failed
   connect rejects with the pinned `HubTransportError` codes
   (`hub_connect_timeout` / `hub_connect_failed` / `hub_connection_closed` /
   `hub_connection_not_open`) — classified by the existing bridge boundary
   discipline for `subscribe_hub`.

Controlled-transport regression (real pinned client, real stub Hub,
`tests/transport.test.ts` "dormant hub-client re-establishment before
subscription (issue #495)"):

- A last-subscription release followed by a transport loss with zero active
  subscriptions produces no reconnect (observed over a window beyond the
  pinned backoff base): the dormant state is reproduced, not assumed.
- The production adapter's `subscribeHub` then re-establishes the cached
  client before registering: the stub Hub observes a fresh
  `client.register` and a real one-way `stream.subscribe` frame on the
  wire, and an attributable event envelope is delivered through the new
  subscription — not merely an assertion that `connect()` was called.
- A representative connection failure (endpoint closed) refuses the
  registration with a typed `hub_*` transport rejection and leaves no
  subscription frame on the wire.
- Concurrent subscriptions on a dormant client coalesce into exactly one
  new registration with one subscription frame each.
- The bridge wire boundary classifies a positively identified native
  refusal through the guarded `subscribe_hub` path (safe machine code
  preserved in `error.data`), distinct from the generic unclassified
  fallback (bridge.ts now wraps the subscription path in
  `guarded("subscribe_hub", …)`).

Retained limitations (recorded, not worked around; issue #495 scope):

- Disconnect-after-subscribe delivery still relies on the SDK's own
  subscribed-transport reconnect (`reconnectSubscribedTransport`, gated on
  active subscriptions — now positive for a registered subscription); any
  subsequent zero-active-subscription dormancy is corrected at the next
  registration, not eagerly.
- Initial-cursor gap: events emitted before a subscription's
  `stream.subscribe` frame is issued are not replayed from the Hub's
  durable log for that registration (the pinned client replays only its
  own `lastEventSequenceByKey` cursor on reconnect). No general replay or
  watchdog machinery is added in this leaf.
- The local subscription handle is never treated as a Hub-side registration
  acknowledgement; positive observation remains owned by the admitted
  receipt/observation discipline above the bridge.
- Stranded Task recovery and operational diagnostics remain separate
  concerns; this fix alone does not settle already-lost outcomes.
