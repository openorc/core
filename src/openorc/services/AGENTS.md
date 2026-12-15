# Application Services Agent Context

## Boundary and transaction discipline

Services own deterministic use-case orchestration: authorization, currentness, domain/persistence composition, adapter invocation, effect classification and workflow consequences. Reuse focused services; no parallel workflow engines or transport-specific business logic.

- Validate command shape before authorization, effects or telemetry. Expected errors use safe typed ApplicationError fields.
- Use `composed_transaction(pool)` for atomic DB-only compositions; nested repositories use savepoints. Short transactions, never across external I/O. Re-prove exact durable subjects after external reads/effects.
- Public Workspace resolvers prove authenticated Profile ownership themselves. Apply account-operational barrier before Owner mutations; uniform NotFoundError for foreign/missing subjects where needed. Stored Owner identity is not caller authorization.
- Re-prove state token, exact PlanRevision/gate/PR-head/request/binding and effect identity for delayed work; stale authority cannot apply to newer subjects. Classify conditional rejection from locked facts or fail closed.
- Focused Task mutations, no generic patch; return current post-write token. Workspace configuration is row-locked; same-value writes are no-ops. Canonical writes and required WorkflowEvents commit together; no events for failed/stale/no-op mutations. Keep actor truthful and context safe.

## Shared operational failure disposition

- Level 1 owns one authorized logical attempt, exact durable claim/effect evidence and ordinary success. Semantic/stale refusals are not automatically operational failures.
- Level 2 (`task_workflow_operation_coordinator`, `task_operational_failure_triage`) carries the original attempt and currentness. Triage alone authorizes bounded positively safe transient-network retries as distinct durable attempts or escalates. Submit authorized retries post-commit via the shared submission seam; refused/uncertain submission does not replenish/revoke authorization. Startup recovery reuses it.
- Level 3 (`task_level3_blocking_catalog`, `task_exceptional_blocking`) selects and atomically installs the applicable Type A case or Type B BLOCK_RESOLUTION fallback, block, gate, BLOCKED transition and audit. Callers supply evidence, not gate choices. Abort and cost controls enter directly. PR authority mismatch uses Type B; no legacy retry gate.
- Do not strand current authorized operations on operational failure. If required facts prevent reservation, positively attributed pre-reservation read failures use guarded direct Level 3 disposition: re-prove exact unadvanced/unreserved subject under lock. Stale, foreign, duplicate or already-settled operations cannot block healthy work. Inspect domain failure vocabulary and coordinator family/currentness checks; worker kind is not enrollment.
- Preserve truthful known failure/non-delivery versus uncertainty. After consumed authority or settled work, a failed handoff/reconciliation needs the applicable guarded disposition, never a fabricated failed successful attempt, fresh authority or blind resend. Reuse existing family seams, not new retry/recovery policy.

## Admission and session identity

- Owner Start queues and freezes verified requirements fingerprint and authorized budget atomically. Shared `task_start.reevaluate_queued_tasks` admits durable role reservations and transitions to PLANNING, bounded FIFO with feasible followers; hierarchy is not admission authority.
- Serialize Connection capacity; two roles on one Connection require two slots. Structural insufficiency is configuration error. Arrange capacity wake post-commit; wake grants no authority.
- Establish only admitted Task/role/Connection. Routing edits do not migrate Tasks. READY idempotent; LOST/ENDED never replaced. CONNECTING holds provisional identities on receipt until validated session_ready commits coherent readiness. Known creation with uncertain persistence requires reconciliation, not another session.
- Derive construction/checkout context from authorized durable facts. Same-ID reconstruction may re-resolve role config, not switch Connection or infer checkout authority from prose. Preparation and cleanup are distinct exact-checkout controls.

## Detached effects and completion

- Shared services dispatch detached turns in both modes. Reserve exact claim/receipt (or applicable Execution claim) before external effects; when required facts are available, commit before fallible attachment, then re-prove reserved subject before registration/admission. Known or uncertain attachment means proven turn non-delivery before admission, account the claim/receipt truthfully and route typed failure. Only uncertain admission stays conservatively claimed.
- Require positive exact-session observation registration, admit once, attach acknowledgement, consume attributable staged completion. Never resend on uncertainty.
- `task_detached_turn_correlation` owns exact session/run attribution, stale/contradicted evidence and receipt settlement routing. Native IDs/status are evidence. Distinguish current positively attributed stop episode from unexpected interruption; historical intent cannot suppress failure. Preserve interrupted-turn evidence and original claim accounting (including Resume); discussion, cleanup and initialization retain their own quiet settlement rules.
- `task_detached_turn_observation` is serving-process neutral registry/lifecycle/attachment host; integrations injected at composition roots. No native SDK vocabulary in policy.
- Owning services re-prove current subject and atomically settle validated outcomes with receipt and canonical effects. Moved-on outcomes cannot advance. Missing/ambiguous/contradictory evidence never fabricates success or non-delivery.
- Use one `task_completion_handoff.DetachedTurnCompletionHandoff` after commit, including early completion consumed at ack. Derive continuation from committed state. Only PR_COMPOSE carries validated title/body in memory to bounded publication; do not persist or replay it.
- Presentation interest re-proves authorization and unchanged binding before access/delivery; bounded neutral handles, idempotent release. Yields to mandatory observation; no epoch renewal, cost policy or workflow authority.
- Cost eligibility requires exact outstanding autonomous receipt, positively attributed start and epoch re-proved under lock. Ineligible usage only checkpoints. Use existing cost driver/accounting; terminal checkpoints best-effort after settlement before release, never enforcement or prerequisite.
- Status reconciliation preserves uncertainty and attributable durable results; no second observer, watchdog or generic ledger. Offline stranded-initialization repair is operator-only under exclusive conditions (see `docs/maintenance-stranded-initialization-recovery.md`); no invented readiness or special Cancel authorization.

## Review and GitHub authority

- Review binds immutable exact plan or canonical PR/head and existing Reviewer session. Only validated review_result decides. Budget counts autonomous revisions/remediations; exhaustion opens REVIEW_RESOLUTION with sticky mediated mode. Append decisions.
- Implementation authorization binds exact cleared plan; implementation_result is semantic completion, not head proof. PR_AUTHORIZATION binds reconciled exact committed head. Producer composes pr_result; OpenOrc publishes.
- Bind branch after authoritative observation, exclusive for current Tasks, never silently rebound. Preserve canonical PR identity; changed head invalidates acceptance, base-only movement does not.
- PR creation is one attempt under exact authorization and head preflight. Persist known creation, reconcile actual identity/head; uncertainty never authorizes another create. Account publication phase/effect evidence on failures after settled composition; unresolved external effects veto Cancel. Merge uses expected accepted head; only confirmed merge completes Task. Definitive refusal settlement still requires authoritative reconciliation; read failure uses guarded unconfirmed-merge fallback, never another gate or resend.
- Owner-accountable writes use exact Profile's active GitHub App user authorization after account/ownership/subject checks; no installation/PAT/other-human fallback. Refresh guarded by durable generation.
- Discussion only at current REVIEW_RESOLUTION, IMPLEMENTATION_AUTHORIZATION or MERGE_DECISION with exact subject and READY Reviewer. Reserve gate-bound receipt, re-prove one-shot worker admission. Ordinary prose grants no authority; valid standalone CHANGES_REQUESTED at ordinary approval supersedes gate without Owner decision and continues review. Discussion failure settles receipt without Level 2. No stored conversation text.

## Owner controls and terminal lifecycle

- Abort/cost block commits before exact-session Interrupt. Only attributable interruption settles intent, not ack/silence/ordinary completion. Record evidence atomically with receipt and route post-commit guard release. Unsettled intent vetoes competing controls.
- Resume/Continue require exact current gate and accounted work, continue original session/operation/formal family without replay or new session/attempt. Current operational continuation failure uses shared guarded disposition; preserve resolved gate, never block healthy already-reserved or finalized equivalent work.
- Cancel requires positively accounted current effects, not merely a gate. Interrupted Executions require settled intents linked to current block. Bootstrap exemption is narrow: pristine stage, positively terminal roles/no outstanding initialization receipt and exact claim-rooted current failure block/gate; one role's success cannot account another's uncertainty. All independent vetoes apply.
- One terminalization commitment for Owner Cancel, confirmed unmerged closure or confirmed merge; guard and rotate token before post-commit finalization. Ordinary current operations refuse committed subjects; external reopen does not reactivate archives.
- Cleanup is optional bounded one-shot on original eligible Producer checkout. Unsettled claims defer archival; never repeat uncertain cleanup. Known-refused finalization delivery falls back to archive-only. Silent worker loss can leave unfinished commitment.
- Mandatory archival atomically commits outcome/audit, issue mapping/capacity release and remaining active bindings ENDED under Workspace arbitration lock first. Preserve LOST/ENDED and history; wake admission post-commit. Canonical PR close obligation is separate and one-shot; no uncertain close replay.

## Credentials, configuration and deletion

- Credential operations lock exact Connection. Nonempty string, preserve bytes; atomically install Vault reference/secret or rotate existing secret. Missing/malformed/dangling references fail closed. Trusted Workspace-scoped resolution only; disabled routes ineligible; keep ControlEndpointSecret redacted outside authentication.
- `connection_authority.py` owns explicit opaque trusted/Owner authority, never payload-selected. Protected Connections deny ordinary mutations before no-op checks. Trusted provisioning uses ordinary audited services, no history-guard waiver. Initial trusted credential setup on disabled protected Connection is narrow.
- Trusted retirement irreversibly disables, clears credentials and retains exact identity/history; serialize routing and retirement. Protected non-retired routes veto ordinary aggregate deletion; trusted waiver covers protection only. Explicit deployment composition restrictions; preserve permitted role config/prompt edits and never migrate sessions.
- Aggregate deletion proves ownership; only referenced OpenOrc Vault secret removed under lock; only archived Tasks purgeable. No external GitHub/runtime artifact mutation.
- Account deletion is retryable path exempt from account-operational barrier: commit single-flight attempt and revocation before Auth Admin I/O. Hard-delete Auth user; no manual graph delete. Reconcile expired/uncertain attempts via Admin reads, exact CAS and DB-clock lease from bounded timeout. Already absent succeeds; present user without Profile is inconsistent. Admin key belongs only to Admin composition.

Follow parent safe telemetry rules. Inspect owning services, domain, protocol, persistence, workers, adapters and focused tests for exact operation contracts. Amend durable guidance in place rather than append implementation history.
