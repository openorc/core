# Worker and Operation Delivery Agent Context

## Boundary

Workers own typed operation invocation, queue entrypoints, payload decoding and delivery integration. They invoke shared application services with process-local dependencies; they do not decide workflow, authorization, recovery or external effects.

## Invocation and execution modes

- `openorc.workers.invocation` owns the closed kind/payload vocabulary, strict decoding before effects and one explicit kind-to-handler dispatcher. Both modes share this mapping: bounded API-local executor in regular mode, canonical RQ queue in queue mode. Acceptance means delivery accepted, not completion, external effect or permission to retry; distinguish refusal and uncertainty.
- All ordinary workflow model turns use the same detached dispatch services in both modes, including authorized retries. Return after durable admission; never wait for a model result in a job or add a blocking fallback.
- The serving API process alone hosts the long-lived observer. Queue workers positively attest exact-session registration through the private authenticated remote registrar before admission; a sent registration request is not acknowledgement. Unavailable/unacknowledged registration fails closed with the same typed refusal as local registration.
- Workflow handlers invoke `task_workflow_operation_coordinator` for applicable Level 1/2/3 operations; preserve original attempt identity, evidence and sanitized error reporting. An operation kind alone does not make a family eligible for triage. Task-less webhook/reconciliation, queue wakes and terminal finalization retain their own durable service dispositions and contained transport errors.

## Post-commit routing and recovery

- Build the single detached completion handoff at the worker composition boundary (`build_detached_completion_handoff`); inject it into dispatch and observation. Services do not construct transport invocation payloads.
- Route settled validated completions by explicit family using owning services and fresh committed authority. Early completion consumed at acknowledgement uses the same handoff. PR composition alone passes its validated result in memory for bounded publication; never persist or reconstruct title/body from other evidence. An unwired family fails closed.
- Preserve exact review/implementation/PR subjects and the original authorized attempt through continuation. Reconcile the same canonical PR and confirmed new head before submitting another review after remediation; failure uses the existing guarded service disposition, not a fabricated failed Execution. No new gate or retry policy in handlers.
- Queue wake calls the bounded shared FIFO admission processor; submit bootstrap only for committed admissions, and a bounded continuation when a sweep hits its budget. Cursor is a paging hint, never authority.
- Startup recovery re-arranges lost queue wakes, unconsumed bootstrap handoffs and already-durably-authorized retries using shared services; positively prove eligibility, page past moved-on candidates, never recreate sessions or redispatch claimed/admitted/uncertain turns. Retry wait is bounded, outside transactions, before invoking the owning retry service; no polling loop or new authorization.
- Terminal finalization is submitted only after newly committed terminalization. Pass exact scoped identity and explicit detached registrar selection; missing registration means archive-only (no cleanup claim/send). The same handoff routes completed cleanup to finalization. Known-refused submission falls back to the archive-only finalizer; uncertain submission is not replayed. An unsettled in-deadline cleanup claim defers archival to its attempt; settled/expired claims never redispatch. Silent worker death can leave unfinished commitments for later explicit recovery.
- Inspect `task_workflow.py`, the worker operation handlers, service guides and focused tests for exact routing; do not duplicate the dispatch graph.

## Process lifecycle and replay

- Worker requires queue mode. Build dependencies in the executing job after RQ fork; never inherit a pool, client or live handle. The remote registrar is a stateless transport proxy, not an observer.
- API startup performs bounded durable observation reconciliation in queue mode; exact READY binding or CONNECTING provisional receipt identity must be proved. Unprovable candidates are skipped without recreation or resend.
- Delayed/replayed jobs must re-prove current Task, subject, gate/request, binding and external effect evidence in services. RQ status is transport evidence only. No automatic RQ retries or silent-worker-death replay.
- Initialize observability once per process and flush on terminal worker exit. Job spans use safe job identity; trace propagation is observational. See parent observability rules.

## Queue contract

`openorc:default` is the canonical queue (see `queues.py`); the stable prefix is `openorc:`. Deployment isolation uses the Redis/Valkey namespace selected by `VALKEY_URL`. Redis compatibility is the backend contract; client pins do not specify a server version. Regular mode needs no Valkey.

Read the services, persistence and relevant adapter guides for cross-boundary changes.
