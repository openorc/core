# Shared Python Control Plane Agent Context

## Boundaries and organization

Shared backend code serves API and worker surfaces, not Vue, Cloud deployment/billing or Node SDK mechanics.

- Domain is transport/provider independent; services compose domain, persistence and adapters; API/workers invoke services. No domain dependency on SDKs, persistence or transports; no service dependency on FastAPI DTOs/RQ jobs; no duplicated business logic in entrypoints.
- Protocol is low-level runtime-independent formal contracts; imports no concrete adapters, domain, persistence, services or transports. Runtime adapters consume protocol validation; services consume typed results.
- Notifications owns internal identifier-only LISTEN/NOTIFY and bounded process-local delivery, not workflow, auth or public DTOs; serving process owns startup.
- Organize modules and tests around cohesive capabilities; avoid catch-all utils/helpers/common. Extraction must not move authority. Use typed internal errors, explicit Workspace isolation, exact currentness and truthful uncertainty.

## Observability

Operational OpenTelemetry/OTLP is distinct from durable WorkflowEvents and runtime-owned telemetry.

- Initialize once per actual process via initialize_observability(settings, surface); same identity no-op, conflict/foreign global provider/after-terminal shutdown fails closed. Verify installed provider identity; no private SDK reset. API serving lifespan initializes, process exit flushes (not lifespan teardown); worker terminal exit flushes. App factory/import installs nothing.
- Unconfigured OTLP installs only baseline logging. Malformed settings fail fast; export failure never affects correctness.
- Ordinary Python logging only; selective lifecycle, degraded dependencies, uncertainty, protocol/invariant failures and relevant stale/rejected work. No per-helper success noise. Use openorc logger configuration (OPENORC_LOG_LEVEL); dependency root baseline remains INFO. Report actual durable admission versus positively observed completion; only safe identifiers. Configured OTLP logging scoped to application hierarchy, request ID via existing ContextVar/filter.
- Meaningful application, adapter and transport boundary spans only; use application_span/application_tracer and safe attribute vocabulary. Tests inject local non-global providers. Disable automatic exception recording; classified type-name errors only, no exception message/stacktrace/status text.
- Exactly one canonical request-entry span and server-generated request ID; preserve framework unhandled exception semantics and correlated final response. No client-provided authority, no duplicate span.
- Never export secrets, tokens, native credentials, prompts/guidance, transcripts/private reasoning, raw payloads, arbitrary errors or provider URLs. Trace/request/job IDs are diagnostic only.

Read nearest subsystem guides and owning code/tests for exact contracts.
