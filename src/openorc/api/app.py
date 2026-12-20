"""FastAPI application factory for the OpenOrc API transport surface."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from openorc import __version__
from openorc.adapters.cline import (
    ClineBridgeProcessBackend,
    resolve_connection_control_endpoint,
)
from openorc.adapters.cline.hub_observation import ClineHubTurnObservationSource
from openorc.adapters.mcp_webhooks import (
    DEFAULT_ATTEMPT_DEADLINE_SECONDS,
    OutboundWebhookClient,
)
from openorc.adapters.supabase.auth import AUTH_ISSUER_PATH
from openorc.api.dependencies.application_errors import application_error_response
from openorc.api.mcp import McpSurface, build_mcp_surface
from openorc.api.rate_limiting import ProfileRequestRateLimiter
from openorc.api.request_body_limit import RequestBodyLimitMiddleware
from openorc.api.request_correlation import (
    REQUEST_ID_HEADER,
    RequestCorrelationMiddleware,
    server_error_response,
)
from openorc.api.routers.account import router as account_router
from openorc.api.routers.connections import router as connections_router
from openorc.api.routers.event_reads import router as event_reads_router
from openorc.api.routers.github_installations import router as github_installations_router
from openorc.api.routers.github_issues import router as github_issues_router
from openorc.api.routers.github_user_authorization import (
    router as github_user_authorization_router,
)
from openorc.api.routers.github_user_authorization_callback import (
    router as github_user_authorization_callback_router,
)
from openorc.api.routers.github_webhooks import router as github_webhooks_router
from openorc.api.routers.health import router as health_router
from openorc.api.routers.internal_queue_observer import (
    router as internal_queue_observer_router,
)
from openorc.api.routers.projects import router as projects_router
from openorc.api.routers.repositories import router as repositories_router
from openorc.api.routers.role_bindings import router as role_bindings_router
from openorc.api.routers.task_commands import router as task_commands_router
from openorc.api.routers.task_reads import router as task_reads_router
from openorc.api.routers.tasks import router as tasks_router
from openorc.api.routers.workspace_refresh import router as workspace_refresh_router
from openorc.api.routers.workspace_stream import router as workspace_stream_router
from openorc.api.routers.workspaces import router as workspaces_router
from openorc.api.stream_capacity import WorkspaceStreamCapacityRegistry
from openorc.config import ExecutionMode, Settings
from openorc.notifications.listener import (
    PostgresNotificationListener,
    build_db_notification_listener,
)
from openorc.observability import ObservabilitySurface, initialize_observability
from openorc.persistence.mcp_event_subscriptions import (
    ADMISSION_MODE_COMPATIBILITY,
    ADMISSION_MODE_STRICT,
)
from openorc.persistence.pool import get_database_pool
from openorc.services.cline_attachment import dispatch_cost_limit_interrupt
from openorc.services.connection_credentials import resolve_connection_runtime_credential
from openorc.services.errors import ApplicationError
from openorc.services.mcp_event_delivery import (
    McpEventDeliveryEngine,
    McpEventDeliveryProvenance,
)
from openorc.services.task_detached_turn_observation import DetachedTurnObservationHost
from openorc.workers.invocation import (
    OperationDependencies,
    build_default_operation_dependencies,
    build_operation_submitter,
    build_production_handlers,
)
from openorc.workers.local_executor import BoundedLocalExecutor
from openorc.workers.task_queue_operations import arrange_task_queue_recovery
from openorc.workers.task_retry_recovery import arrange_task_retry_recovery
from openorc.workers.task_workflow import (
    F1AuthorizedRetrySubmission,
    build_detached_completion_handoff,
)

API_TITLE = "OpenOrc API v1"
API_DESCRIPTION = (
    "OpenOrc is an open, provider-neutral control plane for governed agentic "
    "software development: it orchestrates engineering work from a GitHub "
    "issue through planning, independent review, implementation, and human "
    "approval to a reviewed pull request and Owner-controlled merge, while "
    "Cline remains the coding runtime and owns model/provider configuration, "
    "credentials, and tools.\n\n"
    "## API versioning\n\n"
    "The public client contract is the versioned `/api/v1` namespace — "
    "Profile and Workspace management, Workspace Connection and GitHub "
    "integration configuration, per-role runtime configuration, Task intake "
    "and lifecycle, and the authorized Workspace live-update stream. The "
    "URL-major `v1` is the API's contract major version. This document's "
    "`info.version` is the OpenOrc Core software release version, "
    "independent of the API major version and of the OpenAPI specification "
    "version. Deterministic health (`/healthz`), provider webhook ingress "
    "(`/api/github/webhooks`), and private deployment infrastructure are "
    "outside the versioned public namespace.\n\n"
    "## Authentication\n\n"
    "Requests authenticate with a Supabase Auth session JWT obtained "
    "through GitHub sign-in, supplied as an HTTP Bearer credential. "
    "Publishable and secret Supabase API keys are not user JWTs, and there "
    "is no separate OpenOrc login or token system. Workspace-scoped "
    "operations require ownership of the addressed Workspace; "
    "Owner-authorized actions additionally require the Workspace Owner "
    "role.\n\n"
    "## Command responses\n\n"
    "Commands are synchronous HTTP operations. A command returns its "
    "documented result — its committed authoritative result snapshot, "
    "including, where it arranged follow-on work, the separately typed "
    "delivery evidence for that submission (`accepted_for_delivery`, "
    "`known_refused`, or `uncertain`, which never reverses the committed "
    "result) — or a typed HTTP error. An error does not necessarily "
    "establish that no side effects occurred. When an operation's outcome "
    "is uncertain, consult the relevant status resource rather than "
    "blindly repeating the command. Where a command admits "
    "background work asynchronously, the `202 Accepted` response "
    "acknowledges authorization and transport acceptance only — never "
    "delivery, execution, or completion; poll the status resources for the "
    "truthful lifecycle. Optimistic-concurrency `state_token` request "
    "bodies guard the Owner-authorized commands that act on current "
    "workflow state; other commands, such as Task creation, take none.\n\n"
    "Read responses distinguish configured inventory from live runtime "
    "observations, and durable state from best-effort live delivery.\n\n"
    "## Live updates\n\n"
    "The authorized Workspace SSE stream delivers live updates on a "
    "best-effort basis with no replay: messages may be lost, duplicated, or "
    "reordered. Clients reconnect with a fresh subscription and reload "
    "current facts through the existing reads; durable reads are always "
    "authoritative.\n\n"
    "## Usage limits\n\n"
    "Every authenticated public request is admitted through baseline "
    "transport safeguards: a per-verified-Profile per-minute request rate "
    "limit (HTTP 429 with a meaningful `Retry-After`; a request is charged "
    "once across the Profile-level and session-level authentication paths, "
    "and SSE connection and reconnection requests are charged while "
    "individual SSE frames never are), a maximum inbound request-body size "
    "enforced while receiving (HTTP 413), and concurrent Workspace-stream "
    "subscription maxima per Profile (HTTP 429) and per serving process "
    "(HTTP 503). Admission refusal is a transport outcome, never a workflow "
    "failure; deployment owns edge/IP protection beyond these bounds."
)

# The v1 reference is the FastAPI-generated documentation (issue #369): the
# public client contract lives under the URL-major ``/api/v1`` namespace while
# the API package ``version`` stays the package release version — the two are
# deliberately distinct. Health, provider webhook ingress, and private
# deployment infrastructure stay outside the versioned public namespace.

# OpenAPI tag metadata (issue #369): meaningful grouping/descriptions for the
# operations the published schema carries.
OPENAPI_TAG_METADATA = [
    {
        "name": "role-bindings",
        "description": (
            "Per-role runtime-session configuration of a Workspace: the "
            "Owner-authorized read and full-record replacement."
        ),
    },
    {
        "name": "tasks",
        "description": (
            "Task-scoped discussion, conversation, and archival operations: "
            "the asynchronous Owner ↔ Reviewer discussion admission, its "
            "durable receipt-status projection, the transient "
            "Reviewer-conversation read, and the administrative purge of an "
            "archived Task attempt."
        ),
    },
    {
        "name": "workspaces",
        "description": (
            "Profile/Workspace discovery, creation and configuration: the "
            "authenticated Profile's owned-Workspace list and creation, the "
            "ownership-gated Workspace read model with its first-class "
            "settings, the three Owner-authorized setting updates "
            "(review-iteration limit, guidance prose, default Task USD "
            "budget), and the administrative Workspace deletion."
        ),
    },
    {
        "name": "connections",
        "description": (
            "Workspace Agent Runtime Connection administration: the "
            "Owner-authorized configured-inventory list/create/read/update, "
            "the trusted control-credential setup/rotation, and the "
            "administrative credential disconnect and unreferenced-record "
            "deletion. Exposed state is configured inventory only — never "
            "runtime Hub health, session READY, or active-run state."
        ),
    },
    {
        "name": "github-installations",
        "description": (
            "Workspace GitHub App installation mapping: the Owner-authorized "
            "installation claim and its recorded status. A claim is "
            "unverified Owner configuration persisted in claim state; the "
            "observed block appears only once trusted GitHub reconciliation "
            "has recorded facts. Recorded status is durable evidence, never "
            "live GitHub freshness, and never implies access or permission."
        ),
    },
    {
        "name": "projects",
        "description": (
            "Workspace Project onboarding and administration: the "
            "Owner-authorized deterministic list and creation of Projects "
            "within an owned Workspace, and the administrative Project "
            "deletion. Project names are Owner-authored configuration, never "
            "GitHub observations."
        ),
    },
    {
        "name": "repositories",
        "description": (
            "Workspace Repository mapping: the Owner-authorized "
            "stable-identity claim, its recorded claim/observation status, "
            "the explicit installation route binding, and the administrative "
            "mapping deletion — the external GitHub repository itself is "
            "never touched. Claims and routes are configuration facts — "
            "never access or permission, and never live GitHub freshness."
        ),
    },
    {
        "name": "github-user-authorization",
        "description": (
            "The Profile's GitHub App user-to-server authorization: the "
            "Owner-authorized durable status read, the pending OAuth flow "
            "start for authorization and reauthorization (the response "
            "carries the documented GitHub authorize URL — the only place "
            "correlation material is projected), and the Owner revocation "
            "that invalidates pending flows and advances the durable "
            "revocation fence. The OAuth provider callback ingress is "
            "unauthenticated provider transport outside the versioned public "
            "namespace and is not advertised here."
        ),
    },
    {
        "name": "account",
        "description": (
            "The authenticated Profile's own account lifecycle: the permanent "
            "account deletion — credential revocation and the durable "
            "attempt claim in one short transaction, then the supported "
            "Supabase Auth Admin delete with no transaction open. Only the "
            "caller's own account is addressable; the truthful end states, "
            "guarded conflicts, and honest known/unknown failures."
        ),
    },
    {
        "name": "workspace-stream",
        "description": (
            "Authorized Workspace SSE live updates: the one Owner-authorized "
            "per-Workspace text/event-stream subscription. Named application "
            "message kinds: workflow_event (the durable audit fact, resolved "
            "per hint through the focused authorized event read) and "
            "data_changed (the identifier-only invalidation envelope over "
            "the closed resource vocabulary, deletion-agnostic) — plus, "
            "when the subscription addresses an authorized Task through the "
            "optional telemetry interest, the runtime_telemetry category "
            "with its discriminated registration, observation, and loss "
            "payload variants. One subscription covers every Task and "
            "Repository in the Workspace; delivery is best-effort with no "
            "replay — the stream ends no later than the earlier of "
            "credential expiry and a fixed maximum lifetime, and on any "
            "lost periodic access re-proof; clients reconnect with a fresh "
            "subscription and reload through the existing reads. SSE "
            "comments are transport-level readiness and heartbeats only."
        ),
    },
    {
        "name": "health",
        "description": (
            "Deterministic process health/readiness; an infrastructure "
            "endpoint outside the versioned public namespace."
        ),
    },
    {
        "name": "github-webhooks",
        "description": (
            "GitHub App webhook ingress authenticated by the provider's own "
            "signature material; provider-facing, outside the versioned "
            "public namespace."
        ),
    },
]

logger = logging.getLogger(__name__)


def _build_detached_turn_observer(
    dependencies: OperationDependencies,
) -> DetachedTurnObservationHost:
    """Build the serving process's one detached-turn observation host.

    The composition root (issue #348): only this concrete composition
    selects the Cline integration's observation source and its trusted
    credential/endpoint resolution, beside the post-commit completion
    handoff and the cost-limit Interrupt dispatcher. Both execution modes
    host through this one composition — the regular-mode serving process
    beside its bounded local executor, and the queue-mode API/control-plane
    process independently of any workhorse (issue #346).
    """
    return DetachedTurnObservationHost(
        dependencies.database_pool,
        observation_source=ClineHubTurnObservationSource(backend_factory=ClineBridgeProcessBackend),
        runtime_credential_resolver=resolve_connection_runtime_credential,
        control_endpoint_resolver=resolve_connection_control_endpoint,
        completion_handoff=build_detached_completion_handoff(dependencies),
        # The composition-rooted post-commit cost-limit Interrupt
        # dispatcher (issue #341): the host drives the shared cost
        # evaluation with it so a threshold crossing observed while
        # the dispatch worker is gone enforces through the existing
        # E10b machinery. Resolved through the process pool provider
        # per dispatch.
        cost_limit_interrupt_dispatch=lambda intent, external_session_id: (
            dispatch_cost_limit_interrupt(
                dependencies.database_pool(),
                intent=intent,
                external_session_id=external_session_id,
            )
        ),
        # The F12 (issue #316) post-settlement authorized-retry submission
        # seam: a settled observed failure's committed RETRY_AUTHORIZED
        # disposition arranges its one typed F1 retry invocation strictly
        # after the settlement committed, through this process's own
        # submission seam resolved at submit time. Never sleeping on the
        # settlement path — the executing F1 worker/job owns the due wait.
        retry_submission=F1AuthorizedRetrySubmission(dependencies.continuation_submitter),
    )


def _build_notification_listener(settings: Settings) -> PostgresNotificationListener:
    """Build the serving process's process-local notification listener.

    Module-level seam (issue #397) so lifespan tests can inject a
    deterministic fake; production resolves the dedicated listener DSN
    through the notifications package, failing fast at serving startup on
    endpoint misconfiguration.
    """
    return build_db_notification_listener(settings)


def _build_mcp_event_delivery_engine(
    settings: Settings, listener: PostgresNotificationListener
) -> McpEventDeliveryEngine:
    """Build the serving process's MCP event delivery engine (issue #529).

    Module-level seam mirroring ``_build_notification_listener`` so
    lifespan tests can inject a deterministic fake; production resolves
    the deployment's admission provenance from configuration (never from
    hints), the shared #551 outbound signed POST boundary, and the
    process's own database pool.
    """
    provenance = McpEventDeliveryProvenance(
        resource_scope=settings.mcp_resource_url or "",
        issuer=(settings.supabase_url or "").rstrip("/") + AUTH_ISSUER_PATH,
        admission_mode=(
            ADMISSION_MODE_COMPATIBILITY
            if settings.mcp_supabase_compat_profile_id is not None
            else ADMISSION_MODE_STRICT
        ),
        compat_profile_id=settings.mcp_supabase_compat_profile_id,
    )
    return McpEventDeliveryEngine(
        pool=get_database_pool(settings),
        listener=listener,
        provenance=provenance,
        transport=OutboundWebhookClient(deadline_seconds=DEFAULT_ATTEMPT_DEADLINE_SECONDS),
    )


def _serving_lifespan(
    settings: Settings,
    mcp_surface: McpSurface | None = None,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    """Build the serving-process lifespan: observability and executor ownership.

    Initialization happens inside the process that actually serves the
    application: uvicorn runs the lifespan once per serving process,
    including each reload subprocess, and never in a launcher parent.

    When the MCP transport is enabled (issue #525), the qualified SDK
    session manager's lifecycle is entered inside this same serving lifespan
    — started beside the other process-owned infrastructure and stopped on
    teardown before the notification listener, so the manager's task group
    never outlives the serving process's own resources and never runs at
    import, in ``create_app()``, or per request.

    In regular execution mode the lifespan starts and owns exactly one
    bounded local executor per serving process (issue #86) and exactly one
    process-owned detached-turn observation host (issue #323) — started
    before the executor so observation exists before any dispatch, and
    disposed after the executor drained. In queue mode the serving
    API/control-plane process starts exactly one long-lived detached-turn
    observation host of its own (issue #346) — never in an RQ job, never
    inside a workhorse — performs its one bounded durable restart
    reconciliation off the event loop, and never creates an executor: queue
    operations are delivered by RQ and the private registration handshake
    routes to this host. No executor or observer is created by module
    import, ``create_app()``, or a request. Observability teardown
    deliberately performs no process-global shutdown; the terminal flush is
    owned by the process-exit hook registered by initialization (issue
    #108). Executor teardown stops new admission and drains within the
    bounded default timeout, asserting nothing about any outstanding
    operation's outcome.

    Both execution modes additionally start exactly one process-local
    PostgreSQL notification listener (issue #397) — the dedicated LISTEN
    connection and its bounded delivery interface, started before the yield
    beside the other process-owned infrastructure and stopped last in
    teardown, after the executor drained and the observer was disposed, so
    late-commit notifications during drain still deliver. The listener never
    runs at import, in ``create_app()``, in an RQ parent or workhorse, or per
    browser connection, and its entire started lifetime is enclosed by a
    cleanup boundary: a startup failure after ``start()`` or a raising
    teardown step still reaches the clean stop.

    When the MCP transport is enabled, the same lifespan additionally owns
    exactly one MCP event delivery engine (issue #529) — the additional
    nonblocking notification consumer and the bounded outbound signed
    delivery workers — started right after the listener and disposed FIRST
    in teardown, before the MCP session manager stops inside the exit stack
    and the listener stops last. The engine never runs at import, in an RQ
    job or workhorse, or per request, and its entire started lifetime is
    enclosed by the same cleanup boundary.
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        initialize_observability(settings, ObservabilitySurface.API)
        executor: BoundedLocalExecutor | None = None
        observer: DetachedTurnObservationHost | None = None
        # The process-local PostgreSQL notification listener (issue #397):
        # exactly one per serving process in either execution mode. Built
        # here — inside the serving process, never at import or factory
        # construction — with the dedicated session-capable listener DSN
        # resolved from settings.
        listener = _build_notification_listener(settings)
        listener.start()
        # The MCP event delivery engine (issue #529): exactly one per
        # serving process, and only when the MCP transport is enabled —
        # composed here, inside the serving process, beside the other
        # process-owned infrastructure, never at import, in an RQ job, or
        # per request. Its registration is the additional nonblocking
        # notification consumer; accepted durable work survives a restart
        # in Postgres, so disposal never waits on in-flight sends.
        delivery_engine: McpEventDeliveryEngine | None = None
        # The MCP session manager's lifecycle (issue #525), entered through
        # an exit stack so a startup failure after it started — or a raising
        # teardown step below — still reaches its clean stop before the
        # listener's own (last) stop.
        exits = AsyncExitStack()
        # The listener's entire started lifetime is protected by this cleanup
        # boundary (issue #397): a startup failure after start() or a raising
        # teardown step still reaches the clean stop below, which runs last.
        try:
            if mcp_surface is not None:
                delivery_engine = _build_mcp_event_delivery_engine(settings, listener)
                delivery_engine.start()
                if mcp_surface.compat_profile_id is not None:
                    # Safe startup diagnostics (issue #525): the operator's
                    # explicit compatibility opt-in is an intentional,
                    # documented non-conformance with a single-Profile
                    # restriction. The message names the mode, never the
                    # configured Profile identity or deployment values.
                    logger.warning(
                        "MCP transport is running in the temporary Supabase "
                        "audience-compatibility mode: MCP admission is "
                        "restricted to the single operator-configured "
                        "Profile and the strict resource-bound audience "
                        "contract is intentionally relaxed"
                    )
                await exits.enter_async_context(mcp_surface.session_manager_run())
            dependencies = build_default_operation_dependencies(settings)
            if settings.execution_mode is ExecutionMode.REGULAR:
                # The process-owned detached-turn observation host (issue #323):
                # started before any operation can dispatch and disposed after
                # the executor drained, so a registration from an in-flight
                # operation is still served during teardown. Its post-commit
                # completion handoff (issues #324/#333) routes each settled
                # validated completion by its explicit operation family,
                # resolving every dependency lazily so the binding order of
                # executor and observer does not matter.
                observer = _build_detached_turn_observer(dependencies)
                observer.start()
                dependencies.bind_regular_process_detached_turn_observer(observer)
                executor = BoundedLocalExecutor(
                    workers=settings.local_executor_workers,
                    pending=settings.local_executor_pending,
                    handlers=build_production_handlers(),
                    dependencies=dependencies,
                )
                # The serving process's own executor is the regular-mode
                # continuation submitter: authorized follow-up operations are
                # admitted back into the same bounded executor (issue #253).
                dependencies.bind_regular_process_submitter(executor)
            else:
                # The queue-mode hosting (issue #346): the serving
                # API/control-plane process owns the ONE long-lived observation
                # host independently of every RQ workhorse process, then runs its
                # one bounded durable restart reconciliation off the event loop
                # so a host restart re-proves the durable outstanding receipts
                # through the existing registration gates. The v1 single-host
                # deployment assumption is explicit: multiple API instances must
                # not silently split session registrations.
                observer = _build_detached_turn_observer(dependencies)
                observer.start()
                await asyncio.to_thread(observer.reconcile_durable_outstanding_sessions)
            submitter = build_operation_submitter(settings, local_executor=executor)
            # The F11 bounded post-restart Task-queue recovery (issue #257), off
            # the event loop in BOTH execution modes: re-arrange lost capacity
            # wakes for the persisted queued Tasks and recover a lost F1
            # planning-bootstrap handoff only where the durable state positively
            # proves the bootstrap was never consumed. Regular mode delivers the
            # recovered arrangements through its own bounded local executor;
            # queue mode submits them to the canonical queue beside the
            # reconciliation above. Scheduling only — a failed pass is contained
            # and the next supported trigger revisits the rest; the durable
            # queued facts own recovery.
            try:
                await asyncio.to_thread(
                    arrange_task_queue_recovery,
                    dependencies.database_pool(),
                    submitter,
                )
            except Exception as error:  # noqa: BLE001 - contained recovery pass
                logger.warning(
                    "the bounded task-queue recovery pass failed (error type %s); "
                    "the durable queued facts own recovery until the next trigger",
                    type(error).__name__,
                )
            # The F12 bounded post-restart authorized-retry recovery (issue
            # #316), off the event loop in BOTH execution modes: resubmit the
            # same typed F1 retry invocation for each still-outstanding durably
            # authorized Level 2 retry — never into the F11 Task FIFO or its
            # capacity processor (these Tasks own their reserved sessions), and
            # never clearing, resetting, or rewriting the retry ledger. The
            # executing F1 worker/job performs any remaining ``not_before``
            # wait; duplicate deliveries are rejected by the F5 one-shot
            # consumption. Scheduling only — a failed pass is contained and the
            # next supported trigger revisits the rest.
            try:
                await asyncio.to_thread(
                    arrange_task_retry_recovery,
                    dependencies.database_pool(),
                    submitter,
                )
            except Exception as error:  # noqa: BLE001 - contained recovery pass
                logger.warning(
                    "the bounded authorized-retry recovery pass failed (error type %s); "
                    "the committed authorization rows own recovery until the next trigger",
                    type(error).__name__,
                )
            app.state.operation_executor = executor
            app.state.detached_turn_observer = observer
            app.state.operation_submitter = submitter
            app.state.notification_listener = listener
            app.state.mcp_event_delivery_engine = delivery_engine
            try:
                yield
            finally:
                if executor is not None:
                    executor.shutdown()
                if observer is not None:
                    observer.dispose()
        finally:
            # The delivery engine disposes first (issue #529): its consumer
            # is unregistered and its bounded joins finish before the MCP
            # session manager's own lifecycle (issue #525) stops inside the
            # exit stack and the listener stops last (issue #397), after the
            # executor drained and the observer was disposed in the happy
            # path — and still on any startup or teardown failure, because
            # the entire started lifetime is enclosed by this cleanup
            # boundary.
            if delivery_engine is not None:
                delivery_engine.dispose()
            await exits.aclose()
            listener.stop()

    return lifespan


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the OpenOrc API application.

    Routers are thin transports over shared application code. The
    health/readiness endpoint is deterministic and must not probe external
    systems (Supabase, Valkey, GitHub, Cline).

    Construction stays telemetry-free and executor-free: no OpenTelemetry
    provider, exporter, processor, or handler is installed and no bounded
    local executor is created until the lifespan runs in a serving process,
    so repeated factory/test construction can never duplicate telemetry
    state (issue #108) or executor ownership (issue #86).
    """
    resolved = settings if settings is not None else Settings.from_env()
    # The MCP transport surface (issue #525): composed only when the operator
    # explicitly configured the MCP resource URL; ``None`` leaves the
    # application exactly as it was before the transport existed.
    mcp_surface = build_mcp_surface(resolved)
    app = FastAPI(
        title=API_TITLE,
        description=API_DESCRIPTION,
        version=__version__,
        openapi_tags=OPENAPI_TAG_METADATA,
        lifespan=_serving_lifespan(resolved, mcp_surface),
        # The correlation module owns the application's registered Exception
        # handler so the framework's outermost server-error layer keeps its
        # semantics while the final response carries the request ID (issue
        # #108).
        exception_handlers={
            Exception: server_error_response,
            ApplicationError: application_error_response,
        },
    )
    app.add_middleware(
        RequestBodyLimitMiddleware,
        max_body_bytes=resolved.api_max_request_body_bytes,
    )
    app.add_middleware(RequestCorrelationMiddleware)
    # The public client contract is versioned (issue #369): the public
    # application routers mount under /api/v1 while health, provider webhook
    # ingress, and the private registration transport stay outside it.
    app.include_router(health_router)
    app.include_router(github_webhooks_router)
    app.include_router(workspaces_router, prefix="/api/v1")
    app.include_router(connections_router, prefix="/api/v1")
    app.include_router(github_installations_router, prefix="/api/v1")
    app.include_router(account_router, prefix="/api/v1")
    app.include_router(github_user_authorization_router, prefix="/api/v1")
    # The GitHub user-authorization OAuth provider callback ingress (issue
    # #373): the GitHub App's configured Callback URL target — unauthenticated
    # provider/browser transport outside the versioned public namespace (the
    # route is excluded from the published OpenAPI schema), exactly like the
    # webhook ingress. Its serving-boundary access logging redacts the
    # credential-bearing request target (issue #373).
    app.include_router(github_user_authorization_callback_router)
    app.include_router(projects_router, prefix="/api/v1")
    app.include_router(repositories_router, prefix="/api/v1")
    app.include_router(github_issues_router, prefix="/api/v1")
    app.include_router(workspace_refresh_router, prefix="/api/v1")
    app.include_router(role_bindings_router, prefix="/api/v1")
    app.include_router(tasks_router, prefix="/api/v1")
    app.include_router(task_reads_router, prefix="/api/v1")
    app.include_router(task_commands_router, prefix="/api/v1")
    app.include_router(event_reads_router, prefix="/api/v1")
    # The authorized Workspace SSE live-update stream (issue #399): the one
    # Owner-authorized per-Workspace subscription over the shared
    # process-local notification listener, delivering exactly two named
    # application message kinds beside the audit reads.
    app.include_router(workspace_stream_router, prefix="/api/v1")
    # The private queue-mode detached-turn observation registration transport
    # (issue #346): deployment-only, authenticated, and nonpublic; it serves
    # the serving process's own observation host and is never an application
    # command or Owner-authority surface. Private infrastructure is also
    # excluded from the published OpenAPI schema (issue #369).
    app.include_router(internal_queue_observer_router)
    # Optional deployment-configured browser-CORS support (issue #369): HTTP
    # mechanism only, enabled solely by an explicit configured origin
    # allow-list — never a hardcoded Cloud/frontend origin, never a permissive
    # default, and simply left unset when an edge proxy already owns CORS.
    # Added after the correlation middleware so it is the outermost layer: a
    # CORS preflight short-circuits as browser mechanics before any
    # application request span exists, while every application request still
    # owns exactly one canonical correlation span, and the correlation
    # request-ID response header is exposed to allowed browser clients.
    # The allowed methods cover every public operation the versioned
    # namespace exposes, including the issue #372 route-unbinding DELETE.
    if resolved.cors_allowed_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(resolved.cors_allowed_origins),
            allow_methods=["GET", "POST", "PUT", "DELETE"],
            allow_headers=["Authorization", "Content-Type"],
            expose_headers=[REQUEST_ID_HEADER, "Retry-After"],
        )
    app.state.settings = resolved
    # Baseline API resource protection (issue #429): the process-local
    # admission state, bound beside the settings at factory construction —
    # both are plain in-memory composition state with no external resources
    # and no start/stop lifecycle (unlike the lifespan-owned executor,
    # observer, and listener). One serving process owns one of each; there
    # is deliberately no distributed enforcement claim behind either.
    app.state.request_rate_limiter = ProfileRequestRateLimiter(
        resolved.api_rate_limit_requests_per_minute
    )
    app.state.workspace_stream_capacity = WorkspaceStreamCapacityRegistry(
        per_profile_limit=resolved.api_max_sse_subscriptions_per_profile,
        process_limit=resolved.api_max_sse_subscriptions_per_process,
    )
    if mcp_surface is not None:
        # The MCP endpoint and its RFC 9728 metadata route (issue #525):
        # plain Starlette routes appended at exactly their own paths — never
        # a root catch-all mount — so ordinary REST, health, OpenAPI, webhook,
        # browser-SSE, private, and any route an embedding application
        # registers after this factory returns remain reachable and unchanged.
        app.router.routes.extend(mcp_surface.routes)
    return app


app = create_app()
