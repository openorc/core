"""Authorized Workspace SSE live-update transport (issue #399, G4c).

The one authorized live-update endpoint for application clients: a
per-Workspace ``text/event-stream`` subscription consuming the shared
process-local notification listener's typed hints and delivering exactly two
named application message kinds — ``workflow_event`` (the hinted durable
audit fact re-read through the focused authorized G2c read, serialized with
the existing :class:`WorkflowEventRead` DTO) and ``data_changed`` (the
identifier-only invalidation hint through the closed resource vocabulary).
SSE comment lines are transport-level only: the initial readiness comment
and periodic heartbeats — never a third application message.

Transport rules owned here:

- Authorization is re-proved before the response starts (off the event loop),
  rechecked after registration together with the subscription's terminal
  facts (an invalidated subscription or a listener that lost readiness fails
  closed as 503 — the readiness comment is never emitted for a dead stream),
  and enforced volume-independently for the stream's whole lifetime: the
  deadline and the fixed bounded-cadence re-proof run at the top of every
  bounded drain cycle and every emitted frame is re-checked, so sustained
  delivery or a slow consumer can never bypass credential expiry, the fixed
  maximum stream lifetime, or a known invalidation. Known access loss ends
  the stream; the documented client reconnect re-subscribes and reloads.
- The consumer is registered and listener readiness is positively checked
  before the initial readiness comment is emitted; an unavailable listener
  fails closed (503) instead of reporting a healthy live stream. There is no
  replay before or after the comment — a fresh subscription reloads current
  resources and bounded history through the existing G1/G2 APIs.
- The complete per-client handoff is bounded (bounded staging buffer plus
  the subscription's single coalesced wake); overflow closes only the
  affected stream. Every blocking database step (preflight, per-batch
  projection, revalidation) runs off the event loop in short transactions —
  no transaction or pooled connection is held across the stream lifetime,
  and no thread or connection exists per event.
- Concurrent-subscription capacity (issue #429): both configurable maxima —
  per verified Profile across all Workspaces and per serving process — are
  acquired atomically strictly before the listener consumer is registered
  or any telemetry presentation resource is allocated (Profile exhaustion
  is HTTP 429, process exhaustion HTTP 503), and the reservation is held
  for the subscription lifetime and released through the stream's ONE
  idempotent cleanup ownership boundary on every exit path — setup failure,
  normal termination, client disconnect, cancellation, shutdown, and exits
  before stream iteration starts.
- Delivery is best-effort: no Last-Event-ID, cursor, sequence ID,
  acknowledgement, or subscriber state. Clients deduplicate
  ``workflow_event`` by the event UUID and treat durable reads as
  authoritative.
- Optional Task telemetry interest (issue #422, G5c): with the
  ``telemetry_task_id`` query parameter the stream additionally carries the
  ``runtime_telemetry`` application message category over the G5b2
  pull-based presentation consumers, owned by the service-layer engine.
  The Task is authorized before the response starts and before any runtime
  access (uniform not-found for absent/foreign Tasks); the acquisition is
  optional, bounded, and never awaited by the stream loop — G4 delivery,
  enforcement, and teardown run independently of telemetry progress; every
  acquired handle is released on every exit path. Without the parameter the
  stream is byte-identical to the G4-only surface and no presentation
  interest is acquired.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Final
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from openorc.adapters.agent_runtime.telemetry import TelemetryUsage
from openorc.api.dependencies.application_errors import (
    DOCUMENTED_AUTH_401,
    DOCUMENTED_NOT_FOUND_404,
    DOCUMENTED_UNAVAILABLE_503,
)
from openorc.api.dependencies.authentication import (
    AuthenticatedSession,
    authenticated_session,
)
from openorc.api.schemas.events import WorkflowEventRead
from openorc.api.schemas.stream import (
    WorkspaceStreamDataChangedRead,
    WorkspaceStreamTelemetryLossRead,
    WorkspaceStreamTelemetryObservationRead,
    WorkspaceStreamTelemetryRegistrationRead,
    WorkspaceStreamTelemetrySessionRegistrationRead,
)
from openorc.api.schemas.tasks import TaskTelemetryUsageRead
from openorc.api.stream_capacity import (
    WorkspaceStreamCapacityRegistry,
    WorkspaceStreamCapacityReservation,
    WorkspaceStreamProcessCapacityExhausted,
    WorkspaceStreamProfileCapacityExhausted,
)
from openorc.config import Settings
from openorc.notifications.listener import NotificationConsumerRegistration
from openorc.persistence.pool import get_database_pool
from openorc.services import workspace_stream
from openorc.services.errors import ApplicationError, IntegrationNotConfiguredError
from openorc.services.event_reads import PublicWorkflowEvent
from openorc.services.workspace_stream import (
    WorkspaceStreamMessage,
    WorkspaceStreamSubscription,
    WorkspaceStreamTelemetryMessage,
)

router = APIRouter(tags=["workspace-stream"])

AuthenticatedStreamSession = Annotated[AuthenticatedSession, Depends(authenticated_session)]

TelemetryTaskInterest = Annotated[
    UUID | None,
    Query(
        description=(
            "Optional Task interest (issue #422): adds the runtime_telemetry "
            "message category for this Task's sessions. One Task per "
            "subscription; changing interest requires a fresh connection."
        ),
    ),
]

_STREAM_PATH = "/workspaces/{workspace_id}/stream"

# Fixed, non-configurable transport cadence (issue #399): SSE comment
# heartbeats keep quiet streams observable; the revalidation cadence and
# every other bound live in the service. There are deliberately no
# environment knobs.
_HEARTBEAT_INTERVAL_SECONDS = 15.0

# The drain cap per enforcement cycle (issue #399): the deadline check and
# the periodic authorization revalidation run at least once per cycle
# regardless of notification volume, and every emitted frame is re-checked
# against the deadline and the subscription's terminal facts — sustained
# delivery can never bypass either bound.
_MAX_DRAIN_BATCHES_PER_CYCLE = 4

# The transport-level readiness comment: emitted strictly after the consumer
# is registered on a positively ready listener, before any application
# message. A client treats it as the live subscription's start.
_READY_COMMENT = ": openorc workspace stream ready\n\n"
_HEARTBEAT_COMMENT = ": heartbeat\n\n"

_STREAM_OK_200: dict[str, Any] = {
    "description": (
        "Authorized Workspace SSE live stream (issues #399, #422). One "
        "subscription covers every Task and Repository in the Workspace and "
        "carries the two named application message kinds of the G4 surface — "
        "workflow_event (the durable WorkflowEvent audit fact in the exact G2c "
        "WorkflowEventRead shape; deduplicate by id) and data_changed (the "
        'identifier-only invalidation envelope {"workspace_id", '
        '"resource_type", "resource_id"} over the closed vocabulary) — plus, '
        "only when the optional telemetry_task_id query parameter addresses an "
        "authorized Task, the runtime_telemetry category with three explicitly "
        "discriminated payload variants (variant=registration | observation | "
        "loss): the Task-scoped presentation registration outcome emitted "
        "exactly once after the optional acquisition and before that "
        "interest's observations (per-existing-session registered/unavailable "
        "outcomes with safe machine reasons; the no-session case is an "
        "available outcome with an empty session list), neutral per-session "
        "observations (internal task/session identity, explicit role, the G5a "
        "kind/freshness vocabulary, bounded commentary/tool/notice/error/usage "
        "fields; no raw reasoning, transcript, formal result, credential, "
        "native coordinate, or audit fact), and scoped loss/unavailable "
        "outcomes (safe tokens: known_loss, invalidated, retired, overflow, "
        "task_unavailable) that discard the affected pending evidence. "
        "SSE comment lines are transport-level only: the initial ': openorc "
        "workspace stream ready' comment signals the live subscription's start "
        "(register-before-readiness; no replay before or after it) and ': "
        "heartbeat' comments keep quiet streams observable; neither "
        "establishes native runtime liveness nor successful presentation "
        "registration. Delivery is best-effort: messages may be lost, "
        "duplicated, or reordered; there is no Last-Event-ID, cursor, "
        "watermark, replay, acknowledgement, or server telemetry cache. "
        "Documented client sequence with Task interest: establish this stream "
        "with telemetry_task_id, wait for the explicit registration outcome, "
        "then fetch GET /api/v1/workspaces/{workspace_id}/tasks/{task_id}/"
        "telemetry for current facts (bounding observations received during "
        "the read; never overwrite demonstrably newer comparable evidence "
        "with older snapshots). On disconnect/reconnect or a known "
        "presentation loss, invalidate affected stale live state and "
        "establish a fresh interest before reading current facts again; "
        "unsupported/unavailable telemetry or a no-session Task does not "
        "require endless reconnects, and changing Task interest uses a fresh "
        "connection. Durable reads are always authoritative."
    ),
    "content": {"text/event-stream": {"schema": {"type": "string"}}},
}

# The documented per-Profile capacity refusal (issue #429): transport
# capacity, never a workflow failure; the client closes an existing stream
# or waits for one to end, then re-subscribes.
_STREAM_CAPACITY_429: dict[str, Any] = {
    "description": (
        "The authenticated Profile's concurrent Workspace-stream subscription "
        "maximum (issue #429, deployment-configurable) is already exhausted "
        "across its Workspaces. Close an existing stream or wait for one to "
        "end, then re-subscribe; a process-capacity exhaustion is the 503 "
        "outcome instead. The refusal is a transport capacity outcome, never "
        "a workflow failure."
    ),
    "content": {
        "application/json": {
            "example": {
                "detail": (
                    "the concurrent Workspace stream subscription limit is "
                    "exhausted for this Profile"
                )
            }
        }
    },
}

_STREAM_RESPONSES: dict[int | str, dict[str, Any]] = {
    200: _STREAM_OK_200,
    401: DOCUMENTED_AUTH_401,
    404: DOCUMENTED_NOT_FOUND_404,
    429: _STREAM_CAPACITY_429,
    503: DOCUMENTED_UNAVAILABLE_503,
}

_ScheduleWake = Callable[[], None]


class _WorkspaceStreamResources:
    """The stream's owned resource bundle with one idempotent release (issue #429).

    Exactly ONE cleanup ownership boundary for one served subscription: the
    capacity reservation, the listener consumer registration, the
    subscription, and the optional telemetry engine. ``release`` is safe to
    call from any partial-setup point and multiple times — each member is
    cleaned only if it was actually acquired, in the established teardown
    order (unregister the consumer, close the subscription, release the
    telemetry engine non-blocking on its own worker) followed by the
    capacity release. Event-loop confined: every release call happens on the
    serving event loop (the route handler's setup-failure path or the
    response wrapper's post-``__call__`` path), so no lock is needed.
    """

    def __init__(
        self,
        *,
        reservation: WorkspaceStreamCapacityReservation,
        listener: Any,
    ) -> None:
        self._reservation = reservation
        self._listener = listener
        self._registration: NotificationConsumerRegistration | None = None
        self._subscription: WorkspaceStreamSubscription | None = None
        self._engine: workspace_stream.WorkspaceStreamTelemetryEngine | None = None
        self._released = False

    def attach_subscription(self, subscription: WorkspaceStreamSubscription) -> None:
        self._subscription = subscription

    def attach_registration(self, registration: NotificationConsumerRegistration) -> None:
        self._registration = registration

    def attach_engine(self, engine: workspace_stream.WorkspaceStreamTelemetryEngine) -> None:
        self._engine = engine

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        if self._registration is not None:
            self._listener.unregister_consumer(self._registration)
        if self._subscription is not None:
            self._subscription.mark_closed()
        if self._engine is not None:
            # Non-blocking: handles are released on the engine's own worker.
            self._engine.close()
        self._reservation.release()


class _BoundedStreamResponse(StreamingResponse):
    """StreamingResponse whose cleanup boundary survives every exit path.

    The resources are released in ``finally`` around the ASGI call — normal
    termination, client disconnect, cancellation, shutdown, and exits
    before stream iteration starts — so the capacity reservation can never
    outlive the listener consumer, subscription, or telemetry resources it
    admitted (issue #429). Idempotent, so a handler-side release from a
    setup failure is never doubled.
    """

    def __init__(
        self, resources: _WorkspaceStreamResources, *args: Any, **kwargs: Any
    ) -> None:
        super().__init__(*args, **kwargs)
        self._resources = resources

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._resources.release()


def _utcnow() -> datetime:
    """The stream's clock seam (issue #399): injectable for deterministic tests."""
    return datetime.now(UTC)


def _bind_wake(wake: asyncio.Event) -> _ScheduleWake:
    """Bind the subscription's wake handoff to the serving event loop.

    The returned callable runs on the listener's dispatcher thread: the
    loop-indirect set is the only thread-safe signal and it never blocks.
    """
    loop = asyncio.get_running_loop()

    def schedule() -> None:
        loop.call_soon_threadsafe(wake.set)

    return schedule


def _workflow_event_to_wire(event: PublicWorkflowEvent) -> WorkflowEventRead:
    """Map one projected public event to its exact G2c wire shape (issue #399)."""
    return WorkflowEventRead(
        id=event.id,
        workspace_id=event.workspace_id,
        task_id=event.task_id,
        event_type=event.event_type,
        actor_type=event.actor_type,
        actor_id=event.actor_id,
        subject_type=event.subject_type,
        subject_id=event.subject_id,
        context=dict(event.context),
        created_at=event.created_at,
    )


def _frame_for(
    message: WorkspaceStreamMessage | WorkspaceStreamTelemetryMessage,
) -> str:
    """Frame one public stream message as its exact named SSE application message.

    The G4 kinds: ``workflow_event`` carries the G2c DTO JSON and
    ``data_changed`` carries the identifier-only invalidation envelope. The
    optional G5c kind: ``runtime_telemetry`` carries one of the three
    explicitly discriminated telemetry payload variants (registration,
    observation, loss). Each JSON body is single-line, so the
    ``event``/``data`` framing is exact.
    """
    if isinstance(message, workspace_stream.WorkspaceStreamWorkflowEvent):
        payload = _workflow_event_to_wire(message.event).model_dump_json()
        return f"event: workflow_event\ndata: {payload}\n\n"
    if isinstance(message, workspace_stream.WorkspaceStreamDataChanged):
        payload = WorkspaceStreamDataChangedRead(
            workspace_id=message.workspace_id,
            resource_type=message.resource_type,
            resource_id=message.resource_id,
        ).model_dump_json()
        return f"event: data_changed\ndata: {payload}\n\n"
    return f"event: runtime_telemetry\ndata: {_telemetry_payload(message).model_dump_json()}\n\n"


def _telemetry_usage(usage: TelemetryUsage | None) -> TaskTelemetryUsageRead | None:
    """Project one G5a neutral usage reading onto the G5b1 wire shape."""
    if usage is None:
        return None
    return TaskTelemetryUsageRead(
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cache_read_tokens=usage.cache_read_tokens,
        cache_write_tokens=usage.cache_write_tokens,
        cost_usd=usage.cost_usd,
    )


def _telemetry_payload(
    message: WorkspaceStreamTelemetryMessage,
) -> (
    WorkspaceStreamTelemetryRegistrationRead
    | WorkspaceStreamTelemetryObservationRead
    | WorkspaceStreamTelemetryLossRead
):
    """Project one service telemetry message onto its exact wire variant."""
    if isinstance(message, workspace_stream.WorkspaceStreamTelemetryRegistration):
        return WorkspaceStreamTelemetryRegistrationRead(
            workspace_id=message.workspace_id,
            task_id=message.task_id,
            available=message.available,
            task_unavailable_reason=message.task_unavailable_reason,
            sessions=[
                WorkspaceStreamTelemetrySessionRegistrationRead(
                    task_agent_session_id=outcome.task_agent_session_id,
                    role=outcome.role.value,
                    availability=outcome.availability,
                    unavailable_reason=outcome.unavailable_reason,
                )
                for outcome in message.sessions
            ],
        )
    if isinstance(message, workspace_stream.WorkspaceStreamTelemetryObservation):
        delivery = message.delivery
        return WorkspaceStreamTelemetryObservationRead(
            workspace_id=message.workspace_id,
            task_id=message.task_id,
            task_agent_session_id=message.task_agent_session_id,
            role=message.role.value,
            kind=delivery.kind.value,
            freshness=delivery.freshness.value,
            text=delivery.text,
            truncated=delivery.truncated,
            tool_name=delivery.tool_name,
            tool_call_id=delivery.tool_call_id,
            tool_category=delivery.tool_category,
            duration_ms=delivery.duration_ms,
            iteration=delivery.iteration,
            had_tool_calls=delivery.had_tool_calls,
            tool_call_count=delivery.tool_call_count,
            notice_category=delivery.notice_category,
            notice_reason=delivery.notice_reason,
            error_class=delivery.error_class,
            recoverable=delivery.recoverable,
            turn_usage=_telemetry_usage(delivery.turn_usage),
            cumulative_usage=_telemetry_usage(delivery.cumulative_usage),
            reasoning_tokens=delivery.reasoning_tokens,
            usage_scope=delivery.usage_scope,
        )
    return WorkspaceStreamTelemetryLossRead(
        workspace_id=message.workspace_id,
        task_id=message.task_id,
        task_agent_session_id=message.task_agent_session_id,
        reason=message.reason,
    )


_TELEMETRY_FRAME_OVERHEAD_BYTES: Final[int] = len("event: runtime_telemetry\ndata: \n\n")


def _encoded_telemetry_frame_size(
    message: workspace_stream.WorkspaceStreamTelemetryObservation,
) -> int:
    """The encoded wire size of one telemetry observation frame.

    Measured on the payload projection plus the fixed SSE framing overhead —
    deliberately without building the frame through :func:`_frame_for`, so a
    discarded oversized observation never trips the transport's frame
    accounting.
    """
    return len(_telemetry_payload(message).model_dump_json()) + _TELEMETRY_FRAME_OVERHEAD_BYTES


@router.get(
    _STREAM_PATH,
    operation_id="stream_workspace_updates",
    responses=_STREAM_RESPONSES,
    response_class=StreamingResponse,
)
async def stream_workspace_updates(
    request: Request,
    session: AuthenticatedStreamSession,
    workspace_id: UUID,
    telemetry_task_id: TelemetryTaskInterest = None,
) -> StreamingResponse:
    """Subscribe to one Workspace's authorized live-update stream (issues #399, #422).

    One subscription covers every Task and Repository in the Workspace.
    Authorization is re-proved off the event loop before the response starts;
    concurrent-subscription capacity is admitted atomically before the
    listener consumer is registered or any telemetry resource is allocated
    (issue #429); the consumer is registered and listener readiness is
    positively checked before the initial readiness comment; and the stream
    ends no later than the earlier of the verified credential expiry and the
    fixed maximum lifetime. Termination is silent by design (the stream
    simply ends); the client reconnects and reloads.

    With ``telemetry_task_id`` the stream additionally delivers the optional
    ``runtime_telemetry`` category for the addressed Task. The Task must be
    authorized before the response starts; the presentation interest is then
    acquired in the background and its registration outcome is emitted before
    any telemetry observations.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    listener = request.app.state.notification_listener
    capacity: WorkspaceStreamCapacityRegistry = request.app.state.workspace_stream_capacity
    # The open-time preflight (off the event loop): the established
    # account-identity and Workspace-ownership checks re-proved before the
    # response starts; typed failures map to the documented HTTP errors.
    await asyncio.to_thread(
        workspace_stream.revalidate_workspace_stream_access,
        pool,
        profile_id=session.profile.id,
        workspace_id=workspace_id,
    )
    if telemetry_task_id is not None:
        # The Task-interest authorization happens strictly before the HTTP
        # response starts and before any runtime access; absent/foreign Tasks
        # keep the uniform not-found semantics.
        await asyncio.to_thread(
            workspace_stream.authorize_workspace_stream_task,
            pool,
            profile_id=session.profile.id,
            workspace_id=workspace_id,
            task_id=telemetry_task_id,
        )
    # Concurrent-subscription capacity admission (issue #429): both
    # configurable maxima are acquired atomically here — strictly before the
    # listener consumer is registered and before any telemetry presentation
    # resource is allocated. Profile exhaustion is the documented 429;
    # process exhaustion the documented 503.
    try:
        reservation = capacity.acquire(profile_id=session.profile.id)
    except WorkspaceStreamProcessCapacityExhausted as exhausted:
        raise HTTPException(status_code=503, detail=str(exhausted)) from None
    except WorkspaceStreamProfileCapacityExhausted as exhausted:
        raise HTTPException(status_code=429, detail=str(exhausted)) from None
    # From here every exit path releases through the ONE idempotent cleanup
    # ownership boundary (issue #429): handler-side on any setup failure
    # below, and — once the response is constructed — in the response
    # wrapper's finally, covering normal termination, client disconnect,
    # cancellation, shutdown, and exits before stream iteration starts.
    resources = _WorkspaceStreamResources(reservation=reservation, listener=listener)
    try:
        # Honest live-stream readiness: an unavailable listener fails closed
        # instead of reporting a healthy live stream. Readiness is checked
        # strictly before registration and the readiness comment.
        if not listener.ready:
            raise IntegrationNotConfiguredError(
                "the live Workspace update stream is not available in this serving process"
            )
        # The hard termination deadline: the earlier of the verified credential
        # expiry and the fixed maximum stream lifetime (issue #399).
        deadline = workspace_stream.stream_deadline(
            session.expires_at,
            now=_utcnow(),
            max_lifetime_seconds=workspace_stream.STREAM_MAX_LIFETIME_SECONDS,
        )
        wake = asyncio.Event()
        subscription = WorkspaceStreamSubscription(
            workspace_id=workspace_id,
            schedule_wake=_bind_wake(wake),
            current_generation=lambda: listener.generation,
            staging_depth=workspace_stream.STREAM_STAGING_BUFFER_DEPTH,
        )
        resources.attach_subscription(subscription)
        # Registration precedes the response and the readiness comment: no
        # healthy stream is ever reported without a live consumer.
        registration: NotificationConsumerRegistration = listener.register_consumer(
            subscription.on_listener_event
        )
        resources.attach_registration(registration)
        # The registration raced the listener's health: recheck readiness and the
        # subscription's terminal facts before any readiness signal. A listener
        # that lost readiness, or a subscription already invalidated between the
        # registration and here (a loss or overflow landed first), fails closed
        # as 503 — the readiness comment is never emitted for a dead stream and
        # the owned resources are released through the cleanup boundary.
        if not listener.ready or subscription.terminal is not None:
            raise IntegrationNotConfiguredError(
                "the live Workspace update stream is not available in this serving process"
            )
        # Optional telemetry engine (issue #422): the Task interest was already
        # authorized above; the acquisition itself runs in the background on the
        # engine's dedicated worker and is never awaited by the stream loop.
        engine = None
        if telemetry_task_id is not None:
            host = getattr(request.app.state, "detached_turn_observer", None)
            engine = workspace_stream.WorkspaceStreamTelemetryEngine(
                host=host,
                profile_id=session.profile.id,
                workspace_id=workspace_id,
                task_id=telemetry_task_id,
            )
            resources.attach_engine(engine)
            engine.start_acquisition()
    except BaseException:
        # Setup failed at any point after the capacity reservation: release
        # the whole owned bundle idempotently and propagate the typed
        # transport outcome (issue #429).
        resources.release()
        raise
    return _BoundedStreamResponse(
        resources,
        _stream_events(
            pool=pool,
            subscription=subscription,
            listener=listener,
            profile_id=session.profile.id,
            workspace_id=workspace_id,
            deadline=deadline,
            wake=wake,
            heartbeat_interval=_HEARTBEAT_INTERVAL_SECONDS,
            revalidation_interval=workspace_stream.STREAM_REVALIDATION_INTERVAL_SECONDS,
            drain_batch_cap=_MAX_DRAIN_BATCHES_PER_CYCLE,
            engine=engine,
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
    )


async def _stream_events(
    *,
    pool: Any,
    subscription: WorkspaceStreamSubscription,
    listener: Any,
    profile_id: UUID,
    workspace_id: UUID,
    deadline: datetime,
    wake: asyncio.Event,
    heartbeat_interval: float,
    revalidation_interval: float,
    drain_batch_cap: int,
    engine: workspace_stream.WorkspaceStreamTelemetryEngine | None = None,
) -> AsyncIterator[str]:
    """Run one authorized stream to its termination (issues #399, #422).

    Drains the subscription's bounded staging buffer terminal-first, frames
    the named application message kinds (``workflow_event``, ``data_changed``
    and, with an optional telemetry engine, ``runtime_telemetry``), emits
    comment-line heartbeats, and re-proves access on the fixed bounded
    cadence — including on quiet streams. Enforcement is volume-independent:
    the deadline and the authorization revalidation run at the top of every
    bounded drain cycle, and every emitted frame is re-checked against the
    deadline and the subscription's terminal facts, so sustained delivery or
    a slow consumer can never carry an already-drained batch past credential
    expiry or past a known invalidation. Telemetry is consumed non-blockingly
    (bounded outstanding pull work on the engine's own worker), so optional
    telemetry can never stall G4 delivery or enforcement. Termination is the
    generator ending: the deadline (credential expiry or maximum lifetime), a
    listener-loss or overflow terminal fact, or any typed revalidation
    failure. Cleanup is NOT owned here: the ONE idempotent cleanup ownership
    boundary (issue #429) releases the listener consumer, the subscription,
    the telemetry engine, and the capacity reservation on every exit path —
    including client disconnect, cancellation, shutdown, and exits before
    stream iteration starts.
    """
    try:
        # Readiness is re-checked before the comment: an invalidated
        # subscription (defense in depth behind the route's post-registration
        # recheck) never reports a healthy live stream.
        if subscription.terminal is not None or not listener.ready:
            return
        # Transport-level readiness: strictly after registration on a
        # positively ready listener, before any application message. No
        # replay exists before or after it.
        yield _READY_COMMENT
        next_heartbeat = _utcnow() + timedelta(seconds=heartbeat_interval)
        next_revalidation = _utcnow() + timedelta(seconds=revalidation_interval)
        next_telemetry = (
            _utcnow() + timedelta(seconds=workspace_stream.TELEMETRY_PULL_INTERVAL_SECONDS)
            if engine is not None
            else None
        )
        while True:
            # The per-cycle enforcement checkpoint: deadline first, then the
            # fixed-cadence re-proof — both effective regardless of
            # notification volume because the drain below is bounded.
            now = _utcnow()
            if now >= deadline:
                return
            if now >= next_revalidation:
                # The fixed-cadence re-proof (off the event loop), including
                # on quiet streams; a typed failure terminates the stream.
                await asyncio.to_thread(
                    workspace_stream.revalidate_workspace_stream_access,
                    pool,
                    profile_id=profile_id,
                    workspace_id=workspace_id,
                )
                next_revalidation = now + timedelta(seconds=revalidation_interval)
            # Bounded drain: at most ``drain_batch_cap`` batches per cycle so
            # the enforcement checkpoint above is always reached.
            for _ in range(drain_batch_cap):
                terminal, batch = subscription.take_batch()
                if terminal is not None:
                    return
                if not batch:
                    break
                messages = await asyncio.to_thread(
                    workspace_stream.project_stream_batch,
                    pool,
                    profile_id=profile_id,
                    workspace_id=workspace_id,
                    batch=batch,
                )
                for message in messages:
                    # Per-frame re-check: an already-drained batch never
                    # emits past credential expiry or a known invalidation.
                    if _utcnow() >= deadline or subscription.terminal is not None:
                        return
                    yield _frame_for(message)
            # Optional telemetry step (issue #422): non-blocking only. The
            # pull is submitted to the engine's own worker when its single
            # slot is free; completed results are consumed with a per-cycle
            # frame cap. The loop never awaits telemetry, so a slow or
            # stalled drain cannot delay G4 delivery or enforcement.
            if engine is not None:
                engine.schedule_pull()
                telemetry_registration, telemetry_messages = engine.poll(
                    max_frames=workspace_stream.TELEMETRY_MAX_FRAMES_PER_CYCLE
                )
                if telemetry_registration is not None:
                    # The registration outcome precedes the interest's
                    # observations and is subject to the same per-frame
                    # deadline/terminal checks as every other frame.
                    if _utcnow() >= deadline or subscription.terminal is not None:
                        return
                    yield _frame_for(telemetry_registration)
                # The transport bounds for staged telemetry (issue #422),
                # enforced per message with framing kept adjacent to the
                # yield — an emitted frame is never separated from its
                # emission by another enforcement check:
                # - Invalidation: an already-polled observation whose
                #   interest became invalid after the poll is suppressed —
                #   the scoped loss notification carries the invalidation,
                #   never the stale evidence behind it.
                # - Encoded-frame size: an observation whose encoded
                #   ``runtime_telemetry`` frame would exceed the fixed
                #   maximum is discarded — never truncated into fabricated
                #   evidence — together with every other pending observation
                #   of the same scope; the interest is retired and exactly
                #   one scoped overflow loss is emitted for it.
                overflow_reported_scopes: set[UUID] = set()
                for telemetry_message in telemetry_messages:
                    if _utcnow() >= deadline or subscription.terminal is not None:
                        return
                    if isinstance(
                        telemetry_message, workspace_stream.WorkspaceStreamTelemetryObservation
                    ):
                        if not engine.is_scope_live(telemetry_message.task_agent_session_id):
                            continue
                        if (
                            _encoded_telemetry_frame_size(telemetry_message)
                            > workspace_stream.TELEMETRY_MAX_ENCODED_FRAME_BYTES
                        ):
                            if telemetry_message.task_agent_session_id not in (
                                overflow_reported_scopes
                            ):
                                overflow_reported_scopes.add(
                                    telemetry_message.task_agent_session_id
                                )
                                engine.retire_scope(telemetry_message.task_agent_session_id)
                                yield _frame_for(
                                    workspace_stream.WorkspaceStreamTelemetryLoss(
                                        workspace_id=telemetry_message.workspace_id,
                                        task_id=telemetry_message.task_id,
                                        task_agent_session_id=(
                                            telemetry_message.task_agent_session_id
                                        ),
                                        reason=(
                                            workspace_stream.TelemetryDeliveryLossReason.OVERFLOW.value
                                        ),
                                    )
                                )
                            continue
                    yield _frame_for(telemetry_message)
            # Bounded wait: the next wake, heartbeat, revalidation, telemetry
            # cadence, or the deadline — whichever comes first.
            wait_until = min(next_heartbeat, next_revalidation, deadline)
            if next_telemetry is not None:
                wait_until = min(wait_until, next_telemetry)
            remaining = (wait_until - _utcnow()).total_seconds()
            if remaining > 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(wake.wait(), timeout=remaining)
            wake.clear()
            now = _utcnow()
            if now >= next_heartbeat:
                yield _HEARTBEAT_COMMENT
                next_heartbeat = now + timedelta(seconds=heartbeat_interval)
            if next_telemetry is not None and now >= next_telemetry:
                next_telemetry = now + timedelta(
                    seconds=workspace_stream.TELEMETRY_PULL_INTERVAL_SECONDS
                )
    except ApplicationError:
        # Access/identity loss and every other typed application failure
        # terminate the affected stream only; the client reconnects. The
        # owned resource bundle is released by the ONE cleanup ownership
        # boundary in the response wrapper (issue #429), never here.
        return
