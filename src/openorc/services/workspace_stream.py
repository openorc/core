"""Authorized Workspace live-update stream services (issue #399, G4c).

The subscription policy behind the one authorized Workspace SSE live-update
endpoint: Owner-authorized access re-proof, Workspace-scoped delivery of
G4a's transient internal notification hints as the two public stream message
kinds, the bounded per-client handoff from the listener's dispatcher thread
into the serving event loop, and the stream's termination policy. All of it
is downstream of the notifications boundary, which deliberately owns no
browser transport, no authorization, and no per-client state.

Boundary facts this module owns:

- Notifications are internal hints, never authorization input. Every hint is
  scoped to the already-authorized Workspace, checked for delivery-generation
  currentness, and mapped onto the two named public message kinds:
  ``workflow_event`` (the hinted durable audit fact re-read through the
  focused authorized G2c read — never the raw notification, never raw rows or
  context) and ``data_changed`` (the identifier-only invalidation hint passed
  through the closed resource vocabulary, deletion-agnostic: the resource
  does not need to still exist to receive a correctly scoped invalidation).
- The thread-to-asyncio handoff is bounded end to end. One bounded staging
  buffer per subscription — the per-client buffer itself, with no second
  queue anywhere in the path — plus at most one pending wake handoff per
  subscription (a flag re-arms only when the buffer drains empty) means
  pending delivery callbacks can never accumulate ahead of the buffer's
  overflow protection. Overflow and listener loss are terminal facts recorded
  synchronously in the delivering thread and checked before staged data on
  every drain, so closing the affected subscription is never delayed behind
  accumulated notifications. The consumer callback stays non-blocking and
  O(1): scope and currentness checks, one bounded append, one coalesced wake.
  Only the affected subscription closes on overflow (reconnect starts over);
  the shared listener dispatcher and every other consumer are unaffected.
- Termination policy: a stream ends no later than the earlier of the verified
  credential expiry (the principal's verified ``exp``, surfaced by the #52
  authentication boundary) and a fixed, non-configurable maximum stream
  lifetime; and on any lost revalidation — the fixed-cadence re-proof composes
  the established FK-backed account-identity check (``ensure_profile``) with
  Workspace ownership (``require_profile_workspace``), including on quiet
  streams. Authorization is never inferred from a prior notification, and no
  mid-stream token re-verification or refresh mechanism exists: the client's
  documented reconnect is the credential-renewal path.
- Delivery is best-effort by design: messages may be lost, duplicated, or
  reordered; there is no replay, cursor, sequence ID, acknowledgement, or
  subscriber state. Durable reads through the existing G1/G2 APIs remain
  authoritative.

Consumer failures are contained per subscription and never affect the shared
listener, other consumers, or any committed work; stream delivery has no
Level 2/3 operational-failure path.
"""

from __future__ import annotations

import contextlib
import logging
import threading
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final, Protocol
from uuid import UUID

from psycopg import errors as psycopg_errors

from openorc.adapters.agent_runtime.telemetry import TelemetryEventKind
from openorc.domain.connections import WorkflowRole
from openorc.notifications.contract import (
    DataChangedNotification,
    NotificationMessage,
    WorkflowEventNotification,
)
from openorc.notifications.listener import (
    NotificationConsumerEvent,
    NotificationDelivery,
    NotificationDeliveryLost,
)
from openorc.persistence.ownership import ensure_profile
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import AuthenticationError, InvalidCommandError, NotFoundError
from openorc.services.event_reads import (
    PublicWorkflowEvent,
    read_workflow_event_for_owner,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.task_detached_turn_observation import (
    PresentationDelivery,
    PresentationInterestStatus,
    TaskPresentationInterestAcquisition,
)
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import (
    require_profile_workspace,
    require_workspace_task,
)

__all__ = [
    "STREAM_MAX_LIFETIME_SECONDS",
    "STREAM_REVALIDATION_INTERVAL_SECONDS",
    "STREAM_STAGING_BUFFER_DEPTH",
    "TELEMETRY_MAX_ENCODED_FRAME_BYTES",
    "TELEMETRY_MAX_FRAMES_PER_CYCLE",
    "TELEMETRY_PULL_INTERVAL_SECONDS",
    "TELEMETRY_STAGING_DEPTH",
    "TelemetryDeliveryLossReason",
    "TelemetryInterestHandle",
    "TelemetryInterestHost",
    "TelemetryRegistrationSessionOutcome",
    "WorkspaceStreamDataChanged",
    "WorkspaceStreamMessage",
    "WorkspaceStreamSubscription",
    "WorkspaceStreamTelemetryEngine",
    "WorkspaceStreamTelemetryLoss",
    "WorkspaceStreamTelemetryMessage",
    "WorkspaceStreamTelemetryObservation",
    "WorkspaceStreamTelemetryRegistration",
    "WorkspaceStreamTermination",
    "WorkspaceStreamWorkflowEvent",
    "authorize_workspace_stream_task",
    "project_stream_batch",
    "revalidate_workspace_stream_access",
    "stream_deadline",
]

# Fixed, non-configurable stream bounds (issue #399). There are deliberately
# no environment knobs: the maximum stream lifetime is the deployment-
# appropriate ceiling that additionally bounds every stream by its verified
# credential expiry, the revalidation cadence re-proofs access on quiet
# streams, and the staging depth is the complete per-client buffering bound.
STREAM_MAX_LIFETIME_SECONDS: Final[float] = 900.0
STREAM_REVALIDATION_INTERVAL_SECONDS: Final[float] = 60.0
STREAM_STAGING_BUFFER_DEPTH: Final[int] = 64

# Fixed, non-configurable optional-telemetry bounds (issue #422). There are
# deliberately no environment knobs: the pull cadence arranges bounded,
# reasonably prompt drain opportunities even on quiet G4 streams (draining
# in-memory presentation consumers, never polling the native runtime), the
# staging depth is the complete transient telemetry buffering bound per
# stream, the per-cycle frame cap keeps sustained telemetry from dominating a
# single enforcement cycle, and the encoded-frame bound caps every emitted
# telemetry frame (an oversized observation is discarded and reported as a
# scoped overflow loss, never truncated into fabricated evidence).
TELEMETRY_PULL_INTERVAL_SECONDS: Final[float] = 1.0
TELEMETRY_STAGING_DEPTH: Final[int] = 32
TELEMETRY_MAX_FRAMES_PER_CYCLE: Final[int] = 8
TELEMETRY_MAX_ENCODED_FRAME_BYTES: Final[int] = 16384

_CurrentGeneration = Callable[[], int]
_ScheduleWake = Callable[[], None]

logger = logging.getLogger(__name__)


class WorkspaceStreamTermination(StrEnum):
    """The closed terminal-fact vocabulary for one stream subscription.

    The reason is a safe diagnostic for the owning process only — it is never
    a third application message on the wire: the stream simply ends and the
    client reconnects.
    """

    CREDENTIAL_EXPIRED = "credential_expired"
    LIFETIME_ELAPSED = "lifetime_elapsed"
    DELIVERY_LOST = "delivery_lost"
    BUFFER_OVERFLOW = "buffer_overflow"
    ACCESS_LOST = "access_lost"
    ACCOUNT_UNAVAILABLE = "account_unavailable"


@dataclass(frozen=True, slots=True)
class WorkspaceStreamWorkflowEvent:
    """One resolved public WorkflowEvent audit fact for the live stream.

    The exact G2c public projection (safe allowlisted context included) of
    the hinted durable event — never the notification itself.
    """

    event: PublicWorkflowEvent


@dataclass(frozen=True, slots=True)
class WorkspaceStreamDataChanged:
    """One identifier-only invalidation hint for the live stream.

    The closed resource vocabulary and internal UUID identities pass through
    exactly as published by G4b; the workspace resource's ID equals the
    Workspace ID and the role_binding resource ID is the binding row's own
    identity (or the broader Workspace hint as published).
    """

    workspace_id: UUID
    resource_type: str
    resource_id: UUID


WorkspaceStreamMessage = WorkspaceStreamWorkflowEvent | WorkspaceStreamDataChanged


def stream_deadline(
    expires_at: datetime, *, now: datetime, max_lifetime_seconds: float
) -> datetime:
    """Return the stream's hard termination deadline (issue #399).

    The earlier of the verified credential expiry and the fixed maximum
    stream lifetime: a stream never outlives its credential, and never runs
    past the deployment-appropriate ceiling. Both instants must be
    timezone-aware; a non-UTC expiry is normalized.
    """
    expiry_utc = _require_aware_instant(expires_at, "the credential expiry")
    now_utc = _require_aware_instant(now, "the current instant")
    if (
        isinstance(max_lifetime_seconds, bool)
        or not isinstance(max_lifetime_seconds, (int, float))
        or max_lifetime_seconds <= 0
    ):
        raise InvalidCommandError("the maximum stream lifetime must be a positive number")
    lifetime_deadline = now_utc + timedelta(seconds=max_lifetime_seconds)
    return min(expiry_utc, lifetime_deadline)


def revalidate_workspace_stream_access(
    pool: DatabasePool, *, profile_id: UUID, workspace_id: UUID
) -> None:
    """Re-prove account identity and Workspace ownership for a live stream.

    The stream's bounded-cadence revalidation (and its open-time preflight)
    composes the two established authorization checks and nothing else: the
    FK-backed account-identity boundary — a deleted Auth account fails closed
    exactly as at authentication time — and the Workspace ownership resolver.
    Any failure is the typed application vocabulary and terminates the
    affected stream; a prior notification is never authorization input.
    """
    _require_uuid(profile_id, "profile_id")
    _require_uuid(workspace_id, "workspace_id")
    try:
        ensure_profile(pool, profile_id=profile_id)
    except psycopg_errors.ForeignKeyViolation as exc:
        raise AuthenticationError(
            "authentication failed: the account backing this session no longer exists"
        ) from exc
    require_profile_workspace(pool, profile_id=profile_id, workspace_id=workspace_id)


def project_stream_batch(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    batch: list[NotificationMessage],
) -> list[WorkspaceStreamMessage]:
    """Project one staged hint batch into the public stream messages.

    ``data_changed`` hints map directly onto the public invalidation message
    (deletion-agnostic; the closed vocabulary is already decoded and scoped).
    ``workflow_event`` hints resolve through the focused authorized G2c read —
    the same projection and safe context allowlist the listings serve — and a
    hinted event that no longer resolves (deleted, absent, foreign) is
    omitted, never forwarded raw. The read is the authorization mechanism per
    hinted event; the notification is never trusted as one.
    """
    _require_uuid(profile_id, "profile_id")
    _require_uuid(workspace_id, "workspace_id")
    messages: list[WorkspaceStreamMessage] = []
    for notification in batch:
        if isinstance(notification, DataChangedNotification):
            if notification.workspace_id != workspace_id:
                continue
            messages.append(
                WorkspaceStreamDataChanged(
                    workspace_id=notification.workspace_id,
                    resource_type=notification.resource_type.value,
                    resource_id=notification.resource_id,
                )
            )
            continue
        if isinstance(notification, WorkflowEventNotification):
            if notification.workspace_id != workspace_id:
                continue
            try:
                event = read_workflow_event_for_owner(
                    pool,
                    profile_id=profile_id,
                    workspace_id=workspace_id,
                    workflow_event_id=notification.workflow_event_id,
                )
            except NotFoundError:
                # Deleted, absent, or foreign events are omitted: the stream
                # carries only resolvable authorized audit facts.
                continue
            messages.append(WorkspaceStreamWorkflowEvent(event=event))
    return messages


class WorkspaceStreamSubscription:
    """One authorized per-client subscription bridging the shared listener's
    dispatcher thread into the serving event loop.

    The complete handoff is bounded: deliveries are staged only into the
    bounded per-subscription buffer (the per-client buffer itself — no second
    queue exists in the path), and at most one wake handoff is pending at any
    time (the flag re-arms only when the buffer drains empty), so pending
    delivery callbacks can never accumulate ahead of the buffer's overflow
    protection. Terminal facts (listener loss, buffer overflow) are recorded
    synchronously in the delivering thread and checked before staged data on
    every drain, so closing the affected subscription is never delayed behind
    accumulated notifications, and the callback never blocks the shared
    dispatcher.

    Foreign-Workspace hints and stale-generation deliveries are dropped at
    the callback: no cross-Workspace fan-out exists even for multiple tabs or
    clients of the same Workspace, and a stale delivery never establishes
    continuity.
    """

    def __init__(
        self,
        *,
        workspace_id: UUID,
        schedule_wake: _ScheduleWake,
        current_generation: _CurrentGeneration,
        staging_depth: int = STREAM_STAGING_BUFFER_DEPTH,
    ) -> None:
        if not isinstance(workspace_id, UUID):
            raise InvalidCommandError("workspace_id must be a UUID")
        if not isinstance(staging_depth, int) or staging_depth < 1:
            raise InvalidCommandError("the staging buffer depth must be a positive integer")
        self._workspace_id = workspace_id
        self._schedule_wake = schedule_wake
        self._current_generation = current_generation
        self._staging_depth = staging_depth
        self._lock = threading.Lock()
        self._staged: list[NotificationMessage] = []
        self._terminal: WorkspaceStreamTermination | None = None
        self._handoff_pending = False
        self._closed = False

    @property
    def workspace_id(self) -> UUID:
        """The subscribed Workspace (the one authorization scope)."""
        return self._workspace_id

    @property
    def terminal(self) -> WorkspaceStreamTermination | None:
        """The recorded terminal fact, if any (a monotone, one-way fact)."""
        with self._lock:
            return self._terminal

    def on_listener_event(self, event: NotificationConsumerEvent) -> None:
        """The registered consumer callback (runs on the listener's thread).

        Never blocks and never raises to the listener: scope and generation
        currentness checks run first, then one bounded append with a coalesced
        wake. Terminal facts — listener loss and buffer overflow — are
        recorded here synchronously so the drain closes the stream without
        waiting behind staged data. A readiness signal is deliberately a
        no-op: open-time readiness is proven by the transport before the
        stream starts, and listener loss owns every invalidation.
        """
        need_wake = False
        try:
            with self._lock:
                if self._closed or self._terminal is not None:
                    return
                if isinstance(event, NotificationDeliveryLost):
                    # The monotone loss fact: terminal immediately, checked
                    # before any staged data at the next drain.
                    self._terminal = WorkspaceStreamTermination.DELIVERY_LOST
                    need_wake = True
                elif isinstance(event, NotificationDelivery):
                    # The documented downstream currentness check: a delivery
                    # is current only while its generation is still the
                    # listener's current generation.
                    if event.generation != self._current_generation():
                        return
                    if event.message.workspace_id != self._workspace_id:
                        return
                    if len(self._staged) >= self._staging_depth:
                        self._terminal = WorkspaceStreamTermination.BUFFER_OVERFLOW
                        need_wake = True
                    else:
                        self._staged.append(event.message)
                        if not self._handoff_pending:
                            self._handoff_pending = True
                            need_wake = True
        finally:
            if need_wake:
                # A closed serving loop (process shutdown) has no wake
                # destination: the response generator is already ending.
                # Contained; the callback still returned.
                with contextlib.suppress(RuntimeError):
                    self._schedule_wake()

    def take_batch(self) -> tuple[WorkspaceStreamTermination | None, list[NotificationMessage]]:
        """Take one drain step (event loop side).

        Returns the terminal fact (if any) together with the atomically
        cleared staged batch; the caller checks the terminal first and never
        emits staged data past it. The pending-wake flag re-arms here, so a
        delivery staged after this take schedules a fresh wake.
        """
        with self._lock:
            self._handoff_pending = False
            batch = self._staged
            self._staged = []
            return self._terminal, batch

    def mark_closed(self) -> None:
        """Mark the subscription closed (cleanup; the transport unregisters it).

        Late listener-thread deliveries are dropped and the buffer is
        released.
        """
        with self._lock:
            self._closed = True
            self._staged = []


def _require_uuid(value: object, name: str) -> None:
    """Reject a malformed UUID command argument before any work runs."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_aware_instant(value: object, name: str) -> datetime:
    """Require a timezone-aware instant, normalized to UTC (never naive)."""
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.tzinfo.utcoffset(value) is None
    ):
        raise InvalidCommandError(f"{name} must be a timezone-aware timestamp")
    return value.astimezone(UTC)


# --- optional Task telemetry interest (issue #422, G5c) -------------------------


class TelemetryDeliveryLossReason(StrEnum):
    """The closed safe-token vocabulary of scoped telemetry delivery loss.

    Safe machine tokens only. ``task_unavailable`` is the Task-scoped
    outcome of a failed optional acquisition; the other tokens are
    per-session: the G5b2 consumer's own known-loss status, a source
    ``INVALIDATED`` observation (or any other failure that makes the
    interest untrustable), an unexpected retirement, and the transport's
    own bounded staging/encoded-frame overflow.
    """

    KNOWN_LOSS = "known_loss"
    INVALIDATED = "invalidated"
    RETIRED = "retired"
    OVERFLOW = "overflow"
    TASK_UNAVAILABLE = "task_unavailable"


_HOST_UNAVAILABLE_REASON: Final[str] = "host_unavailable"


@dataclass(frozen=True, slots=True)
class TelemetryRegistrationSessionOutcome:
    """One existing Task role session's presentation registration outcome.

    The deliberate projection of the G5b2 ``TaskPresentationSessionOutcome``:
    the internal TaskAgentSession identity, the explicit workflow role, the
    registered/unavailable availability, and — for an unavailable outcome —
    exactly one safe machine reason from the G5b2 refusal vocabulary. A
    registered outcome never carries a reason; an unavailable outcome never
    carries a handle.
    """

    task_agent_session_id: UUID
    role: WorkflowRole
    availability: str
    unavailable_reason: str | None


@dataclass(frozen=True, slots=True)
class WorkspaceStreamTelemetryRegistration:
    """The Task-scoped presentation registration outcome (issue #422).

    Emitted exactly once per stream after the optional acquisition completes
    and strictly before that interest's observations. ``available=False``
    with a safe Task-level reason covers a missing observation host and a
    failed acquisition (the uniform Task not-found was already excluded by
    the open-time preflight); an available outcome with an empty session
    list is the honest no-session case — no session ID is ever fabricated.
    """

    workspace_id: UUID
    task_id: UUID
    available: bool
    task_unavailable_reason: str | None
    sessions: tuple[TelemetryRegistrationSessionOutcome, ...]


@dataclass(frozen=True, slots=True)
class WorkspaceStreamTelemetryObservation:
    """One drained neutral presentation observation for the live stream.

    The G5b2 ``PresentationDelivery`` verbatim — the neutral internal
    identity plus the safe observational content — bound to its Task scope.
    Nothing opaque, native, or external is carried.
    """

    workspace_id: UUID
    task_id: UUID
    task_agent_session_id: UUID
    role: WorkflowRole
    delivery: PresentationDelivery


@dataclass(frozen=True, slots=True)
class WorkspaceStreamTelemetryLoss:
    """One scoped presentation loss/unavailable outcome (issue #422).

    ``task_agent_session_id=None`` is the Task-scoped case (a failed
    optional acquisition). A per-session loss never carries the discarded
    evidence and never discloses unauthorized session details.
    """

    workspace_id: UUID
    task_id: UUID
    task_agent_session_id: UUID | None
    reason: str


WorkspaceStreamTelemetryMessage = (
    WorkspaceStreamTelemetryRegistration
    | WorkspaceStreamTelemetryObservation
    | WorkspaceStreamTelemetryLoss
)


class TelemetryInterestHandle(Protocol):
    """The duck-typed G5b2 per-consumer handle the engine pulls from."""

    task_agent_session_id: UUID
    role: WorkflowRole

    def drain(self) -> Sequence[PresentationDelivery]:
        """Drain this consumer's bounded buffered observations."""
        ...

    def status(self) -> PresentationInterestStatus:
        """Return the handle's lifecycle status for consumer bookkeeping."""
        ...

    def release(self) -> None:
        """Release exactly this consumer's interest; idempotent."""
        ...


class TelemetryInterestHost(Protocol):
    """The duck-typed G5b2 host entry the engine acquires interest through."""

    def acquire_task_presentation_interest(
        self, *, profile_id: UUID, workspace_id: UUID, task_id: UUID
    ) -> TaskPresentationInterestAcquisition:
        """Acquire bounded Task-scoped presentation interest for its Owner."""
        ...


def authorize_workspace_stream_task(
    pool: DatabasePool, *, profile_id: UUID, workspace_id: UUID, task_id: UUID
) -> None:
    """Authorize the optional telemetry Task interest before a stream starts.

    The open-time Task-interest preflight (issue #422): one short transaction
    composing the same established account-operational barrier and the exact
    authenticated Owner Workspace/Task scope the G5b2 acquisition re-proves.
    Absent and foreign Tasks keep the uniform not-found semantics; the
    stream's own Workspace revalidation is unchanged and separate.
    """
    _require_uuid(profile_id, "profile_id")
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(task_id, "task_id")
    with composed_transaction(pool) as transaction_pool:
        require_account_operational(transaction_pool, profile_id=profile_id)
        require_workspace_task(
            transaction_pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
        )


class WorkspaceStreamTelemetryEngine:
    """One stream's optional telemetry pull state (issue #422, G5c).

    The transport-side consumer of the merged G5b2 pull-based presentation
    interface. It owns exactly one bounded pull worker of its own — a
    single-worker executor created per stream — so optional telemetry work
    (the acquisition, the drains, and the blocking idempotent releases, all
    of which may perform database or connection I/O) can never queue behind,
    exhaust, or wait on the shared execution resources G4's own off-loop
    work uses across concurrent subscriptions.

    The event loop never awaits telemetry: every operation the loop calls is
    non-blocking and in-memory. At most ONE pull is outstanding per stream
    at any time — a bounded count of calls is not a bound on their duration,
    so a slow or stalled drain occupies the single slot and the loop simply
    continues: G4 delivery, heartbeats, the revalidation cadence, and
    deadline enforcement run every cycle regardless of telemetry state.
    Completed pull results land in a bounded staging list; the loop consumes
    at most a fixed number of frames per cycle, and overflow of the staging
    bound applies the scoped invalidation boundary: the affected pending
    evidence is discarded, a scoped overflow loss is reported and the
    affected interest is retired instead of buffering without bound. No
    unbounded tasks or callbacks ever accumulate ahead of the buffer.

    Lifecycle and ownership: the optional acquisition is started once; its
    registered handles are tracked in this engine and released — off the
    event loop, on the engine's own worker — on every exit path, including a
    stream that ends while the acquisition is still outstanding (a
    late-completing acquisition releases its own handles when it observes
    the closed engine). Release is the G5b2 idempotent per-consumer release:
    only this stream's handles are ever touched; operational consumers and
    other consumers of the same session are never disturbed.

    Telemetry never touches workflow state: no durable record, no Level 2/3
    operational path, no cost evaluation, no second observer, and no
    PostgreSQL telemetry notification exists.
    """

    def __init__(
        self,
        *,
        host: TelemetryInterestHost | None,
        profile_id: UUID,
        workspace_id: UUID,
        task_id: UUID,
    ) -> None:
        _require_uuid(profile_id, "profile_id")
        _require_uuid(workspace_id, "workspace_id")
        _require_uuid(task_id, "task_id")
        self._host = host
        self._profile_id = profile_id
        self._workspace_id = workspace_id
        self._task_id = task_id
        self._lock = threading.Lock()
        self._closed = False
        self._acquisition_started = False
        self._registration: WorkspaceStreamTelemetryRegistration | None = None
        self._registration_pending = False
        self._handles: list[TelemetryInterestHandle] = []
        self._pull_outstanding = False
        self._staged: list[WorkspaceStreamTelemetryMessage] = []
        self._retired_scopes: set[UUID] = set()
        # A single dedicated worker is the whole per-stream telemetry bound;
        # CPython spawns the thread lazily on the first submission.
        self._executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="openorc-stream-telemetry"
        )

    @property
    def task_id(self) -> UUID:
        """The one Task this stream's optional telemetry interest is bound to."""
        return self._task_id

    def start_acquisition(self) -> None:
        """Start the one optional Task-scoped acquisition (non-blocking).

        A missing observation host is reported immediately as the honest
        all-unavailable registration outcome — G4 is unaffected and no
        runtime is ever accessed.
        """
        with self._lock:
            if self._closed or self._acquisition_started:
                return
            self._acquisition_started = True
            host = self._host
        if host is None:
            with self._lock:
                if self._closed:
                    return
                self._registration = WorkspaceStreamTelemetryRegistration(
                    workspace_id=self._workspace_id,
                    task_id=self._task_id,
                    available=False,
                    task_unavailable_reason=_HOST_UNAVAILABLE_REASON,
                    sessions=(),
                )
                self._registration_pending = True
            return
        try:
            self._executor.submit(self._acquire, host)
        except RuntimeError:  # pragma: no cover - only post-close misuse
            with self._lock:
                self._acquisition_started = False

    def _acquire(self, host: TelemetryInterestHost) -> None:
        """Run the optional acquisition on the engine's worker (issue #422).

        The G5b2 acquisition proves the full authorization itself strictly
        before any runtime access and releases its own handles on an
        internal failure. A typed (or unexpected) failure here is never a
        stream failure: it is reported as the Task-scoped unavailable
        registration outcome, and the stream's own revalidation cadence
        remains the authority for access loss.
        """
        try:
            acquisition = host.acquire_task_presentation_interest(
                profile_id=self._profile_id,
                workspace_id=self._workspace_id,
                task_id=self._task_id,
            )
        except Exception as error:  # noqa: BLE001 - contained optional outcome
            logger.warning(
                "optional telemetry acquisition failed (%s) for task %s",
                type(error).__name__,
                self._task_id,
            )
            with self._lock:
                if self._closed:
                    return
                self._registration = WorkspaceStreamTelemetryRegistration(
                    workspace_id=self._workspace_id,
                    task_id=self._task_id,
                    available=False,
                    task_unavailable_reason=TelemetryDeliveryLossReason.TASK_UNAVAILABLE.value,
                    sessions=(),
                )
                self._registration_pending = True
            return
        outcomes = tuple(
            TelemetryRegistrationSessionOutcome(
                task_agent_session_id=outcome.task_agent_session_id,
                role=outcome.role,
                availability=outcome.availability.value,
                unavailable_reason=(
                    outcome.unavailable_reason.value
                    if outcome.unavailable_reason is not None
                    else None
                ),
            )
            for outcome in acquisition.sessions
        )
        registered = acquisition.registered()
        with self._lock:
            if self._closed:
                # The stream ended while the acquisition was outstanding:
                # every handle it created is released here on this worker.
                for handle in registered:
                    _release_telemetry_handle(handle)
                return
            self._registration = WorkspaceStreamTelemetryRegistration(
                workspace_id=self._workspace_id,
                task_id=self._task_id,
                available=True,
                task_unavailable_reason=None,
                sessions=outcomes,
            )
            self._registration_pending = True
            self._handles = list(registered)

    def schedule_pull(self) -> None:
        """Submit one bounded drain when the single pull slot is free.

        Non-blocking and in-memory; called from the stream loop every cycle.
        A slow or stalled drain simply keeps the slot occupied — nothing is
        queued behind it and the loop never waits for it.
        """
        with self._lock:
            if self._closed or self._pull_outstanding or not self._handles:
                return
            self._pull_outstanding = True
        try:
            self._executor.submit(self._pull_once)
        except RuntimeError:  # pragma: no cover - only post-close misuse
            with self._lock:
                self._pull_outstanding = False

    def _pull_once(self) -> None:
        """Run one bounded drain cycle on the engine's worker (issue #422).

        Each session handle is processed independently: its drain outcome is
        classified and applied under the lock immediately after its own
        drain returns — a known loss on one session is applied at once,
        never deferred behind a subsequent session's slow or stalled drain.
        Late results of a drain whose scope the transport retired while the
        drain was in flight are discarded entirely: retired interest can
        never publish, and stale evidence must not consume staging capacity.
        """
        try:
            with self._lock:
                snapshot = tuple(self._handles)
            for handle in snapshot:
                deliveries, lost = self._drain_one(handle)
                to_release: TelemetryInterestHandle | None = None
                with self._lock:
                    if self._closed:
                        # The stream ended mid-pull: close() already queued
                        # the idempotent release of this handle; the late
                        # results are dropped.
                        return
                    if handle.task_agent_session_id in self._retired_scopes:
                        # The transport retired this scope while the drain
                        # was in flight: discard the late results entirely.
                        continue
                    if lost:
                        to_release = handle
                        if deliveries is not None and any(
                            d.kind is TelemetryEventKind.INVALIDATED for d in deliveries
                        ):
                            reason = TelemetryDeliveryLossReason.INVALIDATED.value
                        elif handle.status() is PresentationInterestStatus.KNOWN_LOSS:
                            reason = TelemetryDeliveryLossReason.KNOWN_LOSS.value
                        else:
                            reason = TelemetryDeliveryLossReason.RETIRED.value
                        self._retire_scope_locked(handle, reason)
                    else:
                        assert deliveries is not None
                        to_release = self._stage_healthy_locked(handle, deliveries)
                if to_release is not None:
                    # Retired interest is released right away: the consumer
                    # is already retired, so this is an idempotent
                    # bookkeeping call — and it stays on this worker, off
                    # the event loop.
                    _release_telemetry_handle(to_release)
        finally:
            with self._lock:
                self._pull_outstanding = False

    def _drain_one(
        self, handle: TelemetryInterestHandle
    ) -> tuple[Sequence[PresentationDelivery] | None, bool]:
        """Drain one handle and classify its outcome (no engine lock held).

        The status is consumed every pull — not only the INVALIDATED
        delivery — so a KNOWN_LOSS or an unexpected retirement is never
        trapped behind discarded content. An unexpected drain failure fails
        closed as a loss; only the safe exception class is ever logged.
        """
        try:
            deliveries = handle.drain()
            status = handle.status()
            lost = (
                any(d.kind is TelemetryEventKind.INVALIDATED for d in deliveries)
                or status is PresentationInterestStatus.KNOWN_LOSS
                or status is PresentationInterestStatus.RELEASED
            )
            return deliveries, lost
        except Exception as error:  # noqa: BLE001 - fail closed, contained
            logger.warning(
                "telemetry drain failed (%s) for task session %s",
                type(error).__name__,
                handle.task_agent_session_id,
            )
            return None, True

    def _stage_healthy_locked(
        self, handle: TelemetryInterestHandle, deliveries: Sequence[PresentationDelivery]
    ) -> TelemetryInterestHandle | None:
        """Stage one handle's healthy deliveries (called under the lock).

        Staged within the bounded staging depth; a transport-side staging
        overflow applies the scoped invalidation boundary — the affected
        pending evidence is discarded and the interest is retired. Returns
        the handle the caller must release when it was retired, else ``None``.
        """
        for delivery in deliveries:
            if len(self._staged) >= TELEMETRY_STAGING_DEPTH:
                self._retire_scope_locked(handle, TelemetryDeliveryLossReason.OVERFLOW.value)
                return handle
            self._staged.append(
                WorkspaceStreamTelemetryObservation(
                    workspace_id=self._workspace_id,
                    task_id=self._task_id,
                    task_agent_session_id=handle.task_agent_session_id,
                    role=handle.role,
                    delivery=delivery,
                )
            )
        return None

    def _discard_scope_observations_locked(self, scope: UUID) -> int | None:
        """Drop every pending observation of one scope (called under the lock).

        Returns the staging index of the first dropped observation (so the
        caller can put the scoped loss exactly where the discarded evidence
        stood), or ``None`` when nothing was pending.
        """
        removed_indices = {
            index
            for index, message in enumerate(self._staged)
            if isinstance(message, WorkspaceStreamTelemetryObservation)
            and message.task_agent_session_id == scope
        }
        if not removed_indices:
            return None
        first = min(removed_indices)
        self._staged = [
            message for index, message in enumerate(self._staged) if index not in removed_indices
        ]
        return first

    def _retire_scope_locked(self, handle: TelemetryInterestHandle, reason: str) -> None:
        """Apply the scoped invalidation boundary (called under the lock).

        The scope is marked retired, the handle leaves the pull set, every
        pending observation of the scope is discarded, and the scoped loss
        notification takes the discarded evidence's place — the loss is
        never staged behind the content it invalidates.
        """
        scope = handle.task_agent_session_id
        self._retired_scopes.add(scope)
        self._handles = [h for h in self._handles if h is not handle]
        first = self._discard_scope_observations_locked(scope)
        loss = WorkspaceStreamTelemetryLoss(
            workspace_id=self._workspace_id,
            task_id=self._task_id,
            task_agent_session_id=scope,
            reason=reason,
        )
        if first is None:
            self._staged.append(loss)
        else:
            self._staged.insert(first, loss)

    def retire_scope(self, scope: UUID) -> None:
        """Retire one session's interest from the transport side (event loop).

        The encoded-frame overflow boundary (issue #422): the scope is
        marked retired, its pending observations are discarded silently (the
        transport emits the scoped loss frame itself), and the handle is
        queued for idempotent release on the engine's own worker. Idempotent.
        """
        _require_uuid(scope, "scope")
        handle: TelemetryInterestHandle | None = None
        with self._lock:
            if self._closed or scope in self._retired_scopes:
                return
            self._retired_scopes.add(scope)
            for candidate in self._handles:
                if candidate.task_agent_session_id == scope:
                    handle = candidate
                    break
            if handle is not None:
                self._handles = [h for h in self._handles if h is not handle]
            self._discard_scope_observations_locked(scope)
        if handle is not None:
            try:
                self._executor.submit(_release_telemetry_handle, handle)
            except RuntimeError:  # pragma: no cover - only post-shutdown misuse
                _release_telemetry_handle(handle)

    def is_scope_live(self, scope: UUID) -> bool:
        """Whether one session's interest is still validly delivering.

        The pre-emission check for already-polled observations (issue #422):
        an observation whose scope became retired after it was polled is
        suppressed by the transport — the scoped loss message carries the
        invalidation, never the stale evidence behind it.
        """
        with self._lock:
            return not self._closed and scope not in self._retired_scopes

    def poll(
        self, *, max_frames: int
    ) -> tuple[
        WorkspaceStreamTelemetryRegistration | None,
        list[WorkspaceStreamTelemetryMessage],
    ]:
        """Non-blockingly consume the staged telemetry outcomes (event loop).

        The registration outcome is returned exactly once, strictly before
        any of this interest's observations; the staged messages are
        returned bounded by ``max_frames`` with the remainder kept for the
        next cycle, so sustained telemetry can never dominate a single
        enforcement cycle.
        """
        if max_frames < 1:
            raise InvalidCommandError("max_frames must be a positive integer")
        with self._lock:
            registration: WorkspaceStreamTelemetryRegistration | None = None
            if self._registration_pending and self._registration is not None:
                registration = self._registration
                self._registration_pending = False
            messages = self._staged[:max_frames]
            del self._staged[: len(messages)]
            # Defense in depth for the invalidation boundary (issue #422):
            # an observation is never handed out for a scope whose interest
            # is already retired, nor one that shares its poll batch with
            # that scope's loss notification.
            loss_scopes = {
                message.task_agent_session_id
                for message in messages
                if isinstance(message, WorkspaceStreamTelemetryLoss)
                and message.task_agent_session_id is not None
            }
            messages = [
                message
                for message in messages
                if not (
                    isinstance(message, WorkspaceStreamTelemetryObservation)
                    and (
                        message.task_agent_session_id in loss_scopes
                        or message.task_agent_session_id in self._retired_scopes
                    )
                )
            ]
        return registration, messages

    def close(self) -> None:
        """Close the engine and release every handle (non-blocking).

        Called on every stream exit path from the event loop: the closed
        fact is recorded immediately (no further pulls are scheduled and no
        further results are staged), the currently tracked handles are
        queued for idempotent release on the engine's own worker — behind
        any outstanding drain, which the single-worker bound serializes —
        and the executor is shut down without waiting, so a slow or stalled
        optional drain can never delay the stream's teardown. A
        late-completing acquisition observes the closed fact on the worker
        and releases its own handles there.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            handles = self._handles
            self._handles = []
            self._staged = []
            self._registration_pending = False
            self._retired_scopes.clear()
        for handle in handles:
            try:
                self._executor.submit(_release_telemetry_handle, handle)
            except RuntimeError:  # pragma: no cover - only post-shutdown misuse
                _release_telemetry_handle(handle)
        self._executor.shutdown(wait=False)


def _release_telemetry_handle(handle: TelemetryInterestHandle) -> None:
    """Release one G5b2 consumer handle; idempotent and best-effort.

    Runs only on the engine's own worker: the release is lock-coordinated
    and may drop a presentation-created Connection attachment (external
    I/O), so it never runs on the serving event loop.
    """
    try:
        handle.release()
    except Exception as error:  # noqa: BLE001 - best-effort teardown
        logger.warning(
            "telemetry interest release failed (%s) for task session %s",
            type(error).__name__,
            handle.task_agent_session_id,
        )
