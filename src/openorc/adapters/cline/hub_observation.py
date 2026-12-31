"""The Cline detached-turn observation source (detached agent turns,
issues #323/#348).

The Cline integration's implementation of the runtime-neutral observation
source port (:class:`openorc.services.task_detached_turn_observation.DetachedTurnObservationSource`)
and of the neutral evidence-classification seam behind it. It owns the
per-connection Hub attachment lifecycle, the exact-session Hub
subscriptions, the wrapping of each delivered Hub envelope into an opaque
native evidence carrier, the bounded status-only ``run.list`` consultations,
and — through :mod:`openorc.adapters.cline.hub_projection` — the native
interpretation of which evidence proves or counters an admitted turn.
Shared application code consumes only the neutral evidence envelopes and
verdicts; no Hub payload, event name, status token, or identity comparison
crosses this boundary upward.

The exact-session observation (issue #341, as amended by issue #444) also
subscribes the session's live event stream beside its Hub run stream. Each
native session event is projected exactly ONCE through the shared pinned-SDK
projection (:mod:`openorc.adapters.cline.activity`, issue #446), and the
resulting typed observations drive both consumers: only one content-free
neutral operational envelope is delivered — that a usage signal arrived
(``TURN_USAGE``), the cost path's cumulative re-read trigger — while the
same observations feed the bounded presentation conversion. Every kind,
tool name, commentary, and payload detail stays inside this integration.
The bounded cumulative usage consultation (``consult_session_usage``) reads
the runtime's session-wide aggregate through the already-attached backend
and exposes only the sanitized neutral reading — the same aggregate-only
cost rule the presentation snapshot projection applies.

Failures of the source's own bounded transport mechanics surface as the
neutral :class:`DetachedTurnObservationSourceError` with a safe reason;
unexpected exceptions propagate unchanged.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from typing import Final, Protocol
from uuid import UUID

from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeError,
    AgentRuntimeFailureDetail,
)
from openorc.adapters.agent_runtime.telemetry import BufferedPresentationObservation
from openorc.adapters.cline.activity import (
    ClineActivityKind,
    ClineActivityObservation,
    aggregate_usage_cost_usd,
    project_session_event,
    project_usage_summary,
)
from openorc.adapters.cline.bridge_process import ClineBridgeProcessBackend
from openorc.adapters.cline.classification import classify_backend_failure
from openorc.adapters.cline.contract import ClineSdkBackend
from openorc.adapters.cline.errors import ClineSdkBackendError
from openorc.adapters.cline.hub_projection import (
    classify_hub_run_start,
    classify_hub_run_statuses,
    classify_session_run_activity,
    classify_terminal_hub_run,
    hub_evidence_family,
)
from openorc.adapters.cline.telemetry_live import HeartbeatTracker, project_live
from openorc.adapters.cline.values import (
    ClineHubEvent,
    ClineRemoteConfig,
    ClineSessionEvent,
    JsonObject,
    Subscription,
)
from openorc.domain.detached_turns import (
    DetachedTurnObservationSourceError,
    NativeTurnEvidence,
    ObservationLease,
    ObservedTurnEvidence,
    SessionRunActivityVerdict,
    SessionUsageReading,
    TurnAttribution,
    TurnEvidenceFamily,
    TurnStatusEvidenceVerdict,
    TurnTerminalClassification,
)
from openorc.observability.attributes import (
    RUNTIME_FAILURE_ELAPSED_MS,
    RUNTIME_FAILURE_REASON,
    RUNTIME_FAILURE_STAGE,
)

__all__ = [
    "ClineHubTurnObservationSource",
    "OPENORC_CLIENT_IDENTITY",
]

#: The attaching client's explicit identity on the managed Hub path.
OPENORC_CLIENT_IDENTITY: Final[str] = "openorc-core"

logger = logging.getLogger(__name__)


def _observation_detail_attributes(
    detail: AgentRuntimeFailureDetail | None,
) -> dict[str, str | int]:
    """The bounded structured attributes of one observation-source failure's
    detail (issue #612).

    The observation-refusal path never links the normalized error into any
    surfaced chain, so its safe detail is carried separately here: only the
    positively present stage/reason/elapsed members may appear, everything
    else is omitted. Never delivery or refusal evidence, never authority.
    """
    attributes: dict[str, str | int] = {}
    if detail is not None:
        if detail.operation != "unknown":
            attributes[RUNTIME_FAILURE_STAGE] = detail.operation
        if detail.reason != "unknown":
            attributes[RUNTIME_FAILURE_REASON] = detail.reason
        if detail.elapsed_ms is not None:
            attributes[RUNTIME_FAILURE_ELAPSED_MS] = int(detail.elapsed_ms)
    return attributes


_MAX_OBSERVED_SESSIONS: Final = 256
_MAX_PENDING_PRESENTATION_REGISTRATIONS: Final = 32

_CONNECT_OPERATION: Final[str] = "connect"
_SUBSCRIBE_OPERATION: Final[str] = "subscribe_hub"
_SUBSCRIBE_ACTIVITY_OPERATION: Final[str] = "subscribe"


class _AttachmentInputs(Protocol):
    """The structural view of the neutral attachment inputs the host resolves.

    ``auth_token`` is the current attach token: excluded from every
    representation, error, log, and diagnostic, and consumed only by the
    connect call.
    """

    @property
    def endpoint(self) -> str: ...

    @property
    def auth_token(self) -> str: ...


class _ClineHubEventEvidence(NativeTurnEvidence):
    """Opaque carrier of one delivered Hub event envelope.

    The envelope stays inside the Cline integration: shared application code
    routes the neutral evidence envelope and hands this carrier back to this
    integration's classifier, never inspecting or persisting its contents.
    """

    __slots__ = ("event",)

    def __init__(self, event: ClineHubEvent) -> None:
        self.event = event

    def __repr__(self) -> str:
        return "_ClineHubEventEvidence(<withheld>)"


class _ClineStatusRecordsEvidence(NativeTurnEvidence):
    """Opaque carrier of one status-only ``run.list`` record consultation.

    The records stay inside the Cline integration and are interpreted only
    by this integration's classifier; payload contents never enter
    representations, errors, or logs.
    """

    __slots__ = ("records",)

    def __init__(self, records: list[JsonObject]) -> None:
        self.records = records

    def __repr__(self) -> str:
        return f"_ClineStatusRecordsEvidence({len(self.records)} records)"


class _ClineActivityPulseEvidence(NativeTurnEvidence):
    """Content-free carrier of one qualified activity/usage pulse (issue #341).

    The E6 pulse discipline applies: the carrier proves only that qualified
    model-backed activity (or a usage signal) was observed for the exact
    session — no kind, detail, session, or event content crosses this
    boundary. The observation's own session identity rides the neutral
    envelope; the carrier holds nothing at all.
    """

    __slots__ = ()

    def __repr__(self) -> str:
        return "_ClineActivityPulseEvidence(<content-free>)"


class _OperationalFanout:
    """Replaceable operational consumer, independent of presentation interest."""

    def __init__(self, deliver: Callable[[ObservedTurnEvidence], None] | None) -> None:
        self._lock = threading.Lock()
        self._deliver = deliver

    def set(self, deliver: Callable[[ObservedTurnEvidence], None] | None) -> None:
        with self._lock:
            self._deliver = deliver

    def deliver(self, evidence: ObservedTurnEvidence) -> None:
        with self._lock:
            deliver = self._deliver
        if deliver is not None:
            deliver(evidence)


class _OperationalLease(ObservationLease):
    """One registration token over a shared observation."""

    def __init__(self, shared: _ClineObservationLease, owner: object) -> None:
        self.shared: _ClineObservationLease | None = shared
        self.owner = owner


class _ClineObservationLease:
    """One shared session observation and its independent interests."""

    __slots__ = (
        "activity_subscription",
        "connection_id",
        "external_session_id",
        "fanout",
        "heartbeat",
        "operational_count",
        "presentations",
        "subscription",
        "token",
    )

    def __init__(
        self,
        *,
        connection_id: UUID,
        external_session_id: str,
        subscription: Subscription,
        activity_subscription: Subscription,
        token: object,
        fanout: _OperationalFanout,
    ) -> None:
        self.connection_id = connection_id
        self.external_session_id = external_session_id
        self.subscription: Subscription | None = subscription
        self.activity_subscription: Subscription | None = activity_subscription
        self.heartbeat = HeartbeatTracker(external_session_id)
        self.fanout = fanout
        self.operational_count = 0
        self.presentations: set[BufferedPresentationObservation] = set()
        self.token = token


class _SessionRegistrationLock:
    """One exact-session registration lock with mandatory-registration priority.

    A mandatory (operational) acquisition never waits behind queued optional
    (presentation) acquisitions: it waits only for the current holder, whose
    in-flight external setup cannot be safely interrupted. Optional
    acquisitions additionally wait while a mandatory waiter is pending, so a
    released lock is always handed to pending mandatory interest first.
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._held = False
        self._mandatory_waiting = 0

    def acquire(self, *, mandatory: bool) -> None:
        with self._condition:
            if mandatory:
                self._mandatory_waiting += 1
                try:
                    while self._held:
                        self._condition.wait()
                finally:
                    self._mandatory_waiting -= 1
            else:
                while self._held or self._mandatory_waiting:
                    self._condition.wait()
            self._held = True

    def release(self) -> None:
        with self._condition:
            self._held = False
            self._condition.notify_all()


class _RegistrationLocks:
    """Reference-counted exact-session priority locks, never retained after last use."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: dict[tuple[UUID, str], tuple[_SessionRegistrationLock, int]] = {}

    @contextmanager
    def hold(self, key: tuple[UUID, str], *, mandatory: bool = False) -> Iterator[None]:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                entry = (_SessionRegistrationLock(), 0)
            lock, count = entry
            self._entries[key] = (lock, count + 1)
        try:
            lock.acquire(mandatory=mandatory)
            try:
                yield
            finally:
                lock.release()
        finally:
            with self._lock:
                _, count = self._entries[key]
                if count == 1:
                    del self._entries[key]
                else:
                    self._entries[key] = (lock, count - 1)


class ClineHubTurnObservationSource:
    """The Cline Hub attachment, subscription, and evidence-classification
    source behind the runtime-neutral observation port.

    Constructed once by the regular-mode composition root; construction
    creates no attachment or subscription. Attachments are established
    lazily per Connection on first registration through the neutral
    attachment inputs the host resolves, and shared by that connection's
    observed sessions.
    """

    def __init__(
        self,
        *,
        backend_factory: Callable[[], ClineSdkBackend] = ClineBridgeProcessBackend,
    ) -> None:
        self._backend_factory = backend_factory
        self._lock = threading.Lock()
        self._registration_lock = threading.RLock()
        self._session_registration_locks = _RegistrationLocks()
        self._presentation_registrations = threading.BoundedSemaphore(
            _MAX_PENDING_PRESENTATION_REGISTRATIONS
        )
        self._pending_presentation_sessions = 0
        self._disposed = False
        self._connections: dict[UUID, ClineSdkBackend] = {}
        self._observations: dict[tuple[UUID, str], _ClineObservationLease] = {}

    # --- the attachment lifecycle -------------------------------------------------

    def attach_connection(
        self,
        *,
        connection_id: UUID,
        inputs: _AttachmentInputs,
    ) -> None:
        """Dial the Hub attachment for one connection through its inputs.

        ``inputs`` is the neutral attachment-inputs value the host resolved;
        only its endpoint and token cross here, and the token never enters
        any representation.
        """
        with self._registration_lock:
            self._attach_connection(connection_id=connection_id, inputs=inputs)

    def _attach_connection(self, *, connection_id: UUID, inputs: _AttachmentInputs) -> None:
        with self._lock:
            if self._disposed:
                raise DetachedTurnObservationSourceError(
                    DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                )
            if connection_id in self._connections:
                raise DetachedTurnObservationSourceError(
                    DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                )
        backend = self._backend_factory()
        source_error: DetachedTurnObservationSourceError | None = None
        source_cause: AgentRuntimeError | None = None
        try:
            backend.connect(
                ClineRemoteConfig(
                    endpoint=inputs.endpoint,
                    client_identity=OPENORC_CLIENT_IDENTITY,
                    auth_token=inputs.auth_token,
                )
            )
        except Exception as error:
            try:
                backend.dispose()
            except Exception as dispose_error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation attachment disposal failed (%s)",
                    type(dispose_error).__name__,
                )
            if not isinstance(error, ClineSdkBackendError):
                raise
            source_cause = classify_backend_failure(error, operation=_CONNECT_OPERATION)
            detail = source_cause.failure_detail
            logger.warning(
                "detached-turn observation attachment failed (%s) for connection %s; "
                "runtime_stage=%s runtime_reason=%s",
                type(source_cause).__name__,
                connection_id,
                detail.operation if detail is not None else "unknown",
                detail.reason if detail is not None else "unknown",
                extra=_observation_detail_attributes(detail),
            )
            source_error = DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.ATTACHMENT_FAILED
            )
        if source_error is not None:
            # Raised outside the failing handler with no retained chain:
            # ``__cause__`` and ``__context__`` both stay empty, so the prior
            # observation-refusal classification is preserved — the workflow
            # failure walk can never see the normalized error. The safe
            # observation detail rides the seam's own warning above instead.
            raise source_error from None
        with self._lock:
            if self._disposed:
                doomed = backend
            else:
                self._connections[connection_id] = backend
                doomed = None
        if doomed is not None:
            try:
                doomed.dispose()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation attachment disposal failed (%s)",
                    type(error).__name__,
                )
            raise DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
            )

    def connection_attached(self, connection_id: UUID) -> bool:
        """Whether the connection currently has a live Hub attachment."""
        with self._lock:
            return connection_id in self._connections

    def drop_connection(self, connection_id: UUID) -> None:
        """Release a connection attachment and invalidate its observations."""
        with self._registration_lock:
            self._drop_connection(connection_id)

    def _drop_connection(self, connection_id: UUID) -> None:
        """Discard an unusable Hub attachment and its dead observations.

        The next registration for this connection re-attaches through a
        fresh credential read; the disposed backend owns its dead
        subscriptions, so they are dropped without explicit unsubscribe.
        """
        with self._lock:
            backend = self._connections.pop(connection_id, None)
            for key in [key for key in self._observations if key[0] == connection_id]:
                lease = self._observations.pop(key)
                lease.fanout.set(None)
                lease.subscription = None
                lease.activity_subscription = None
                lease.heartbeat.invalidate()
                for presentation in lease.presentations:
                    presentation.invalidate()
                lease.presentations.clear()
        if backend is not None:
            try:
                backend.dispose()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation attachment disposal failed (%s)",
                    type(error).__name__,
                )

    def dispose(self) -> None:
        """Release all local source resources without touching runtime sessions."""
        with self._registration_lock:
            self._dispose()

    def _dispose(self) -> None:
        """Release every attachment and observation; idempotent and terminal."""
        with self._lock:
            if self._disposed:
                return
            self._disposed = True
            connections = list(self._connections.values())
            self._connections.clear()
            leases = list(self._observations.values())
            self._observations.clear()
        for lease in leases:
            lease.fanout.set(None)
            lease.heartbeat.invalidate()
            for presentation in lease.presentations:
                presentation.invalidate()
            lease.presentations.clear()
            subscription = lease.subscription
            lease.subscription = None
            activity_subscription = lease.activity_subscription
            lease.activity_subscription = None
            if subscription is not None:
                try:
                    subscription.unsubscribe()
                except Exception as error:  # noqa: BLE001 - best-effort teardown
                    logger.warning(
                        "detached-turn observation unsubscribe failed during disposal (%s)",
                        type(error).__name__,
                    )
            if activity_subscription is not None:
                try:
                    activity_subscription.unsubscribe()
                except Exception as error:  # noqa: BLE001 - best-effort teardown
                    logger.warning(
                        "detached-turn observation unsubscribe failed during disposal (%s)",
                        type(error).__name__,
                    )
        for backend in connections:
            try:
                backend.dispose()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation attachment disposal failed during disposal (%s)",
                    type(error).__name__,
                )

    # --- the session observation lifecycle -----------------------------------------

    def observe_session(
        self,
        *,
        connection_id: UUID,
        external_session_id: str,
        deliver: Callable[[ObservedTurnEvidence], None],
    ) -> ObservationLease:
        """Register operational interest, reusing a presentation-only observation."""
        with self._session_registration_locks.hold(
            (connection_id, external_session_id), mandatory=True
        ):
            lease = self._replace_dead_presentation_lease(connection_id, external_session_id)
            with self._lock:
                if lease is not None:
                    if lease.subscription is None or lease.activity_subscription is None:
                        # Defensive: a closed observation is removed from the
                        # registry, so a live operational lease never loses its
                        # handles here. Fail closed rather than reuse unknown
                        # handles; this is a genuine attachment failure.
                        raise DetachedTurnObservationSourceError(
                            DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                        )
                    if lease.operational_count >= 64:
                        raise DetachedTurnObservationSourceError(
                            DetachedTurnObservationSourceError.SUBSCRIPTION_FAILED
                        )
                    handle = _OperationalLease(lease, self)
                    lease.fanout.set(deliver)
                    lease.operational_count += 1
                    return handle
            lease = self._create_observation(
                connection_id=connection_id,
                external_session_id=external_session_id,
                deliver=deliver,
            )
            handle = _OperationalLease(lease, self)
            with self._lock:
                if self._observations.get((connection_id, external_session_id)) is not lease:
                    raise DetachedTurnObservationSourceError(
                        DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                    )
                lease.operational_count = 1
            return handle

    def _replace_dead_presentation_lease(
        self, connection_id: UUID, external_session_id: str
    ) -> _ClineObservationLease | None:
        """Close a dead presentation-only lease so mandatory registration succeeds.

        A stale or failed optional presentation observation — a known hub or
        activity subscription loss, or missing handles — must never refuse the
        mandatory registration and must never implicate the whole Connection
        attachment (whose drop would invalidate unrelated sessions' settlement
        and cost attestation). The dead lease is closed here, invalidating only
        its own presentations, and the mandatory registration establishes a
        fresh observation for the exact session. A genuine fresh-subscription
        failure still surfaces through the normal ``SUBSCRIPTION_FAILED`` path.
        """
        key = (connection_id, external_session_id)
        with self._lock:
            lease = self._observations.get(key)
            dead = (
                lease is not None
                and lease.operational_count == 0
                and (
                    lease.subscription is None
                    or lease.activity_subscription is None
                    or lease.subscription.lost
                    or lease.activity_subscription.lost
                )
            )
        if dead and lease is not None:
            self._close_observation(lease)
            return None
        return lease

    def _create_observation(
        self,
        *,
        connection_id: UUID,
        external_session_id: str,
        deliver: Callable[[ObservedTurnEvidence], None],
    ) -> _ClineObservationLease:
        """Subscribe the exact session's Hub events and live activity, and return its lease.

        The delivered envelopes are this integration's own neutral evidence
        wrapping: only qualified turn observations with their own session
        identity are delivered from the Hub run stream (start and terminal),
        and only content-free qualified activity/usage pulses are delivered
        from the session's live event stream (issue #341), each carrying its
        opaque native carrier.
        """
        backend = self._connection_backend(connection_id)
        token = object()
        fanout = _OperationalFanout(deliver)
        source_error: DetachedTurnObservationSourceError | None = None
        source_cause: AgentRuntimeError | None = None
        try:
            subscription = backend.subscribe_hub(
                external_session_id,
                self._make_delivery_listener(
                    connection_id, external_session_id, fanout.deliver, token
                ),
            )
        except Exception as error:
            if not isinstance(error, ClineSdkBackendError):
                raise
            source_cause = classify_backend_failure(error, operation=_SUBSCRIBE_OPERATION)
            detail = source_cause.failure_detail
            logger.warning(
                "detached-turn observation subscription failed (%s) for session %s; "
                "runtime_stage=%s runtime_reason=%s",
                type(source_cause).__name__,
                external_session_id,
                detail.operation if detail is not None else "unknown",
                detail.reason if detail is not None else "unknown",
                extra=_observation_detail_attributes(detail),
            )
            source_error = DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.SUBSCRIPTION_FAILED
            )
        if source_error is not None:
            # Raised outside the failing handler with no retained chain:
            # ``__cause__`` and ``__context__`` both stay empty, so the prior
            # observation-refusal classification is preserved — the workflow
            # failure walk can never see the normalized error. The safe
            # observation detail rides the seam's own warning above instead.
            raise source_error from None
        subscription_error: DetachedTurnObservationSourceError | None = None
        try:
            activity_subscription = backend.subscribe(
                external_session_id,
                self._make_activity_listener(
                    connection_id, external_session_id, fanout.deliver, token
                ),
            )
        except Exception as error:
            # The hub subscription is released before the refusal: a partially
            # established observation is never left behind.
            try:
                subscription.unsubscribe()
            except Exception as unsubscribe_error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation unsubscribe failed after the activity "
                    "subscription failure (%s) for session %s",
                    type(unsubscribe_error).__name__,
                    external_session_id,
                )
            if not isinstance(error, ClineSdkBackendError):
                raise
            source_cause = classify_backend_failure(error, operation=_SUBSCRIBE_ACTIVITY_OPERATION)
            detail = source_cause.failure_detail
            logger.warning(
                "detached-turn observation activity subscription failed (%s) for "
                "session %s; runtime_stage=%s runtime_reason=%s",
                type(source_cause).__name__,
                external_session_id,
                detail.operation if detail is not None else "unknown",
                detail.reason if detail is not None else "unknown",
                extra=_observation_detail_attributes(detail),
            )
            subscription_error = DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.SUBSCRIPTION_FAILED
            )
        if subscription_error is not None:
            # Same no-chain discipline as the first subscription: the prior
            # observation-refusal classification is preserved and the safe
            # detail rides the seam's own warning above.
            raise subscription_error from None
        lease = _ClineObservationLease(
            connection_id=connection_id,
            external_session_id=external_session_id,
            subscription=subscription,
            activity_subscription=activity_subscription,
            token=token,
            fanout=fanout,
        )
        with self._lock:
            valid = not self._disposed and self._connections.get(connection_id) is backend
            if valid:
                self._observations[(connection_id, external_session_id)] = lease
        if not valid:
            for handle in (subscription, activity_subscription):
                with suppress(Exception):
                    handle.unsubscribe()
            raise DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
            )
        return lease

    def release_observation(self, lease: ObservationLease) -> None:
        """Release exactly the observation the lease was returned for."""
        if not isinstance(lease, _OperationalLease) or lease.owner is not self:
            return  # a foreign or already-released lease; nothing to release
        shared = lease.shared
        if shared is None:
            return
        with self._session_registration_locks.hold(
            (shared.connection_id, shared.external_session_id), mandatory=True
        ):
            with self._lock:
                shared = lease.shared
                if shared is None:
                    return
                lease.shared = None
                shared.operational_count -= 1
                if shared.operational_count:
                    return
                shared.fanout.set(None)
                if shared.presentations:
                    return
            self._close_observation(shared)

    def _close_observation(self, lease: _ClineObservationLease) -> None:
        """Close the shared streams only after their final interest releases."""
        with self._lock:
            # Capture and clear while holding the lifecycle lock so concurrent
            # releases cannot unsubscribe the same native handle twice.
            subscription = lease.subscription
            lease.subscription = None
            activity_subscription = lease.activity_subscription
            lease.activity_subscription = None
            key = (lease.connection_id, lease.external_session_id)
            stored = self._observations.get(key)
            if stored is lease:
                self._observations.pop(key, None)
                lease.fanout.set(None)
                lease.heartbeat.invalidate()
                for presentation in lease.presentations:
                    presentation.invalidate()
                lease.presentations.clear()
        if subscription is not None:
            try:
                subscription.unsubscribe()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation unsubscribe failed (%s) for session %s",
                    type(error).__name__,
                    lease.external_session_id,
                )
        if activity_subscription is not None:
            try:
                activity_subscription.unsubscribe()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning(
                    "detached-turn observation activity unsubscribe failed (%s) for session %s",
                    type(error).__name__,
                    lease.external_session_id,
                )

    def observe_presentation(
        self, *, connection_id: UUID, external_session_id: str
    ) -> BufferedPresentationObservation:
        """Add bounded independent interest on an already-attached Connection."""
        if not self._presentation_registrations.acquire(blocking=False):
            raise DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
            )
        try:
            return self._observe_presentation(
                connection_id=connection_id, external_session_id=external_session_id
            )
        finally:
            self._presentation_registrations.release()

    def _observe_presentation(
        self, *, connection_id: UUID, external_session_id: str
    ) -> BufferedPresentationObservation:
        key = (connection_id, external_session_id)
        with self._session_registration_locks.hold(key):
            with self._lock:
                lease = self._observations.get(key)
            if lease is None:
                # Capacity policy and eviction priority belong to #421's
                # authorized host. Refuse new optional-only resources at the
                # source bound; never evict an operational observation here.
                with self._lock:
                    if (
                        len(self._observations) + self._pending_presentation_sessions
                        >= _MAX_OBSERVED_SESSIONS
                    ):
                        raise DetachedTurnObservationSourceError(
                            DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                        )
                    self._pending_presentation_sessions += 1
                try:
                    lease = self._create_observation(
                        connection_id=connection_id,
                        external_session_id=external_session_id,
                        deliver=lambda _: None,
                    )
                finally:
                    with self._lock:
                        self._pending_presentation_sessions -= 1
                lease.fanout.set(None)
            with self._lock:
                invalid = (
                    self._observations.get(key) is not lease
                    or self._disposed
                    or lease.subscription is None
                    or lease.activity_subscription is None
                    or lease.subscription.lost
                    or lease.activity_subscription.lost
                    or len(lease.presentations) >= 16
                )
                if invalid and lease.operational_count == 0 and not lease.presentations:
                    close_invalid = True
                else:
                    close_invalid = False
            if invalid:
                if close_invalid:
                    self._close_observation(lease)
                raise DetachedTurnObservationSourceError(
                    DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                )
            buffer: BufferedPresentationObservation

            def release() -> None:
                with self._session_registration_locks.hold(key):
                    with self._lock:
                        lease.presentations.discard(buffer)
                        close = not lease.presentations and lease.operational_count == 0
                    if close:
                        self._close_observation(lease)

            def is_lost() -> bool:
                with self._lock:
                    if self._observations.get(key) is not lease:
                        return True
                    hub = lease.subscription
                    activity = lease.activity_subscription
                    return hub is None or activity is None or hub.lost or activity.lost

            buffer = BufferedPresentationObservation(external_session_id, release, is_lost=is_lost)
            with self._lock:
                if self._observations.get(key) is not lease or self._disposed:
                    buffer.invalidate()
                else:
                    lease.presentations.add(buffer)
            return buffer

    def consult_status_evidence(
        self, *, connection_id: UUID, external_session_id: str
    ) -> NativeTurnEvidence:
        """Read one bounded status-only ``run.list`` consultation verbatim."""
        backend = self._connection_backend(connection_id)
        records = backend.list_runs(external_session_id)
        return _ClineStatusRecordsEvidence(records)

    def consult_session_run_activity(
        self, *, connection_id: UUID, external_session_id: str
    ) -> SessionRunActivityVerdict:
        """Read one bounded session run-activity consultation (issue #575).

        The whole status-only ``run.list`` record set for the exact external
        session, classified against the pinned terminal state tokens alone.
        This is SDK I/O: the caller keeps no database transaction open
        across it and treats every failure — a transport error, an
        uninterpretable record, or an unclassifiable state token — as the
        inconclusive inspection its consumer must refuse on, never as
        inactivity.
        """
        backend = self._connection_backend(connection_id)
        records = backend.list_runs(external_session_id)
        return classify_session_run_activity(records)

    def consult_session_usage(
        self, *, connection_id: UUID, external_session_id: str
    ) -> SessionUsageReading:
        """Read one bounded cumulative usage consultation (issue #341).

        The runtime's session-wide accumulated usage through the
        already-attached backend, projected through the same pinned-usage
        mapping the adapter's snapshot read applies and exposed as the
        neutral sanitized reading — only the session-wide aggregate scope
        is a cost source, and an absent, malformed, or non-finite reading
        is unknown (``None``), never substituted or invented. This is SDK
        I/O: the caller keeps no database transaction open across it.
        """
        backend = self._connection_backend(connection_id)
        summary = backend.get_accumulated_usage(external_session_id)
        _root, aggregate = project_usage_summary(summary)
        return SessionUsageReading(aggregate_total_usd=aggregate_usage_cost_usd(aggregate))

    # --- the neutral evidence classification seam ----------------------------------

    def classify_turn_start(
        self, evidence: NativeTurnEvidence, *, outstanding_turn_reference: str
    ) -> TurnAttribution:
        """Classify one delivered start envelope's attribution."""
        if not isinstance(evidence, _ClineHubEventEvidence):
            raise ValueError("start evidence must be this integration's carrier")
        return classify_hub_run_start(
            evidence.event, outstanding_turn_reference=outstanding_turn_reference
        )

    def classify_turn_terminal(
        self,
        evidence: NativeTurnEvidence,
        *,
        consumed_ordering_markers: Sequence[int],
    ) -> TurnTerminalClassification:
        """Classify one delivered terminal envelope's freshness and outcome."""
        if not isinstance(evidence, _ClineHubEventEvidence):
            raise ValueError("terminal evidence must be this integration's carrier")
        return classify_terminal_hub_run(
            evidence.event, consumed_ordering_markers=consumed_ordering_markers
        )

    def classify_turn_statuses(
        self, evidence: NativeTurnEvidence, *, outstanding_turn_reference: str
    ) -> TurnStatusEvidenceVerdict:
        """Classify one status-only record consultation for the outstanding ref."""
        if not isinstance(evidence, _ClineStatusRecordsEvidence):
            raise ValueError("status evidence must be this integration's carrier")
        return classify_hub_run_statuses(
            evidence.records, outstanding_turn_reference=outstanding_turn_reference
        )

    # --- internals ------------------------------------------------------------------

    def _connection_backend(self, connection_id: UUID) -> ClineSdkBackend:
        with self._lock:
            backend = self._connections.get(connection_id)
        if backend is None:
            raise DetachedTurnObservationSourceError(
                DetachedTurnObservationSourceError.ATTACHMENT_FAILED
            )
        return backend

    def _make_delivery_listener(
        self,
        connection_id: UUID,
        external_session_id: str,
        deliver: Callable[[ObservedTurnEvidence], None],
        token: object,
    ) -> Callable[[ClineHubEvent], None]:
        """Wrap one session's Hub deliveries into neutral evidence envelopes."""

        def listener(event: ClineHubEvent) -> None:
            evidence = self._wrap_event(event)
            if evidence is not None:
                try:
                    deliver(evidence)
                except Exception as error:
                    # A failed mandatory delivery is reported through the
                    # source's existing type-only diagnostics (issue #590) —
                    # never silently swallowed and never conflated with the
                    # guarded presentation containment below — and re-raised
                    # so the bridge dispatch boundary also marks the
                    # subscription lost. This preserves uncertainty: no
                    # recovery, redelivery, or synthetic outcome is attempted
                    # here, and no evidence content enters the diagnostic.
                    logger.warning(
                        "detached-turn operational delivery failed (%s) for session %s",
                        type(error).__name__,
                        external_session_id,
                    )
                    raise
            try:
                with self._lock:
                    lease = self._observations.get((connection_id, external_session_id))
                    if lease is not None and lease.token is token:
                        projected = lease.heartbeat.accept(event)
                        if projected is not None:
                            for presentation in lease.presentations:
                                presentation.offer(projected)
            except Exception:  # noqa: BLE001 - presentation must never disrupt evidence
                with suppress(Exception):
                    self._invalidate_presentations(connection_id, external_session_id, token)
                return

        return listener

    def _wrap_event(self, event: ClineHubEvent) -> ObservedTurnEvidence | None:
        """Wrap one Hub envelope into its neutral evidence envelope, or ``None``
        for every event that is not a qualified turn observation."""
        family = hub_evidence_family(event)
        if family is None or event.session_id is None:
            return None
        return ObservedTurnEvidence(
            external_session_id=event.session_id,
            family=family,
            native_evidence=_ClineHubEventEvidence(event),
        )

    def _make_activity_listener(
        self,
        connection_id: UUID,
        external_session_id: str,
        deliver: Callable[[ObservedTurnEvidence], None],
        token: object,
    ) -> Callable[[ClineSessionEvent], None]:
        """Wrap one session's live activity deliveries into neutral pulses.

        Each native session event is projected EXACTLY ONCE through the
        shared pinned-SDK projection (issue #446): the resulting typed
        observations drive both the operational usage pulse and the
        presentation conversion, so the two consumers never reproject the
        same native event independently.
        """

        def listener(event: ClineSessionEvent) -> None:
            observations = project_session_event(event, expected_session_id=external_session_id)
            try:
                for evidence in self._session_activity_pulses(
                    observations, expected_session_id=external_session_id
                ):
                    deliver(evidence)
            except Exception as error:
                # A failed mandatory usage-pulse delivery is reported through
                # the source's existing type-only diagnostics (issue #590) —
                # never silently swallowed and never conflated with the guarded
                # presentation containment below — and re-raised so the bridge
                # dispatch boundary also marks the subscription lost. This
                # preserves uncertainty: no recovery, redelivery, or synthetic
                # outcome is attempted here, and no event content enters the
                # diagnostic.
                logger.warning(
                    "detached-turn operational delivery failed (%s) for session %s",
                    type(error).__name__,
                    external_session_id,
                )
                raise
            try:
                projected = project_live(observations, external_session_id)
                if projected:
                    with self._lock:
                        lease = self._observations.get((connection_id, external_session_id))
                        if lease is not None and lease.token is token:
                            for presentation in lease.presentations:
                                for item in projected:
                                    presentation.offer(item)
            except Exception:  # noqa: BLE001 - presentation must never disrupt evidence
                with suppress(Exception):
                    self._invalidate_presentations(connection_id, external_session_id, token)
                return

        return listener

    def _invalidate_presentations(
        self, connection_id: UUID, external_session_id: str, token: object
    ) -> None:
        """Contain a presentation failure without changing operational evidence."""
        with self._lock:
            lease = self._observations.get((connection_id, external_session_id))
            if lease is not None and lease.token is token:
                lease.heartbeat.invalidate()
                for presentation in lease.presentations:
                    presentation.invalidate()
                lease.presentations.clear()

    def _session_activity_pulses(
        self,
        observations: Sequence[ClineActivityObservation],
        *,
        expected_session_id: str,
    ) -> list[ObservedTurnEvidence]:
        """Derive the operational usage pulses from one shared projection.

        The observations are already the shared typed projection of one
        native session event (issue #446); only one content-free family is
        recognized here: a usage observation is a ``TURN_USAGE`` pulse (the
        cost path's cumulative re-read trigger). Every other projected
        kind is presentation material, not a cost signal — nothing is
        invented from absence (issue #444: no model-activity pulse exists).
        """
        pulses: list[ObservedTurnEvidence] = []
        for observation in observations:
            if observation.kind is ClineActivityKind.USAGE_OBSERVED:
                family = TurnEvidenceFamily.TURN_USAGE
            else:
                continue
            pulses.append(
                ObservedTurnEvidence(
                    external_session_id=expected_session_id,
                    family=family,
                    native_evidence=_ClineActivityPulseEvidence(),
                )
            )
        return pulses
