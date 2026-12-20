"""Secure outbound MCP webhook delivery application service (issue #529).

The C6 delivery leaf: the approved committed WorkflowEvent occurrences are
delivered asynchronously, after commit and independent of workflow
settlement, browser SSE and runtime execution, to verified and currently
authorized active subscriptions — the official SEP-3415 Beta webhook mode
(pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``) through the
#551 SSRF-safe signed POST boundary.

Composition and boundaries:

- The serving lifespan owns exactly one :class:`McpEventDeliveryEngine` per
  serving process when the MCP transport is enabled, in either execution
  mode — never in an RQ job, workhorse, import, or request. The engine
  registers one additional nonblocking consumer on the process-local
  ``PostgresNotificationListener`` and consumes only the
  ``WorkflowEventNotification`` identifier hints — never raw messages,
  speculative state, runtime events, or browser ``data_changed``.
- The listener callback performs a bounded local handoff only: it never
  reads the database, fans out synchronously, waits for capacity, or
  performs network I/O. LISTEN/NOTIFY is live-only best effort, not a
  durable queue: delivery starts from now, hints are bounded to the
  live-hint admission window from the committed fact's occurrence time, and
  no audit page is ever scanned to reconstruct missed events.
- Authorization is established before durable acceptance AND re-proven
  before every outbound attempt: the exact activation generation, expiry,
  admission provenance, account-operational barrier, live OAuth session
  grant, Profile/Workspace/Task ownership, the focused authorized event
  read, and the one canonical allowlisted occurrence projection. No hint,
  notification, or cached result is ever authority; no unauthorized raw row
  is ever projected or sent.
- Postgres owns every durable delivery fact through
  :mod:`openorc.persistence.mcp_event_deliveries`: exactly one occurrence
  per subscription generation, durable attempt counting before effects,
  atomic ``SKIP LOCKED`` claims with fencing tokens and finite leases,
  fenced classified settlements, and bounded retention. The engine owns
  process-local capacity only: the bounded handoff queue, the bounded
  concurrent send workers, and the one-concurrent-send-per-destination-host
  admission within this process.
- Every outbound POST goes through ``adapters/mcp_webhooks``
  :class:`OutboundWebhookClient` — per-attempt destination re-resolution,
  validated IP connection, TLS identity, no redirects, fresh signature —
  with the exact standard occurrence object as the body. No destination,
  body, signature, secret, token, or raw response material ever enters a
  log, telemetry attribute, or error message.
- Server-initiated termination: a confirmed authorization, subject, or
  event-contract loss on a still-live verified subscription takes a narrow
  redacted signing snapshot in trusted memory, atomically removes the exact
  still-current generation (discarding its queued work and owned Vault
  references), and then makes one bounded best-effort signed ``terminated``
  control attempt. The notice is never retried, never blocks aggregate
  deletion, and is never sent for TTL expiry, explicit unsubscribe,
  per-message 410/413, challenge failure, or temporarily unavailable
  authority.

The internal v1 operating bounds are module constants (no new user
configuration): the handoff capacity, the per-process send concurrency and
per-host single-flight, the durable bookkeeping bound, the per-host
outstanding bound, the live-hint admission window, and the finite retry
budget (one initial attempt, at most four bounded-backoff retries within the
absolute window, honored bounded ``Retry-After`` guidance). Delivery is
at-least-once with a stable per-subscription-occurrence message id; no
exactly-once promise is ever made.
"""

from __future__ import annotations

import hashlib
import json
import logging
import queue
import secrets as token_secrets
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, Protocol
from uuid import UUID

import psycopg

from openorc.adapters.mcp_webhooks import (
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TLS_ERROR,
    WebhookDestination,
    WebhookDestinationError,
    WebhookSigningSecret,
    parse_webhook_destination_url,
)
from openorc.notifications.contract import (
    WorkflowEventNotification,
)
from openorc.notifications.listener import (
    NotificationConsumerEvent,
    NotificationConsumerRegistration,
    NotificationDelivery,
    NotificationDeliveryLost,
    NotificationDeliveryReady,
    PostgresNotificationListener,
)
from openorc.persistence.events import get_workflow_event
from openorc.persistence.mcp_event_deliveries import (
    STATE_ABANDONED,
    STATE_DELIVERED,
    STATE_PENDING,
    DeliveryRecordRow,
    abandon_inadmissible_deliveries,
    admit_delivery_atomically,
    claim_due_deliveries,
    cleanup_retained_deliveries,
    reclaim_unsent_claim,
    recover_expired_claims,
    refresh_claim_admission,
    settle_claim,
)
from openorc.persistence.mcp_event_subscriptions import (
    ADMISSION_MODE_COMPATIBILITY,
    list_live_subscriptions_page,
)
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import (
    ApplicationError,
    ConflictError,
    ExternalOperationUncertainError,
    NotFoundError,
)
from openorc.services.event_reads import read_workflow_event_for_owner
from openorc.services.mcp_event_catalog import (
    UnprojectableEventError,
    event_descriptor,
    project_occurrence,
)
from openorc.services.mcp_event_subscriptions import (
    McpEventSubscriptionRow,
    SubscriptionForbiddenError,
    bounded_subscription_cleanup_pass,
    deactivate_subscription,
    get_subscription,
    get_subscription_for_update,
    list_eligible_subscriptions_for_event,
    lock_profile_for_subscription_mutation,
    read_server_time,
    read_subscription_grant_state,
    require_current_session_grant,
    resolve_delivery_signing_secrets,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import (
    require_profile_workspace,
    require_workspace_task,
)

logger = logging.getLogger(__name__)

__all__ = [
    "HINT_CAPACITY",
    "LIVE_HINT_MAX_AGE",
    "MAINTENANCE_INTERVAL",
    "MAX_ADDITIONAL_ATTEMPTS",
    "MAX_CONCURRENT_SENDS",
    "MAX_OUTSTANDING_PER_DESTINATION_HOST",
    "MAX_RETAINED_DELIVERY_ROWS",
    "MAX_SENDS_PER_DESTINATION_HOST",
    "RETRY_BACKOFF_SECONDS",
    "RETRY_WINDOW",
    "WORK_CAPACITY",
    "McpEventDeliveryEngine",
    "McpEventDeliveryProvenance",
    "SendTransport",
    "classify_attempt_outcome",
    "next_retry_due",
]

# --- internal v1 operating bounds (issue #529) ------------------------------------
#
# Deliberately not user configuration: internal defaults of this v1 delivery
# capability, documented as best-effort behavior.

#: The bounded process-local live-hint handoff capacity.
HINT_CAPACITY: Final[int] = 1024

#: The bounded concurrent outbound delivery/control requests per process.
MAX_CONCURRENT_SENDS: Final[int] = 4

#: The bounded concurrent requests per normalized destination host per process.
MAX_SENDS_PER_DESTINATION_HOST: Final[int] = 1

#: The bounded total retained delivery bookkeeping rows.
MAX_RETAINED_DELIVERY_ROWS: Final[int] = 4096

#: The bounded outstanding rows per normalized destination host, enforced
#: across competing serving processes through the shared table.
MAX_OUTSTANDING_PER_DESTINATION_HOST: Final[int] = 256

#: The live-hint admission window from the committed fact's occurrence time.
LIVE_HINT_MAX_AGE: Final[timedelta] = timedelta(minutes=15)

#: The absolute delivery retry window from first acceptance.
RETRY_WINDOW: Final[timedelta] = timedelta(minutes=15)

#: One initial attempt plus at most this many additional bounded retries.
MAX_ADDITIONAL_ATTEMPTS: Final[int] = 4

#: The bounded exponential backoff ladder (seconds) for retryable outcomes.
RETRY_BACKOFF_SECONDS: Final[tuple[float, ...]] = (10.0, 30.0, 90.0, 270.0)

#: The finite send-admission claim lease (accommodates the #551 bounded
#: network deadline with bounded slack).
CLAIM_LEASE: Final[timedelta] = timedelta(seconds=60)

#: The bounded claim batch per dispatch cycle.
CLAIM_BATCH: Final[int] = 32

#: The bounded retention reclaim batch per maintenance pass.
RETENTION_BATCH: Final[int] = 128

#: The bounded fair revalidation page per maintenance pass.
REVALIDATION_BATCH: Final[int] = 64

#: The bounded maintenance cadence while MCP is enabled.
MAINTENANCE_INTERVAL: Final[timedelta] = timedelta(seconds=30)

_MESSAGE_ID_PREFIX: Final[str] = "msg_"
_TERMINATED_MESSAGE_ID_PREFIX: Final[str] = "msg_terminated_"
_WORKER_JOIN_SECONDS: Final[float] = 10.0
_COORDINATOR_TICK_SECONDS: Final[float] = 0.5

#: The bounded local due-work queue capacity, aligned with the dispatch
#: capacity: claims are taken only when local capacity is free, so no claimed
#: work ever waits out its lease in an unbounded local queue.
WORK_CAPACITY: Final[int] = 4 * MAX_CONCURRENT_SENDS


# --- deployment provenance and transport seams -------------------------------------


@dataclass(frozen=True, slots=True)
class McpEventDeliveryProvenance:
    """The deployment's admission provenance the engine re-proves against.

    Resolved from deployment configuration at composition time (never from
    hints): the configured MCP resource scope, the Supabase Auth issuer, the
    current admission-policy mode, and the deployment's single-Profile
    compatibility identity. A subscription row whose stored provenance
    differs is confirmed contract/provenance loss — the current single-
    Profile compatibility restriction's retirement included: a previously
    subscribed Profile cannot remain accepted after the configured
    compatibility identity changes."""

    resource_scope: str
    issuer: str
    admission_mode: str
    compat_profile_id: UUID | None


class SendTransport(Protocol):
    """The outbound signed POST boundary the engine composes (the #551 client)."""

    def post(
        self,
        destination: WebhookDestination,
        body: bytes,
        *,
        subscription_id: str,
        message_id: str,
        secrets: list | tuple,
    ) -> object: ...


@dataclass(frozen=True, slots=True)
class AttemptOutcome:
    """The classified settlement decision for one outbound attempt.

    ``state`` is the durable bookkeeping vocabulary (``pending`` for a
    bounded retry with a fresh durable not-before, ``delivered`` for an
    acknowledged message, ``abandoned`` for a terminal or exhausted
    delivery) and ``due_at`` is the retry's not-before, always within the
    original absolute window."""

    state: str
    due_at: datetime | None


def classify_attempt_outcome(
    evidence: object,
    *,
    now: datetime,
    attempts: int,
    retry_deadline: datetime,
) -> AttemptOutcome:
    """Classify one #551 attempt's evidence into its bounded settlement.

    A successful 2xx acknowledges only the message. 410 and 413 are
    non-retryable for that delivery — never for the subscription. A
    permanent destination-safety refusal or invalid TLS identity never
    results in an unsafe retry. Every other non-2xx status and every
    transient transport failure (including an uncertain outcome — the
    request may or may not have been received) follows the bounded retry
    budget: the receiver's well-formed bounded ``Retry-After`` guidance is
    honored when one is present, otherwise the exponential backoff ladder,
    and any outcome without a permissible next attempt inside the absolute
    window is abandoned. Dependency unavailability is bounded-retryable and
    is never a termination."""
    delivered = getattr(evidence, "delivered", None)
    if callable(delivered) and delivered():
        return AttemptOutcome(state=STATE_DELIVERED, due_at=None)
    category = getattr(evidence, "category", lambda: "")()
    status = getattr(evidence, "status", lambda: None)()
    if category in (CATEGORY_DESTINATION_DENIED, CATEGORY_TLS_ERROR):
        return AttemptOutcome(state=STATE_ABANDONED, due_at=None)
    if category == CATEGORY_DELIVERED and status in (410, 413):
        return AttemptOutcome(state=STATE_ABANDONED, due_at=None)
    receiver_delay = getattr(evidence, "retry_after_delay", lambda: None)()
    due_at = next_retry_due(
        now=now,
        attempts=attempts,
        retry_deadline=retry_deadline,
        receiver_delay_seconds=receiver_delay,
    )
    if due_at is None:
        # No permissible next attempt inside the absolute window: the
        # delivery is abandoned, never left pending on a stale not-before.
        return AttemptOutcome(state=STATE_ABANDONED, due_at=None)
    return AttemptOutcome(state=STATE_PENDING, due_at=due_at)


def next_retry_due(
    *,
    now: datetime,
    attempts: int,
    retry_deadline: datetime,
    receiver_delay_seconds: float | None,
) -> datetime | None:
    """Resolve the next retry's durable not-before, or None when exhausted.

    The retry budget is one initial attempt plus at most
    :data:`MAX_ADDITIONAL_ATTEMPTS` further attempts within the absolute
    window. ``attempts`` is the durably consumed count (the attempt just
    classified included). The receiver's well-formed ``Retry-After``
    guidance (validated and bounded by the adapter) is honored as-is
    whenever it lands a permissible next attempt inside the remaining
    original window — it is never clamped or truncated to the backoff
    ladder, and it never extends the window; absent guidance follows the
    bounded exponential backoff ladder. A receiver delay that would fall
    outside the delivery deadline permits no next attempt, and any outcome
    without one abandons the delivery."""
    if attempts >= 1 + MAX_ADDITIONAL_ATTEMPTS:
        return None
    if receiver_delay_seconds is not None:
        due_at = now + timedelta(seconds=receiver_delay_seconds)
    else:
        index = min(max(attempts - 1, 0), len(RETRY_BACKOFF_SECONDS) - 1)
        due_at = now + timedelta(seconds=RETRY_BACKOFF_SECONDS[index])
    if due_at > retry_deadline:
        return None
    return due_at


def destination_key_for(destination: WebhookDestination) -> str:
    """The privacy-safe destination grouping key: a one-way digest over the
    normalized destination host. Never the URL, never reversible."""
    return hashlib.sha256(destination.hostname().encode("utf-8")).hexdigest()


def new_message_id() -> str:
    """One independently generated high-entropy header-safe message id,
    created once at acceptance and reused for every attempt."""
    return _MESSAGE_ID_PREFIX + token_secrets.token_hex(24)


@dataclass(frozen=True, slots=True)
class _HandoffHint:
    """One generation-bearing live hint in the bounded local handoff.

    The listener delivery's generation is preserved with the hint so the
    coordinator can revalidate currentness at acceptance time: a hint read
    before a listener-generation change (or before a loss signal for its
    generation) is stale and is discarded — it is never delivery authority.
    Already accepted durable deliveries are never affected by listener
    loss."""

    generation: int
    seq: int
    hint: WorkflowEventNotification


# --- internal delivery decisions ---------------------------------------------------


class _ClaimLost(Exception):
    """The engine's claim is no longer owned.

    A losing or expired claimant settles nothing and starts no new request:
    the fencing token it was issued no longer matches the durable row
    (another claimant reclaimed the lease, or the row moved on). This is a
    control-flow signal only — it carries no subject, destination, or
    payload material.
    """


class _AdmissionSuperseded(Exception):
    """The claimed delivery can never be sent again for structural facts.

    The subscription row is gone (its removal cascaded the work away) or a
    replacement activation generation owns the key now — old-generation
    bookkeeping never attaches to a newly live key. The still-owned claim
    is settled ``abandoned`` truthfully; nothing is terminated.
    """


class _AdmissionExpired(Exception):
    """The subscription grant expired between acceptance and admission.

    TTL expiry is never a termination and never a revocation claim: the
    delivery's absolute window ended with the grant, so the still-owned
    claim is settled ``abandoned`` and nothing is sent.
    """


class _EventLost(Exception):
    """The committed WorkflowEvent the delivery was accepted for is gone.

    Loss of the event can never leave sendable orphan work: the occurrence
    is no longer projectable through the authorized read, so the claim is
    settled ``abandoned``. The subscription itself is unaffected.
    """


class _ConfirmedLoss(Exception):
    """A confirmed authorization, subject, or contract loss under the lock.

    Raised only from the locked send-admission composition when an
    authoritative re-proof proves the loss (revoked session grant, deleted
    Workspace/Task subject, retired admission provenance, removed event
    contract). ``row`` is the locked still-current subscription snapshot
    and ``code`` is one of the safe termination vocabulary keys; the
    exception message stays generic so no subject material ever escapes.
    """

    def __init__(self, row: McpEventSubscriptionRow, code: str) -> None:
        super().__init__(_TERMINATION_MESSAGES.get(code, "confirmed loss"))
        self.row = row
        self.code = code


@dataclass(frozen=True, slots=True)
class _Admission:
    """One durably admitted outbound attempt's in-memory working set.

    Carries the locked current subscription row the admission linearized
    with, the projected occurrence (the exact standard occurrence object
    body), the re-validated destination, and the redacted signing holders
    resolved INSIDE the committed admission transaction. Everything here is
    derived inside the committed admission transaction; nothing is cached
    across attempts and nothing is re-resolved after the commit.
    """

    row: McpEventSubscriptionRow
    occurrence: dict[str, object]
    destination: WebhookDestination
    secrets: tuple[WebhookSigningSecret, ...]


# The safe generic termination-reason messages (never subject, destination,
# payload, or error-detail material), and their pinned integer wire codes
# from the pinned snapshot's Error Handling table (NotFound -32023,
# Forbidden -32024, Unsupported -32026): the ``terminated`` control
# envelope's ``error.code`` is an integer, never a string.
_TERMINATION_MESSAGES: Final[dict[str, str]] = {
    "forbidden": "the subscription grant is no longer authorized for delivery",
    "not_found": "the subscription's delivery subject is no longer available",
    "unsupported": "the subscription's event contract is no longer supported here",
}
_TERMINATION_ERROR_CODES: Final[dict[str, int]] = {
    "forbidden": -32024,
    "not_found": -32023,
    "unsupported": -32026,
}

# The fair revalidation scan begins before any possible durable row.
_FAIR_SCAN_BEGINNING: Final[datetime] = datetime(1, 1, 1, tzinfo=UTC)

# The nil UUID completes the beginning (created_at, id) scan key.
_FIRST_SCAN_ID: Final[UUID] = UUID(int=0)


def _claim_token(row: DeliveryRecordRow) -> UUID | None:
    """The claimed row's fencing token, or None when the row is not claimed."""
    return row.claim_token


# --- the serving-process delivery engine ---------------------------------------------


def _utc_now() -> datetime:
    return datetime.now(UTC)


class McpEventDeliveryEngine:
    """The serving process's MCP event delivery engine (issue #529).

    One process-owned host beside the other lifespan-owned infrastructure:
    one additional nonblocking notification consumer (bounded local handoff
    only), a bounded worker pool for the outbound signed attempts, one
    coordinator thread for hint acceptance, due-work claims and maintenance,
    and process-local per-destination-host single-flight admission. Every
    durable fact lives in Postgres, so accepted pending work survives a
    restart and stale claims are recovered without replenishing their
    consumed attempt budget.

    The constructor is deliberately dependency-injected (pool, transport,
    provenance, clock) so deterministic tests script every dependency; the
    serving lifespan wires the real composition.
    """

    def __init__(
        self,
        *,
        pool: DatabasePool,
        listener: PostgresNotificationListener,
        provenance: McpEventDeliveryProvenance,
        transport: SendTransport,
        clock: Callable[[], datetime] | None = None,
        handoff_capacity: int = HINT_CAPACITY,
        max_concurrent_sends: int = MAX_CONCURRENT_SENDS,
        maintenance_interval: timedelta = MAINTENANCE_INTERVAL,
    ) -> None:
        if handoff_capacity < 1:
            raise ValueError("handoff_capacity must be positive")
        if max_concurrent_sends < 1:
            raise ValueError("max_concurrent_sends must be positive")
        self._pool = pool
        self._listener = listener
        self._provenance = provenance
        self._transport = transport
        self._clock = clock or _utc_now
        self._maintenance_interval = maintenance_interval
        self._max_concurrent_sends = max_concurrent_sends
        self._handoff: queue.Queue[_HandoffHint] = queue.Queue(maxsize=handoff_capacity)
        self._work: queue.Queue[DeliveryRecordRow] = queue.Queue(maxsize=WORK_CAPACITY)
        self._stop = threading.Event()
        self._state_lock = threading.Lock()
        self._registration: NotificationConsumerRegistration | None = None
        self._workers: list[threading.Thread] = []
        self._coordinator: threading.Thread | None = None
        self._maintenance: threading.Thread | None = None
        self._in_flight_hosts: set[str] = set()
        # The count of this process's outbound effects currently admitted
        # (ordinary sends and control notices alike) — the dispatch
        # capacity the coordinator claims against.
        self._in_flight_sends: int = 0
        # The shared process-wide outbound capacity (issue #529): every
        # outbound effect — ordinary sends and the maintenance termination
        # notice alike — composes through this bounded semaphore.
        self._send_capacity = threading.BoundedSemaphore(self._max_concurrent_sends)
        # The engine's observed listener facts (issue #529): the newest
        # generation any signal named, a monotonically increasing signal
        # sequence, and the per-generation validation and invalidation
        # epochs the readiness and loss signals installed. A queued hint is
        # current only while its generation is still the newest observed
        # one and the newest readiness/loss fact about its generation
        # predates the hint's own delivery — a loss followed by a readiness
        # for the same fresh generation revalidates it (the listener's
        # documented overflow/reconnect contract), while hints delivered
        # before the loss stay discarded.
        self._listener_generation: int = 0
        self._signal_seq: int = 0
        self._epochs: dict[int, int] = {}
        self._invalidations: dict[int, int] = {}
        self._revalidation_cursor: tuple[datetime, UUID] | None = None
        # Contained-failure counters (sanitized evidence only — no subject,
        # destination, or payload material).
        self.hints_dropped: int = 0
        self.hints_discarded_stale: int = 0
        self.occurrences_discarded_unprojectable: int = 0
        self.occurrences_discarded_out_of_window: int = 0
        self.loss_signals_observed: int = 0
        self.termination_notices_sent: int = 0
        self.termination_notices_omitted: int = 0
        self.acceptances_refused: int = 0

    # -- lifecycle ------------------------------------------------------------------

    def start(self) -> None:
        """Register the notification consumer and start the engine threads.

        Must run in the owning serving process. The consumer is registered
        before the lifespan proceeds to workflow producers, so hints from
        the first committed workflow events can be handed off."""
        if self._registration is not None or self._stop.is_set():
            return
        self._registration = self._listener.register_consumer(self.on_listener_event)
        with self._state_lock:
            self._listener_generation = self._registration.generation
            self._epochs[self._registration.generation] = 0
        workers = [
            threading.Thread(
                target=self._run_worker,
                name=f"openorc-mcp-delivery-worker-{number}",
                daemon=True,
            )
            for number in range(self._max_concurrent_sends)
        ]
        coordinator = threading.Thread(
            target=self._run_coordinator,
            name="openorc-mcp-delivery-coordinator",
            daemon=True,
        )
        maintenance = threading.Thread(
            target=self._run_maintenance,
            name="openorc-mcp-delivery-maintenance",
            daemon=True,
        )
        self._workers = workers
        self._coordinator = coordinator
        self._maintenance = maintenance
        for worker in workers:
            worker.start()
        coordinator.start()
        maintenance.start()

    def dispose(self) -> None:
        """Stop admitting new work, drain boundedly, and leave accepted
        pending work for restart.

        Idempotent and safe after a partial startup. The notification
        consumer is unregistered first so no late hint lands after the
        engine stopped; accepted durable work stays pending in Postgres and
        a restart recovers it. Never blocks the shared listener or database
        resources: the bounded joins finish before this returns."""
        self._stop.set()
        if self._registration is not None:
            self._listener.unregister_consumer(self._registration)
            self._registration = None
        for thread in (self._maintenance, self._coordinator, *self._workers):
            if thread is not None:
                thread.join(_WORKER_JOIN_SECONDS)
        self._workers = []
        self._coordinator = None
        self._maintenance = None

    # -- notification consumer (nonblocking, contained) ------------------------------

    def on_listener_event(self, event: NotificationConsumerEvent) -> None:
        """The registered consumer: a bounded local handoff and nothing else.

        Only ``WorkflowEventNotification`` hints are enqueued, together with
        the listener delivery's generation so currentness can be
        revalidated at acceptance; browser ``data_changed`` hints, loss
        signals, and readiness signals are observed and counted but never
        interpreted as delivery authority. This callback never reads the
        database, never fans out, never waits for capacity, and never
        performs network I/O."""
        if isinstance(event, NotificationDelivery):
            message = event.message
            if not isinstance(message, WorkflowEventNotification):
                return
            with self._state_lock:
                self._signal_seq += 1
                seq = self._signal_seq
                self._listener_generation = max(self._listener_generation, event.generation)
                self._prune_generation_facts()
            try:
                self._handoff.put_nowait(
                    _HandoffHint(generation=event.generation, seq=seq, hint=message)
                )
            except queue.Full:
                with self._state_lock:
                    self.hints_dropped += 1
        elif isinstance(event, NotificationDeliveryLost):
            with self._state_lock:
                self.loss_signals_observed += 1
                self._signal_seq += 1
                self._invalidations[event.generation] = self._signal_seq
                self._listener_generation = max(self._listener_generation, event.generation)
                self._prune_generation_facts()
        elif isinstance(event, NotificationDeliveryReady):
            with self._state_lock:
                self._signal_seq += 1
                self._epochs[event.generation] = self._signal_seq
                self._listener_generation = max(self._listener_generation, event.generation)
                self._prune_generation_facts()

    def _prune_generation_facts(self) -> None:
        """Drop generation facts older than the newest observed generation.

        Called under the state lock. Facts about superseded generations are
        never consulted — a hint of a superseded generation is stale by the
        newest-generation check alone — so their records are reclaimed."""
        latest = self._listener_generation
        for generation in [g for g in self._epochs if g < latest]:
            del self._epochs[generation]
        for generation in [g for g in self._invalidations if g < latest]:
            del self._invalidations[generation]

    # -- hint acceptance (coordinator thread) -----------------------------------------

    def _hint_is_stale(self, entry: _HandoffHint) -> bool:
        """Whether a queued hint's generation evidence is stale.

        The listener's authoritative current-generation accessor is
        preferred when available; the engine's observed validation and
        invalidation epochs complete the check (the listener's documented
        Lost/Ready contract included). Used both before the acceptance's
        initial lookup and again at the durable acceptance boundary."""
        with self._state_lock:
            tracked = self._listener_generation
            invalidation_seq = self._invalidations.get(entry.generation)
            epoch_seq = self._epochs.get(entry.generation)
        accessor = getattr(self._listener, "generation", None)
        latest = tracked if accessor is None else accessor
        return (
            entry.generation != latest
            or (invalidation_seq is not None and entry.seq < invalidation_seq)
            or (epoch_seq is not None and entry.seq < epoch_seq)
        )

    def _accept_hint(self, entry: _HandoffHint) -> None:
        """Resolve one live hint into authorized durable acceptances.

        The hint's listener-generation currentness is revalidated first: a
        hint read before a listener-generation change, or one whose
        generation a loss signal invalidated, is stale and is discarded —
        it is never delivery authority. The internal routing lookup is then
        limited to the hinted Workspace/event id and the minimum facts
        needed to select the event name and Task scope — it is not
        authorization. Each candidate subscription then establishes its
        current authorization under the row lock BEFORE the durable
        acceptance commits, and only then is the occurrence
        inserted-or-ignored under its exact generation key."""
        if self._hint_is_stale(entry):
            # Superseded generation, or the newest loss/readiness fact about
            # this generation postdates the hint's delivery: stale, never
            # delivery authority. A readiness for the SAME fresh generation
            # revalidates it — only hints delivered before the loss or
            # before that readiness stay discarded.
            with self._state_lock:
                self.hints_discarded_stale += 1
            return
        hint = entry.hint
        now = self._clock()
        committed = get_workflow_event(self._pool, workflow_event_id=hint.workflow_event_id)
        if committed is None or committed.workspace_id != hint.workspace_id:
            with self._state_lock:
                self.hints_discarded_stale += 1
            return
        occurred_at = committed.created_at.astimezone(UTC)
        if occurred_at > now or now - occurred_at > LIVE_HINT_MAX_AGE:
            # Pre-activation and excessively old hints are discarded rather
            # than guessed into continuity; a late commit with an earlier
            # occurrence time may be omitted. The same cutoffs are enforced
            # again at the durable acceptance below, under the lock.
            with self._state_lock:
                self.occurrences_discarded_out_of_window += 1
            return
        event_name = committed.event_type.value
        candidates = list_eligible_subscriptions_for_event(
            self._pool,
            workspace_id=hint.workspace_id,
            task_id=committed.task_id,
            event_name=event_name,
            now=now,
        )
        for candidate in candidates:
            try:
                self._accept_for_subscription(
                    candidate, workflow_event_id=hint.workflow_event_id, entry=entry
                )
            except ApplicationError as error:
                # Contained per candidate: the candidate's authorization or
                # provenance facts changed concurrently (or the authority is
                # temporarily unavailable). The durable key decides; the
                # failure is counted with sanitized evidence only.
                logger.warning(
                    "the delivery acceptance for one candidate subscription was refused (%s)",
                    type(error).__name__,
                )
                with self._state_lock:
                    self.acceptances_refused += 1

    def _accept_for_subscription(
        self,
        candidate: McpEventSubscriptionRow,
        *,
        workflow_event_id: UUID,
        entry: _HandoffHint,
    ) -> None:
        """Establish current authorization for one candidate, then accept.

        The current subscription and subject authorization is established
        BEFORE the durable delivery acceptance — never only before the
        outbound attempt — inside one short transaction, in the
        established Profile-first lock order: the Profile root lock
        serializes before the account-deletion barrier and the subscription
        row lock, so acceptance can never deadlock with account deletion.
        The exact activation generation, expiry, deployment admission
        provenance (the configured compatibility identity included), live
        OAuth session grant, and Profile/Workspace/Task ownership are
        re-proved; the occurrence is then projected through the focused
        authorized read's public event and the one canonical allowlisted
        projector; the activation and live-hint age cutoffs are enforced at
        the durable acceptance; and only the bounded, concurrency-safe
        insert-or-ignore of the delivery key commits."""
        now = self._clock()
        with composed_transaction(self._pool) as transaction_pool:
            # The established Profile-first lock order (issue #544).
            lock_profile_for_subscription_mutation(
                transaction_pool, profile_id=candidate.profile_id
            )
            require_account_operational(transaction_pool, profile_id=candidate.profile_id)
            row = get_subscription_for_update(transaction_pool, subscription_id=candidate.id)
            if row is None or row.activation_generation != candidate.activation_generation:
                # A concurrent unsubscribe/deactivation or generation
                # replacement won the race; nothing is accepted.
                return
            if row.expires_at <= now:
                return
            if not self._provenance_matches(row):
                return
            require_current_session_grant(transaction_pool, row=row)
            require_profile_workspace(
                transaction_pool,
                profile_id=row.profile_id,
                workspace_id=row.workspace_id,
            )
            if row.task_id is not None:
                require_workspace_task(
                    transaction_pool,
                    profile_id=row.profile_id,
                    workspace_id=row.workspace_id,
                    task_id=row.task_id,
                )
            public = read_workflow_event_for_owner(
                transaction_pool,
                profile_id=row.profile_id,
                workspace_id=row.workspace_id,
                workflow_event_id=workflow_event_id,
            )
            # One canonical allowlisted projection of the authorized public
            # event; an unprojectable committed fact fails closed for every
            # candidate — it is never fabricated or converted unchecked.
            project_occurrence(public)
            if row.task_id is not None and public.task_id != row.task_id:
                return
            # The hint's generation evidence is revalidated at the durable
            # acceptance boundary itself: listener loss during the lookup or
            # the candidate authorization above can never turn an obsolete
            # hint into newly accepted durable work. Already accepted
            # durable work is never affected.
            if self._hint_is_stale(entry):
                with self._state_lock:
                    self.hints_discarded_stale += 1
                return
            # The durable acceptance cutoffs (issue #529): a newly activated
            # or reactivated subscription never receives a pre-activation
            # occurrence, and a live hint is admitted only within its window
            # from the committed fact's occurrence time.
            occurred_at = public.created_at.astimezone(UTC)
            if occurred_at < row.activation_instant or now - occurred_at > LIVE_HINT_MAX_AGE:
                with self._state_lock:
                    self.occurrences_discarded_out_of_window += 1
                return
            destination = self._validated_destination(row)
            if destination is None:
                return
            key = destination_key_for(destination)
            retry_deadline = min(now + RETRY_WINDOW, row.expires_at)
            if retry_deadline <= now:
                return
            accepted = admit_delivery_atomically(
                transaction_pool,
                subscription_id=row.id,
                activation_generation=row.activation_generation,
                workflow_event_id=workflow_event_id,
                workspace_id=row.workspace_id,
                destination_key=key,
                message_id=new_message_id(),
                occurred_at=occurred_at,
                accepted_at=now,
                retry_deadline=retry_deadline,
                due_at=now,
                max_retained_rows=MAX_RETAINED_DELIVERY_ROWS,
                max_outstanding_per_destination=MAX_OUTSTANDING_PER_DESTINATION_HOST,
            )
            if not accepted:
                # Pressure refusal with sanitized evidence: the shared
                # bounds are enforced concurrency-safely inside the same
                # committed acceptance, so neither is ever exceeded.
                with self._state_lock:
                    self.acceptances_refused += 1

    # -- coordinator and worker threads ----------------------------------------------

    def _run_coordinator(self) -> None:
        """Drain live hints into authorized acceptances and claim due work."""
        while not self._stop.is_set():
            self._drain_hints()
            self._claim_and_enqueue_due_work()
            self._stop.wait(_COORDINATOR_TICK_SECONDS)

    def _drain_hints(self) -> None:
        while True:
            try:
                hint = self._handoff.get_nowait()
            except queue.Empty:
                return
            try:
                self._accept_hint(hint)
            except UnprojectableEventError:
                with self._state_lock:
                    self.occurrences_discarded_unprojectable += 1
            except Exception as error:  # noqa: BLE001 - contained coordinator failure
                logger.warning("the acceptance of one live hint failed (%s)", type(error).__name__)

    def _claim_and_enqueue_due_work(self) -> None:
        """Claim due work aligned with actual dispatch capacity.

        Claims are taken only against the dispatch capacity this process can
        actually use right now — free send slots beyond the in-flight sends
        and the already-claimed-but-unsent queue depth — never more than the
        bounded batch, never for a destination host this process is already
        sending to or has claimed unsent, and at most one row per
        destination host per batch: a colliding extra claim is returned with
        its consumed attempt restored, so ordinary local contention can
        never exhaust the durable retry budget. Crashed or uncertain claims
        keep their consumed budget (lease recovery), never this path."""
        with self._state_lock:
            free_slots = self._max_concurrent_sends - self._in_flight_sends
            queue_depth = self._work.qsize()
            busy_hosts = set(self._in_flight_hosts)
        for queued in list(self._work.queue):
            busy_hosts.add(queued.destination_key)
        capacity = min(
            CLAIM_BATCH,
            free_slots - queue_depth,
            self._work.maxsize - queue_depth,
        )
        if capacity <= 0:
            return
        now = self._clock()
        try:
            claimed = claim_due_deliveries(
                self._pool,
                now=now,
                lease_expires_at=now + CLAIM_LEASE,
                limit=capacity,
                max_attempts=1 + MAX_ADDITIONAL_ATTEMPTS,
                exclude_destination_keys=sorted(busy_hosts),
            )
        except psycopg.Error as error:
            logger.warning("the due-work claim pass failed (%s)", type(error).__name__)
            return
        seen_hosts: set[str] = set()
        for row in claimed:
            if row.destination_key in seen_hosts:
                # One send per destination host per batch: the colliding
                # extra claim is restored, never its attempt consumed.
                self._yield_claim(row)
                continue
            seen_hosts.add(row.destination_key)
            try:
                self._work.put_nowait(row)
            except queue.Full:
                self._yield_claim(row)
                break

    def _yield_claim(self, row: DeliveryRecordRow) -> None:
        """Return one locally-collided claim to the due state, restored.

        The claim was bounced by this process's own admission gates before
        any effect: the attempt the claim consumed is restored (contained;
        an unrestored claim recovers through its lease without
        replenishing the consumed attempt budget)."""
        token = _claim_token(row)
        if token is None:
            return
        try:
            reclaim_unsent_claim(
                self._pool,
                subscription_id=row.subscription_id,
                activation_generation=row.activation_generation,
                workflow_event_id=row.workflow_event_id,
                claim_token=token,
            )
        except psycopg.Error as error:
            logger.warning("a collided claim could not be restored (%s)", type(error).__name__)

    def _run_worker(self) -> None:
        """Run one bounded send worker: admit, send, settle — contained."""
        while not self._stop.is_set():
            try:
                row = self._work.get(timeout=_COORDINATOR_TICK_SECONDS)
            except queue.Empty:
                continue
            try:
                self._deliver(row)
            except Exception as error:  # noqa: BLE001 - contained worker failure
                logger.warning(
                    "a delivery attempt failed with an unclassified error (%s)",
                    type(error).__name__,
                )

    # -- destination helpers ------------------------------------------------------------

    def _provenance_matches(self, row: McpEventSubscriptionRow) -> bool:
        """Whether the row's stored admission provenance still matches the
        deployment's current configuration. The current single-Profile
        compatibility restriction is carried and enforced: in compatibility
        mode the row's Profile must be the deployment's currently configured
        compatibility identity, so a previously subscribed Profile cannot
        remain accepted after that identity changes."""
        if (
            row.admission_mode != self._provenance.admission_mode
            or row.resource_scope != self._provenance.resource_scope
            or row.issuer != self._provenance.issuer
        ):
            return False
        if row.admission_mode == ADMISSION_MODE_COMPATIBILITY:
            return (
                self._provenance.compat_profile_id is not None
                and row.profile_id == self._provenance.compat_profile_id
            )
        return True

    def _validated_destination(self, row: McpEventSubscriptionRow) -> WebhookDestination | None:
        """Re-validate the row's stored callback destination, failing closed."""
        try:
            return parse_webhook_destination_url(row.callback_url)
        except WebhookDestinationError:
            return None

    # -- outbound attempt (worker thread) -----------------------------------------------

    def _acquire_host(self, host_key: str) -> bool:
        """Take this process's single send slot for one destination host."""
        with self._state_lock:
            if host_key in self._in_flight_hosts:
                return False
            self._in_flight_hosts.add(host_key)
            return True

    def _release_host(self, host_key: str) -> None:
        with self._state_lock:
            self._in_flight_hosts.discard(host_key)

    def _deliver(self, row: DeliveryRecordRow) -> None:
        """Run one claimed delivery: admit, send, settle — fully contained.

        The durable claim (taken by the coordinator with its attempt already
        counted) is re-proven and all authority is re-established in the
        send-admission composition BEFORE any request is admitted; the
        current signing material is resolved inside that same composition.
        Only the classified outcomes settle the row; an unclassified
        internal failure consumes nothing and is retried within the same
        bounded budget. The per-host single-flight gate and the shared
        process-wide send capacity bound every outbound effect inside this
        process; a colliding or capacity-blocked worker returns its claim
        unharmed."""
        token = _claim_token(row)
        if token is None:
            # Only claimed rows are ever enqueued; a defensive refusal keeps
            # an unclaimed row from ever reaching the network path.
            return
        host_key = row.destination_key
        if not self._acquire_host(host_key):
            # Another worker of this process is already sending to that
            # host: yield the claim back with its consumed attempt restored
            # — local contention never burns the durable budget.
            self._yield_claim(row)
            return
        if not self._send_capacity.acquire(blocking=False):
            self._release_host(host_key)
            self._yield_claim(row)
            return
        with self._state_lock:
            self._in_flight_sends += 1
        try:
            try:
                admission = self._admit_send(row, token)
            except _ConfirmedLoss as loss:
                # The attempt's own bounded outbound admission (per-host
                # single-flight and the shared send capacity) is already
                # held for this exact send.
                self._terminate_for_confirmed_loss(loss.row, loss.code, holds_admission=True)
                return
            except _ClaimLost:
                return
            except (_AdmissionSuperseded, _AdmissionExpired, _EventLost):
                self._settle(row, STATE_ABANDONED, None)
                return
            except ConflictError:
                # No safe signing snapshot (dangling/malformed owned
                # reference): the send is refused, never unsafely retried.
                self._settle(row, STATE_ABANDONED, None)
                return
            except ApplicationError:
                # Dependency unavailability (the grant/subject authority, or
                # the account-deletion barrier): boundedly retryable, never a
                # revocation claim and never a termination.
                self._settle_bounded_retry(row, self._clock())
                return
            except psycopg.Error as error:
                logger.warning(
                    "a delivery send admission failed against the database (%s)",
                    type(error).__name__,
                )
                self._settle_bounded_retry(row, self._clock())
                return
            try:
                evidence = self._attempt_send(row, admission)
            except psycopg.Error as error:
                logger.warning(
                    "a delivery send attempt failed against the database (%s)",
                    type(error).__name__,
                )
                self._settle_bounded_retry(row, self._clock())
                return
            outcome = classify_attempt_outcome(
                evidence,
                now=self._clock(),
                attempts=row.attempts,
                retry_deadline=row.retry_deadline,
            )
            self._settle(row, outcome.state, outcome.due_at)
        finally:
            with self._state_lock:
                self._in_flight_sends -= 1
            self._send_capacity.release()
            self._release_host(host_key)

    def _admit_send(self, row: DeliveryRecordRow, claim_token: UUID) -> _Admission:
        """Durably admit one outbound attempt, or raise the typed refusal.

        The send-admission composition: the row's Profile is read first, and
        under the Profile root lock the account-deletion barrier runs BEFORE
        the subscription row lock — the established Profile-first lock
        order, so admission can never deadlock with account deletion. Under
        the row lock, the exact accepted activation generation, the
        unexpired grant, the deployment admission provenance (the configured
        compatibility identity included), the live OAuth session grant, and
        the Profile/Workspace/Task ownership are all re-proven; the
        subscription's event contract is judged by the catalog descriptor
        under the lock; the occurrence is re-read through the focused
        authorized read and re-projected through the one canonical
        allowlisted projector; the CURRENT signing material is resolved
        inside this same transaction (never from an earlier snapshot, never
        after the commit); and only then does the claim's durable admission
        commit (fenced on the claim token). No network request is ever made
        before this has committed. A concurrent subscription refresh within
        the same live generation linearizes here under the fresh revision —
        never a stale secret or authority."""
        current_plain = get_subscription(self._pool, subscription_id=row.subscription_id)
        if current_plain is None:
            raise _AdmissionSuperseded()
        with composed_transaction(self._pool) as transaction_pool:
            # The established Profile-first lock order (issue #544): the
            # account-deletion barrier conflicts with deletion before any
            # subscription row lock is taken.
            lock_profile_for_subscription_mutation(
                transaction_pool, profile_id=current_plain.profile_id
            )
            try:
                require_account_operational(transaction_pool, profile_id=current_plain.profile_id)
            except NotFoundError as error:
                raise _ConfirmedLoss(current_plain, "not_found") from error
            current = get_subscription_for_update(
                transaction_pool, subscription_id=row.subscription_id
            )
            if current is None or current.activation_generation != row.activation_generation:
                raise _AdmissionSuperseded()
            # The fresh authoritative admission time: the grant's expiry is
            # judged under the lock against the authoritative DB clock —
            # never against a timestamp captured before the locks were
            # acquired (issue #529 review).
            server_now = read_server_time(transaction_pool)
            if current.expires_at <= server_now:
                raise _AdmissionExpired()
            if not self._provenance_matches(current):
                raise _ConfirmedLoss(current, "unsupported")
            if event_descriptor(current.event_name) is None:
                # The subscription's event contract itself is gone from the
                # catalog: a confirmed contract loss for the exact
                # generation. One unprojectable committed fact below is
                # never this.
                raise _ConfirmedLoss(current, "unsupported")
            try:
                require_current_session_grant(transaction_pool, row=current)
            except SubscriptionForbiddenError as error:
                raise _ConfirmedLoss(current, "forbidden") from error
            try:
                require_profile_workspace(
                    transaction_pool,
                    profile_id=current.profile_id,
                    workspace_id=current.workspace_id,
                )
                if current.task_id is not None:
                    require_workspace_task(
                        transaction_pool,
                        profile_id=current.profile_id,
                        workspace_id=current.workspace_id,
                        task_id=current.task_id,
                    )
            except NotFoundError as error:
                raise _ConfirmedLoss(current, "not_found") from error
            try:
                public = read_workflow_event_for_owner(
                    transaction_pool,
                    profile_id=current.profile_id,
                    workspace_id=current.workspace_id,
                    workflow_event_id=row.workflow_event_id,
                )
            except NotFoundError as error:
                raise _EventLost() from error
            try:
                occurrence = project_occurrence(public)
            except UnprojectableEventError as error:
                # One committed fact that cannot be projected through the
                # one canonical allowlisted projector is THIS delivery's
                # refusal — never the subscription's termination: the
                # contract itself was already judged above under the lock.
                with self._state_lock:
                    self.occurrences_discarded_unprojectable += 1
                raise _EventLost() from error
            if current.task_id is not None and public.task_id != current.task_id:
                # Unreachable by the acceptance contract (defense in depth):
                # the immutable occurrence's scope disagrees with the filter.
                raise _AdmissionSuperseded()
            destination = self._validated_destination(current)
            if destination is None:
                # The stored destination no longer parses: the delivery is
                # refused, never unsafely retried.
                raise _AdmissionSuperseded()
            # The CURRENT signing material resolves inside the final locked
            # admission transaction — never from an earlier snapshot and
            # never after the commit; only the bounded outbound effect
            # follows the committed admission.
            secrets = resolve_delivery_signing_secrets(
                transaction_pool, row=current, now=self._clock()
            )
            if not refresh_claim_admission(
                transaction_pool,
                subscription_id=row.subscription_id,
                activation_generation=row.activation_generation,
                workflow_event_id=row.workflow_event_id,
                claim_token=claim_token,
                revision_evidence=current.revision,
            ):
                raise _ClaimLost()
            return _Admission(
                row=current,
                occurrence=occurrence,
                destination=destination,
                secrets=secrets,
            )

    def _attempt_send(self, row: DeliveryRecordRow, admission: _Admission) -> object:
        """Issue one bounded signed POST through the shared #551 boundary.

        The signing material is the redacted holders resolved inside the
        committed admission transaction — never re-resolved after the
        commit against a stale subscription snapshot; the body is the exact
        standard occurrence object; and the message id is the one generated
        at acceptance — reused for every attempt and for ambiguous
        outcomes. Nothing about the destination, body, or response is ever
        logged."""
        body = json.dumps(admission.occurrence, separators=(",", ":")).encode("utf-8")
        return self._transport.post(
            admission.destination,
            body,
            subscription_id=str(row.subscription_id),
            message_id=row.message_id,
            secrets=admission.secrets,
        )

    def _settle(self, row: DeliveryRecordRow, state: str, due_at: datetime | None) -> None:
        """Settle one classified outcome under claim fencing (contained)."""
        token = _claim_token(row)
        if token is None:
            return
        try:
            settle_claim(
                self._pool,
                subscription_id=row.subscription_id,
                activation_generation=row.activation_generation,
                workflow_event_id=row.workflow_event_id,
                claim_token=token,
                state=state,
                due_at=due_at,
            )
        except psycopg.Error as error:
            # An unsettled claim recovers through the lease without
            # replenishing its consumed attempt budget.
            logger.warning("a delivery settlement failed (%s)", type(error).__name__)

    def _settle_bounded_retry(self, row: DeliveryRecordRow, now: datetime) -> None:
        """Settle one bounded retry (base backoff) or abandon when exhausted."""
        due_at = next_retry_due(
            now=now,
            attempts=row.attempts,
            retry_deadline=row.retry_deadline,
            receiver_delay_seconds=None,
        )
        if due_at is None:
            self._settle(row, STATE_ABANDONED, None)
        else:
            self._settle(row, STATE_PENDING, due_at)

    # -- server-initiated termination ---------------------------------------------------

    def _terminate_for_confirmed_loss(
        self, row: McpEventSubscriptionRow, code: str, *, holds_admission: bool = False
    ) -> None:
        """Terminate one subscription after a confirmed loss, then notify once.

        The current grant state is read first: the termination snapshot and
        removal are conditioned on the CURRENT generation and revision, and
        on the grant still being live — a superseding replacement, an
        advanced revision, or a grant whose TTL has passed omits the signal
        (TTL expiry is never a termination). A narrow redacted signing
        snapshot is then taken in trusted memory (a resolution conflict
        yields no snapshot and no signal); the exact still-current
        generation is then removed atomically together with its owned Vault
        references — the delivery bookkeeping cascades with the removal,
        discarding its queued work. Only after the removal commits is the
        one best-effort signed ``terminated`` control envelope attempted,
        with a fresh high-entropy id, through the SAME shared process-wide
        outbound admission limits as ordinary sends (per-host single-flight
        and the bounded send capacity); an unavailable slot omits the
        signal. The envelope's ``error.code`` is the pinned integer code for
        the loss vocabulary. The attempt is never retried and never blocks
        aggregate deletion. ``holds_admission`` marks the send-admission
        invocation, whose bounded outbound admission (the exact host's
        single-flight slot and one capacity permit) is already held for the
        attempt the loss was proven on; the maintenance invocation takes
        its own bounded admission for the one notice."""
        message = _TERMINATION_MESSAGES[code]
        now = self._clock()
        current = read_subscription_grant_state(self._pool, subscription_id=row.id)
        if (
            current is None
            or current.activation_generation != row.activation_generation
            or current.revision != row.revision
            or current.expires_at <= now
        ):
            # A replacement generation or revision exists, or the former
            # grant expired: no stale termination send, and TTL expiry is
            # never a termination.
            with self._state_lock:
                self.termination_notices_omitted += 1
            return
        try:
            secrets = resolve_delivery_signing_secrets(self._pool, row=current, now=now)
        except ConflictError:
            secrets = ()
        # The removal's authoritative time is captured at the call — after
        # the signing snapshot resolution and taken under the removal's own
        # row lock — never the timestamp captured at the function's start.
        removed = deactivate_subscription(
            self._pool,
            subscription_id=row.id,
            activation_generation=current.activation_generation,
            revision=current.revision,
            now=self._clock(),
        )
        destination = None if not secrets else self._validated_destination(current)
        if not removed or destination is None:
            # The removal lost a race (a superseding refresh or an explicit
            # unsubscribe won), or no safe signing/destination snapshot:
            # omit the signal, record sanitized evidence, and stay
            # terminated where authoritative storage is available.
            with self._state_lock:
                self.termination_notices_omitted += 1
            return
        host_key: str | None = None
        if not holds_admission:
            host_key = destination_key_for(destination)
            if not self._acquire_host(host_key):
                with self._state_lock:
                    self.termination_notices_omitted += 1
                return
            if not self._send_capacity.acquire(blocking=False):
                self._release_host(host_key)
                with self._state_lock:
                    self.termination_notices_omitted += 1
                return
        try:
            # The final control-message admission point (issue #529), run
            # INSIDE the bounded outbound admission's cleanup scope so a
            # refusal or a failure here can never leak the host slot or the
            # capacity permit: the former grant's expiry is rechecked
            # against fresh time, and a replacement generation now
            # installed under the same deterministic subscription id
            # refuses the one notice. The former grant cannot be re-read
            # (it is gone); the snapshot's destination and signing
            # material are already in trusted memory and no database
            # transaction is held across the send.
            if current.expires_at <= self._clock():
                with self._state_lock:
                    self.termination_notices_omitted += 1
                return
            replacement = read_subscription_grant_state(self._pool, subscription_id=row.id)
            if replacement is not None:
                with self._state_lock:
                    self.termination_notices_omitted += 1
                return
            envelope = {
                "type": "terminated",
                "error": {"code": _TERMINATION_ERROR_CODES[code], "message": message},
            }
            body = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
            message_id = _TERMINATED_MESSAGE_ID_PREFIX + token_secrets.token_hex(16)
            try:
                self._transport.post(
                    destination,
                    body,
                    subscription_id=str(row.id),
                    message_id=message_id,
                    secrets=secrets,
                )
            except Exception as error:  # noqa: BLE001 - the one notice is never retried
                logger.warning("the termination notice was omitted (%s)", type(error).__name__)
                with self._state_lock:
                    self.termination_notices_omitted += 1
                return
            with self._state_lock:
                self.termination_notices_sent += 1
        finally:
            if host_key is not None:
                self._send_capacity.release()
                self._release_host(host_key)

    # -- bounded maintenance --------------------------------------------------------------

    def _run_maintenance(self) -> None:
        """Run the bounded maintenance passes on the fixed cadence (contained)."""
        while not self._stop.is_set():
            try:
                self._maintenance_pass()
            except Exception as error:  # noqa: BLE001 - contained maintenance failure
                logger.warning("the delivery maintenance pass failed (%s)", type(error).__name__)
            self._stop.wait(self._maintenance_interval.total_seconds())

    def _maintenance_pass(self) -> None:
        """One bounded maintenance pass while MCP is enabled.

        Stale/expired claims return to the due state without replenishment
        (past-deadline and exhausted claims terminalize instead), pending
        work that can never be dispatched again — past its absolute
        deadline, beyond its attempt budget, or bound to a superseded
        generation — is terminalized, terminal rows past both retention
        cutoffs are reclaimed boundedly, the #544 lifecycle cleanup
        reclaims expired subscriptions and prior references, and one fair
        revalidation page re-proves current grant, subject, and contract
        facts even when subscriptions are quiet."""
        now = self._clock()
        max_attempts = 1 + MAX_ADDITIONAL_ATTEMPTS
        try:
            recover_expired_claims(
                self._pool, now=now, limit=RETENTION_BATCH, max_attempts=max_attempts
            )
        except psycopg.Error as error:
            logger.warning("the delivery lease-recovery pass failed (%s)", type(error).__name__)
        try:
            abandon_inadmissible_deliveries(
                self._pool, now=now, limit=RETENTION_BATCH, max_attempts=max_attempts
            )
        except psycopg.Error as error:
            logger.warning("the delivery inadmissibility pass failed (%s)", type(error).__name__)
        try:
            cleanup_retained_deliveries(
                self._pool,
                retry_cutoff=now,
                accepted_cutoff=now - LIVE_HINT_MAX_AGE,
                limit=RETENTION_BATCH,
            )
        except psycopg.Error as error:
            logger.warning("the delivery retention pass failed (%s)", type(error).__name__)
        try:
            bounded_subscription_cleanup_pass(self._pool, now=now)
        except psycopg.Error as error:
            logger.warning("the subscription cleanup pass failed (%s)", type(error).__name__)
        self._revalidate_page(now)

    def _revalidate_page(self, now: datetime) -> None:
        """Revalidate one fair, bounded page of live subscriptions.

        The (created_at, id) cursor advances through the live rows across
        passes and wraps to the beginning when a short page ends the scan —
        no row is ever permanently starved, and nothing is cached as send
        authority."""
        after_created_at, after_id = self._revalidation_cursor or (
            _FAIR_SCAN_BEGINNING,
            _FIRST_SCAN_ID,
        )
        try:
            page = list_live_subscriptions_page(
                self._pool,
                now=now,
                after_created_at=after_created_at,
                after_id=after_id,
                limit=REVALIDATION_BATCH,
            )
        except psycopg.Error as error:
            logger.warning("the delivery revalidation page failed (%s)", type(error).__name__)
            return
        for row in page:
            try:
                self._revalidate_subscription(row, now)
            except ApplicationError as error:
                logger.warning(
                    "the revalidation of one subscription failed (%s)",
                    type(error).__name__,
                )
        if len(page) < REVALIDATION_BATCH:
            self._revalidation_cursor = None
        else:
            self._revalidation_cursor = (page[-1].created_at, page[-1].id)

    def _revalidate_subscription(self, row: McpEventSubscriptionRow, now: datetime) -> None:
        """Re-prove one observed subscription's current facts (quiet periods).

        A provenance or catalog mismatch is a confirmed contract loss; a
        confirmed session-grant loss is a confirmed revocation; a deleted
        Workspace or Task subject is a confirmed subject loss. An
        unavailable grant/subject authority is skipped for this pass — it
        is never a revocation claim and never a termination. The removal
        itself re-proves the exact generation and revision under the row
        lock, so a racing refresh or unsubscribe can never be terminated by
        a stale observation."""
        if not self._provenance_matches(row) or event_descriptor(row.event_name) is None:
            self._terminate_for_confirmed_loss(row, "unsupported")
            return
        try:
            require_profile_workspace(
                self._pool, profile_id=row.profile_id, workspace_id=row.workspace_id
            )
            if row.task_id is not None:
                require_workspace_task(
                    self._pool,
                    profile_id=row.profile_id,
                    workspace_id=row.workspace_id,
                    task_id=row.task_id,
                )
        except NotFoundError:
            self._terminate_for_confirmed_loss(row, "not_found")
            return
        try:
            require_current_session_grant(self._pool, row=row)
        except ExternalOperationUncertainError:
            # The revocation authority is unavailable: deny by omission for
            # this pass, never a falsely revoked grant.
            return
        except ApplicationError:
            self._terminate_for_confirmed_loss(row, "forbidden")
            return
        _ = now  # the observed row already carries the page's liveness bound
