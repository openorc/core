"""The process-owned detached-turn observation host (detached agent turns,
issues #323/#348).

The application-lifecycle component that receives detached-turn completions
without keeping any OpenOrc local worker slot or bridge RPC blocked for the
turn's lifetime. The host is a process/application-lifecycle concern owned by
the serving lifespan — the regular-mode API process and, since issue #346,
the queue-mode API/control-plane process that hosts the one long-lived
observer independent of RQ workhorse processes; the shared settlement seam
(:mod:`openorc.services.task_detached_turn_correlation`) remains the sole
workflow authority, and the owning Level 1 dispatch services (migrated in
issue #325) remain the only intended callers of the registration seam.

The host is runtime-neutral: it owns the bounded registry of exact-session
observations, the registration gates and their typed refusals, the
per-session lifecycle lease, the delivery routing into the settlement seam,
the reconnection policy, and the #324 post-commit bootstrap continuation
trigger. Every runtime-native mechanic — attachment, subscription, native
evidence wrapping, and the classification of which native evidence proves or
counters an admitted turn — lives behind the injected
:class:`DetachedTurnObservationSource` port, implemented by the concrete
runtime integration. The host never imports a runtime integration and never
interprets native evidence.

- One host owns the serving process's observation resources: a bounded
  registry of exact session observations, each attached through the same
  current trusted Connection/credential resolution the runtime attachment
  composition uses. It is never a browser SSE surface, never an
  unauthenticated callback, and never a per-operation attachment.
- ``register_session`` is the positively-required pre-admission gate: the
  runtime integration cannot replay an arbitrary missed terminal result, so
  a dispatch whose completion observation this host owns must not admit a
  turn without an actively observed exact session. Every failure to
  establish that observation — host unavailable, capacity exhausted,
  attachment, attachment-configuration, or subscription failure,
  unresolvable binding — is a typed refusal the dispatch routes through the
  existing pre-effect failure machinery; a refusal never degrades into
  unobserved dispatch.
- Delivered terminal observations route through the settlement seam within
  the observation's own authenticated Connection/Workspace scope; the
  evidence envelope's own session identity is authoritative and no identity
  is ever taken from payload contents, timestamps, or snapshots. Duplicate
  and late delivery is deduplicated at the durable seam boundary, and
  turn-start observations route through the read-only start corroboration.
- Post-settlement cleanup is coordinated with successor registration by one
  small per-session lifecycle lease: a successor's registration renews the
  session's observation lease, and a cleanup whose lease has since been
  renewed leaves the live observation in place — turn A's cleanup can never
  disconnect the observation turn B legitimately acquired after turn A's
  atomic settlement released the outstanding-turn constraint. The
  single-outstanding-turn invariant is relied upon unchanged.
- Reconnection is bounded and best-effort: when a connection's attachment
  proves unusable the next registration re-attaches through a fresh trusted
  read, re-establishes the registry's still-outstanding session
  observations, and consults the integration's status-only evidence for
  outstanding admitted receipts through the seam's classification — where a
  completed status alone is never success evidence and an unusable record
  fails closed. There is no blanket polling, no idle-reset timer, no assumed
  gap-free host lifetime, and no invention of missing formal results: a host
  that died loses its in-memory registry by design, and previously
  outstanding receipts stay unresolved under the accepted v1 fail-closed
  recovery bounds. The queue-mode hosting (issue #346) narrows exactly that
  window with one bounded durable restart reconciliation at host start:
  outstanding receipts are re-proven through the existing registration
  gates — READY/LOST bindings through their immutable identity, CONNECTING
  initialization sessions through their receipt's provisional identity — and
  admitted receipts get the same bounded status-only consultation, where a
  completed status alone still never fabricates a result and an unprovable
  candidate is skipped without recreating or redispatching anything.
- Each observation carries the receipt-bound operation epoch of its exact
  outstanding turn (issue #341, as amended by issue #444): the epoch binds
  to the outstanding receipt's identity and advances — resetting its
  start correlation — whenever a registration resolves a different
  outstanding receipt, including on the successor-guard path that reuses a
  live subscription. The epoch proves its operation eligible only when its
  receipt is autonomous (a formal family, never the discussion family) and
  its admitted turn's start was positively attributed; no model-activity
  proof exists or is required. A usage signal additionally drives the
  shared best-effort cost-evaluation engine
  (:class:`openorc.services.cline_usage_observation.SessionCostEvaluationDriver`)
  over the neutral usage consultation and this operation eligibility, so
  the existing cost policy enforces while the dispatch worker is gone — the
  cost rule lives entirely in ``task_cost_accounting`` and the shared E10b
  machinery. On every positively established termination (settled result,
  observed failure, result-not-applied, interrupted turn, staged early
  completion, and the positively settling status-only reconciliations) the
  host also attempts the exact session's explicit checkpoint-only terminal
  cost evaluation (``run_terminal_checkpoint``, issue #445) strictly after
  the settlement committed and strictly before the observation cleanup
  releases the capability — checkpoint-only accounting that never consults
  the operation eligibility seam, never delays the settlement, and never
  blocks the workflow on an unavailable reading.
- The bounded stranded-initialization recovery pass (issue #496) is the
  Owner-invoked Workspace/Repository Refresh's runtime unit, executed by this
  host: candidates are re-derived from durable state, re-proven through the
  existing establishment registration gate, consulted through the source's
  status-only evidence, and settled through the shared seam only where the
  outcome is positively classified and no in-flight delivery owns the
  completion; ambiguous evidence and unestablishable observations stay
  honestly unresolved. The live reconciliation paths' completed-status
  semantics are unchanged.
- The Task-scoped presentation-interest lifecycle (issue #425): beside the
  operational registration seam, the host acquires and releases bounded,
  demand-driven presentation interest for authorized Task sessions through
  the source's optional ``observe_presentation`` capability (duck-typed
  fail-closed exactly like the usage consultation). Acquisition authorizes
  the authenticated Owner Workspace/Task strictly before any runtime access,
  resolves only the Task's own existing exact bindings and their admitted
  Connections (idle sessions included), and returns opaque per-consumer
  handles exposing only the scoped internal identity — never the external
  session identity. Multiple consumers share the underlying source
  observation; release is idempotent and retires exactly that consumer;
  known loss arrives as the source's ``INVALIDATED`` event. The delivery
  boundary re-proves the retained authenticated Profile's current
  authorization and the exact unchanged binding identity before exposing
  anything — a revocation or binding change discards the buffered
  observations and retires the consumer's resources — and delivers only the
  neutral internal-identity projection: the source event's external runtime
  coordinates are never exposed. Presentation-
  created Connection attachments are host-tracked and released once no
  presentation consumer and no operational registry entry requires them; a
  disconnected connection with operational registry entries defers to the
  mandatory operational attach, and presentation acquisition never invokes
  the operational reconnect reconciliation. Presentation interest never
  creates or renews a receipt operation epoch, never drives a cost
  evaluation, and carries no workflow authority; at any bound it reports a
  typed availability outcome and always yields to mandatory operational
  observation.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Protocol
from uuid import UUID

from openorc.adapters.agent_runtime.telemetry import (
    PresentationObservation,
    TelemetryEventKind,
    TelemetryFreshness,
    TelemetryUsage,
)
from openorc.domain.connections import AdapterType, Connection, WorkflowRole
from openorc.domain.detached_turns import (
    OWNER_REVIEWER_DISCUSSION_FAMILY,
    DetachedTurnObservationSourceError,
    InitializationRecoveryCandidate,
    NativeTurnEvidence,
    ObservationLease,
    ObservedTurnEvidence,
    OutstandingTurnObservationCandidate,
    SessionUsageReading,
    TaskDetachedTurnReceiptStatus,
    TurnEvidenceFamily,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence.detached_turns import (
    MAX_INITIALIZATION_RECOVERY_CANDIDATES,
    find_outstanding_session_initialization_receipt,
    get_outstanding_task_detached_turn_receipt,
    list_outstanding_turn_observation_candidates,
    list_stranded_initialization_recovery_candidates,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.sessions import (
    find_task_agent_session_binding,
    get_task_agent_session_by_id,
    list_task_agent_sessions,
)
from openorc.services.cline_usage_observation import (
    InterruptDispatch,
    SessionCostEvaluationDriver,
)
from openorc.services.connection_credentials import (
    ControlEndpointSecret,
    resolve_connection_runtime_credential,
)
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    ObservationRegistrationRefusedError,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.task_authorized_retry_submission import AuthorizedRetrySubmission
from openorc.services.task_completion_handoff import DetachedTurnCompletionHandoff
from openorc.services.task_detached_turn_correlation import (
    TurnEvidenceClassifier,
    TurnSettlementKind,
    TurnStartCorroboration,
    TurnStatusClassification,
    TurnStatusClassificationKind,
    check_turn_start_identity,
    classify_acknowledged_turn_status,
    settle_observed_turn_completion,
    settle_status_confirmed_initialization_outcome,
)
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_task

__all__ = [
    "DetachedTurnObservationRegistrar",
    "DetachedTurnObservationSourceError",
    "DetachedTurnObservationHost",
    "InitializationRecoveryOutcome",
    "InitializationRecoveryUnit",
    "DetachedTurnObservationSource",
    "ObservationAttachmentInputs",
    "ObservationRegistrationRefusalReason",
    "PresentationDelivery",
    "PresentationInterestAvailability",
    "PresentationInterestRefusalReason",
    "PresentationInterestStatus",
    "SessionUsageConsultationSource",
    "TaskPresentationInterestAcquisition",
    "TaskSessionPresentationInterest",
    "TaskPresentationSessionOutcome",
]

logger = logging.getLogger(__name__)

_TRACER_SCOPE: Final[str] = "openorc.services.task_detached_turn_observation"
_REGISTER_SPAN_NAME: Final[str] = "detached_turn_observation.register_session"
_REGISTER_ESTABLISHMENT_SPAN_NAME: Final[str] = (
    "detached_turn_observation.register_establishment_session"
)
_INGEST_SPAN_NAME: Final[str] = "detached_turn_observation.ingest_turn_evidence"
_RECONNECT_SPAN_NAME: Final[str] = "detached_turn_observation.reconnect_connection"

# The defensive host bound beyond the structural one: observations exist
# only for sessions with an outstanding receipt, themselves bounded by the
# session admission capacity. A registration beyond the cap is the typed
# refusal below — it blocks the admission rather than degrading observation.
_MAX_CONCURRENT_SESSION_OBSERVATIONS: Final[int] = 128

# The settlement classifications after which the session's observation has
# nothing further to wait for. Every other classification keeps observing:
# a staged early completion still awaits its acknowledgement, a rejected
# stale duplicate may precede the fresh completion, and an unresolved
# observation is retained rather than abandoned.
_CLEANUP_SETTLEMENT_KINDS: Final[frozenset[TurnSettlementKind]] = frozenset(
    {
        TurnSettlementKind.SETTLED_VALIDATED_RESULT,
        TurnSettlementKind.SETTLED_OBSERVED_FAILURE,
        TurnSettlementKind.SETTLED_RESULT_NOT_APPLIED,
        TurnSettlementKind.SETTLED_INTERRUPTED_TURN,
        TurnSettlementKind.NO_OUTSTANDING_RUN,
    }
)

# The settlement classifications that POSITIVELY establish the observed
# turn's termination (issue #445): after one of these, the host attempts
# the exact session's checkpoint-only terminal cost evaluation — one
# explicit cumulative read and checkpoint through the still-composed cost
# driver, strictly after the settlement committed and strictly before the
# observation cleanup releases the capability. A staged early completion is
# positively delivered and durably staged termination evidence, so it
# checkpoints too; its later acknowledgement-attach settlement is the
# high-water no-op. Admitted, unresolved, no-outstanding-run, duplicate,
# and stale outcomes establish nothing and checkpoint nothing.
_TERMINAL_CHECKPOINT_SETTLEMENT_KINDS: Final[frozenset[TurnSettlementKind]] = frozenset(
    {
        TurnSettlementKind.SETTLED_VALIDATED_RESULT,
        TurnSettlementKind.SETTLED_OBSERVED_FAILURE,
        TurnSettlementKind.SETTLED_RESULT_NOT_APPLIED,
        TurnSettlementKind.SETTLED_INTERRUPTED_TURN,
        TurnSettlementKind.STAGED_PENDING_ACKNOWLEDGEMENT,
    }
)

# The status-only reconciliation classifications that POSITIVELY settle the
# receipt's turn to terminal (issue #445): the same checkpoint-only terminal
# evaluation rides those settlements through the entry's still-live
# observation. Unresolved and never-success classifications establish
# nothing and checkpoint nothing.
_TERMINAL_CHECKPOINT_STATUS_KINDS: Final[frozenset[TurnStatusClassificationKind]] = frozenset(
    {
        TurnStatusClassificationKind.CLASSIFIED_FAILURE,
        TurnStatusClassificationKind.RESULT_NOT_APPLIED,
    }
)


class ObservationRegistrationRefusalReason(StrEnum):
    """The closed vocabulary of positive-observation registration refusals.

    The safe machine tokens a dispatch's pre-effect failure evidence may
    carry; no endpoint, credential, payload, or prompt material ever
    appears in a reason.
    """

    OBSERVER_UNAVAILABLE = "observer_unavailable"
    OBSERVER_AT_CAPACITY = "observer_at_capacity"
    SESSION_BINDING_UNRESOLVED = "session_binding_unresolved"
    OBSERVATION_ATTACHMENT_FAILED = "observation_attachment_failed"
    OBSERVATION_SUBSCRIPTION_FAILED = "observation_subscription_failed"
    # The detached establishment dispatch's typed carrier for a registration
    # failure that is not one of the host's own classified refusals
    # (issue #324): the same proven pre-effect condition, one safe token.
    OBSERVATION_REGISTRATION_FAILED = "observation_registration_failed"


class InitializationRecoveryOutcome(StrEnum):
    """The closed per-receipt outcome of one bounded recovery pass (issue #496).

    ``settled`` — the receipt truthfully settled to a terminal outcome
    through the owning services. ``deferred`` — a healthy observer's terminal
    delivery is in flight for the exact session; the observer owns the
    completion and the recovery yields. ``unresolved`` — the evidence was
    ambiguous or the settlement could not establish a terminal outcome;
    nothing was applied and unsafe advancement stays refused.
    ``unavailable`` — the observation or consultation could not be
    established for the exact receipt.
    """

    SETTLED = "settled"
    DEFERRED = "deferred"
    UNRESOLVED = "unresolved"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class InitializationRecoveryUnit:
    """One recovered candidate's bounded outcome (issue #496).

    Only the receipt's own safe stable identifiers and the closed outcome
    token; never a diagnostic payload, runtime material, or Workspace
    information.
    """

    receipt_id: UUID
    task_id: UUID
    outcome: InitializationRecoveryOutcome

    def __post_init__(self) -> None:
        for name in ("receipt_id", "task_id"):
            if not isinstance(getattr(self, name), UUID):
                raise ValueError(f"InitializationRecoveryUnit.{name} must be a UUID")
        if not isinstance(self.outcome, InitializationRecoveryOutcome):
            raise ValueError(
                "InitializationRecoveryUnit.outcome must be an InitializationRecoveryOutcome"
            )


@dataclass(frozen=True, slots=True)
class ObservationAttachmentInputs:
    """The neutral attachment inputs one observation connection needs.

    ``endpoint`` is the runtime integration's own connection endpoint and
    ``auth_token`` the current attach token resolved through the trusted
    credential path. Sensitive: the token is excluded from ``repr`` and
    never allowed into errors, logging, events, or call diagnostics.
    """

    endpoint: str
    auth_token: str

    def __post_init__(self) -> None:
        if not isinstance(self.endpoint, str) or not self.endpoint.strip():
            raise ValueError("ObservationAttachmentInputs.endpoint must be a non-empty string")
        if not isinstance(self.auth_token, str) or not self.auth_token.strip():
            raise ValueError("ObservationAttachmentInputs.auth_token must be a non-empty string")

    def __repr__(self) -> str:
        return f"ObservationAttachmentInputs(endpoint={self.endpoint!r}, auth_token=<withheld>)"


#: The trusted credential-resolution seam the composition injects: the same
#: current Connection/credential read the runtime attachment composition
#: uses, never an in-memory secret.
RuntimeCredentialResolver = Callable[..., tuple[Connection, ControlEndpointSecret]]

#: The adapter-owned endpoint resolution seam the composition injects: it
#: reads the Connection's safe configuration and returns the configured
#: endpoint, or ``None`` when none is configured; a malformed configuration
#: raises a ``ValueError`` subclass.
EndpointResolver = Callable[[Mapping[str, object]], str | None]


class DetachedTurnObservationSource(TurnEvidenceClassifier, Protocol):
    """The runtime integration's observation source port.

    The concrete integration owns its per-connection attachment lifecycle,
    its session subscriptions, the wrapping of its native events into
    neutral evidence envelopes, and the native interpretation behind the
    inherited :class:`TurnEvidenceClassifier` seam (issue #348). Failures of
    its own bounded transport mechanics surface as the typed
    :class:`DetachedTurnObservationSourceError`; unexpected exceptions
    propagate unchanged for the caller's own failure machinery.
    """

    def attach_connection(
        self, *, connection_id: UUID, inputs: ObservationAttachmentInputs
    ) -> None:
        """Establish the connection's observation attachment."""
        ...

    def connection_attached(self, connection_id: UUID) -> bool:
        """Whether the connection currently has a live observation attachment."""
        ...

    def observe_session(
        self,
        *,
        connection_id: UUID,
        external_session_id: str,
        deliver: Callable[[ObservedTurnEvidence], None],
    ) -> ObservationLease:
        """Establish the exact session's observation, delivering neutral
        evidence envelopes to ``deliver``, and return its lease."""
        ...

    def release_observation(self, lease: ObservationLease) -> None:
        """Release exactly the observation the lease was returned for."""
        ...

    def consult_status_evidence(
        self, *, connection_id: UUID, external_session_id: str
    ) -> NativeTurnEvidence:
        """Pull one bounded status-only evidence consultation."""
        ...

    def drop_connection(self, connection_id: UUID) -> None:
        """Discard an unusable connection attachment and its dead observations."""
        ...

    def dispose(self) -> None:
        """Release every source resource; idempotent and terminal."""
        ...


class SessionUsageConsultationSource(Protocol):
    """The optional neutral usage-consultation capability (issue #341).

    A structural capability beside :class:`DetachedTurnObservationSource`:
    a concrete integration MAY expose ``consult_session_usage`` to serve
    the observation host's detached-turn cost evaluations, exactly like
    the optional runtime capabilities beside ``AgentRuntimeAdapter``. The
    host duck-types the capability fail-closed: a source without it keeps
    every detached-turn observation behavior and simply never triggers a
    cost evaluation from its usage pulses. The returned reading is the
    neutral sanitized cumulative value — ``None`` is unknown truth.
    """

    def consult_session_usage(
        self, *, connection_id: UUID, external_session_id: str
    ) -> SessionUsageReading:
        """Read one bounded cumulative usage consultation."""
        ...


# --- the Task-scoped presentation-interest lifecycle (issue #425) ---------------

# The host's own defensive presentation-consumer bound beyond the source's
# per-session and per-attachment bounds: an optional consumer exists only for
# an authorized Task session and is always refused — never evicted — beyond
# the cap, yielding to mandatory operational observation.
_MAX_CONCURRENT_PRESENTATION_CONSUMERS: Final[int] = 256

_PRESENTATION_SPAN_NAME: Final[str] = "detached_turn_observation.acquire_task_presentation_interest"


class PresentationInterestAvailability(StrEnum):
    """The explicit acquisition outcome of one session's presentation interest."""

    REGISTERED = "registered"
    UNAVAILABLE = "unavailable"


class PresentationInterestRefusalReason(StrEnum):
    """The closed vocabulary of presentation-interest unavailability.

    Safe machine tokens only — no endpoint, credential, identity, or payload
    material ever appears in a reason. Deliberately disjoint from the
    detached-dispatch registration refusal vocabulary: an optional
    presentation outcome is never a workflow pre-effect failure and never
    blocks or degrades an admission.
    """

    HOST_UNAVAILABLE = "host_unavailable"
    PRESENTATION_UNSUPPORTED = "presentation_unsupported"
    OBSERVER_UNAVAILABLE = "observer_unavailable"
    OBSERVER_AT_CAPACITY = "observer_at_capacity"
    OBSERVATION_ATTACHMENT_FAILED = "observation_attachment_failed"
    OPERATIONAL_REGISTRATION_PENDING = "operational_registration_pending"
    SESSION_NOT_ESTABLISHED = "session_not_established"


class PresentationInterestStatus(StrEnum):
    """The lifecycle status of one acquired presentation-interest handle."""

    ACTIVE = "active"
    KNOWN_LOSS = "known_loss"
    RELEASED = "released"


@dataclass(frozen=True, slots=True)
class PresentationDelivery:
    """One neutral presentation observation bound to its internal identity.

    The consumed G5a event's own external runtime session identity (and its
    opaque native turn reference) are verified privately and never exposed:
    the delivery carries the internal TaskAgentSession identity plus the
    event's safe observational content only. Invalidation deliveries carry
    the same boundary. This is the shared host's consumer contract — the
    G5a adapter-internal event contract is unchanged.
    """

    task_agent_session_id: UUID
    kind: TelemetryEventKind
    freshness: TelemetryFreshness = TelemetryFreshness.UNKNOWN
    text: str | None = None
    truncated: bool = False
    tool_name: str | None = None
    tool_call_id: str | None = None
    tool_category: str | None = None
    duration_ms: int | float | None = None
    iteration: int | None = None
    had_tool_calls: bool | None = None
    tool_call_count: int | None = None
    notice_category: str | None = None
    notice_reason: str | None = None
    error_class: str | None = None
    recoverable: bool | None = None
    turn_usage: TelemetryUsage | None = None
    cumulative_usage: TelemetryUsage | None = None
    reasoning_tokens: int | float | None = None
    # The usage scope is unknown unless the runtime established it
    # independently; carried verbatim.
    usage_scope: str = "unknown"


@dataclass(frozen=True, slots=True)
class TaskPresentationSessionOutcome:
    """The explicit acquisition outcome of one existing Task role session.

    A registered outcome carries exactly the opaque per-consumer handle; an
    unavailable outcome carries exactly one safe machine reason and never a
    handle.
    """

    task_agent_session_id: UUID
    role: WorkflowRole
    availability: PresentationInterestAvailability
    interest: TaskSessionPresentationInterest | None = None
    unavailable_reason: PresentationInterestRefusalReason | None = None

    def __post_init__(self) -> None:
        if self.availability is PresentationInterestAvailability.REGISTERED:
            if self.interest is None or self.unavailable_reason is not None:
                raise ValueError(
                    "a registered presentation outcome carries exactly one interest handle"
                )
        elif self.interest is not None or self.unavailable_reason is None:
            raise ValueError("an unavailable presentation outcome carries exactly one safe reason")


@dataclass(frozen=True, slots=True)
class TaskPresentationInterestAcquisition:
    """The Task-scoped presentation acquisition outcome (issue #425).

    One outcome per existing Task role session in the bindings' durable
    order; an empty tuple means the Task has no existing sessions. Nothing
    here is durable and no workflow consequence exists.
    """

    task_id: UUID
    sessions: tuple[TaskPresentationSessionOutcome, ...]

    def registered(self) -> tuple[TaskSessionPresentationInterest, ...]:
        """Return the handles this acquisition registered, in outcome order."""
        return tuple(outcome.interest for outcome in self.sessions if outcome.interest is not None)


class TaskSessionPresentationInterest:
    """The opaque per-consumer handle of one acquired presentation interest.

    The neutral consumer contract of G5b2 (issue #425): only the scoped
    internal identity — Workspace, Task, internal TaskAgentSession ID, and
    the explicit role — is exposed; the external session identity and the
    underlying source observation stay host-private and never enter
    ``repr``, errors, logs, or any consumer-visible field. Observations are
    pull-based and bounded (the source's own ``PresentationObservation``
    buffer); known loss surfaces as the G5a ``INVALIDATED`` event from
    :meth:`drain`, which also retires this consumer; :meth:`release` is
    idempotent and retires exactly this consumer without touching any other
    consumer of the same session or any operational registration.
    """

    __slots__ = (
        "_buffer",
        "_connection_id",
        "_delivery_lock",
        "_external_session_id",
        "_host",
        "_lost",
        "_profile_id",
        "_retired",
        "role",
        "task_agent_session_id",
        "task_id",
        "workspace_id",
    )

    def __init__(
        self,
        *,
        host: DetachedTurnObservationHost,
        profile_id: UUID,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        role: WorkflowRole,
        connection_id: UUID,
        external_session_id: str,
        buffer: PresentationObservation,
    ) -> None:
        self._host = host
        self.workspace_id = workspace_id
        self.task_id = task_id
        self.task_agent_session_id = task_agent_session_id
        self.role = role
        self._profile_id = profile_id
        self._connection_id = connection_id
        self._external_session_id = external_session_id
        self._buffer = buffer
        self._lost = False
        self._retired = False
        self._delivery_lock = threading.Lock()

    def __repr__(self) -> str:
        return (
            f"TaskSessionPresentationInterest(workspace_id={self.workspace_id!r}, "
            f"task_id={self.task_id!r}, "
            f"task_agent_session_id={self.task_agent_session_id!r}, "
            f"role={self.role!r})"
        )

    def drain(self) -> Sequence[PresentationDelivery]:
        """Drain this consumer's bounded buffered observations.

        The delivery boundary re-proves the retained authenticated Profile's
        current authorization and the exact unchanged binding identity before
        exposing anything (issue #425): a revoked authorization or a changed
        binding discards every buffered observation and retires this
        consumer's resources — invalidated interest can never publish again.
        Delivery is coordinated with concurrent release under this consumer's
        own delivery lock, so retired interest never returns newly drained
        evidence. Every delivery is the neutral :class:`PresentationDelivery`
        projection bound to the internal TaskAgentSession identity; the
        source event's external runtime coordinates are verified privately
        and never exposed. Known loss — source attachment loss, an overflow
        invalidation, a failed currentness proof, or host disposal — arrives
        as the G5a ``INVALIDATED`` delivery.
        """
        if self._retired:
            return ()
        if not self._host._presentation_consumer_is_current(self):
            self._invalidate()
            return ()
        with self._delivery_lock:
            if self._retired:
                return ()
            deliveries: list[PresentationDelivery] = []
            for event in self._buffer.drain():
                if event.session_id != self._external_session_id:
                    # Defensive private identity verification: the source
                    # buffer already isolates sessions; a foreign identity is
                    # never projected and invalidates the interest.
                    self._invalidate()
                    return ()
                deliveries.append(
                    PresentationDelivery(
                        task_agent_session_id=self.task_agent_session_id,
                        kind=event.kind,
                        freshness=event.freshness,
                        text=event.text,
                        truncated=event.truncated,
                        tool_name=event.tool_name,
                        tool_call_id=event.tool_call_id,
                        tool_category=event.tool_category,
                        duration_ms=event.duration_ms,
                        iteration=event.iteration,
                        had_tool_calls=event.had_tool_calls,
                        tool_call_count=event.tool_call_count,
                        notice_category=event.notice_category,
                        notice_reason=event.notice_reason,
                        error_class=event.error_class,
                        recoverable=event.recoverable,
                        turn_usage=event.turn_usage,
                        cumulative_usage=event.cumulative_usage,
                        reasoning_tokens=event.reasoning_tokens,
                        usage_scope=event.usage_scope,
                    )
                )
            if any(delivery.kind is TelemetryEventKind.INVALIDATED for delivery in deliveries):
                self._invalidate()
            return tuple(deliveries)

    def release(self) -> None:
        """Release exactly this consumer's interest; idempotent.

        Coordinated with concurrent drains under this consumer's delivery
        lock: once released, no further drain returns evidence. Other
        consumers of the same session, and any operational registration, are
        untouched; the underlying shared source resource is released only
        when its final consumer leaves it.
        """
        with self._delivery_lock:
            if self._retired:
                return
            self._retired = True
            try:
                self._buffer.release()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning("presentation interest release failed (%s)", type(error).__name__)
            self._host._retire_presentation_consumer(self)

    def status(self) -> PresentationInterestStatus:
        """Return the handle's lifecycle status for consumer bookkeeping."""
        if self._lost:
            return PresentationInterestStatus.KNOWN_LOSS
        if self._retired:
            return PresentationInterestStatus.RELEASED
        return PresentationInterestStatus.ACTIVE

    def _invalidate(self) -> None:
        """Discard buffered observations and retire this consumer's resources.

        Invalidated interest — a failed delivery-boundary currentness proof,
        a foreign source identity, or a source-level invalidation — can
        never publish again.
        """
        self._lost = True
        self._retired = True
        try:
            self._buffer.release()
        except Exception as error:  # noqa: BLE001 - best-effort teardown
            logger.warning("presentation interest release failed (%s)", type(error).__name__)
        self._host._retire_presentation_consumer(self)

    def _release_quietly(self) -> None:
        """Host-teardown or doomed-install release: no bookkeeping calls."""
        with self._delivery_lock:
            self._retired = True
            try:
                self._buffer.release()
            except Exception as error:  # noqa: BLE001 - best-effort teardown
                logger.warning("presentation interest release failed (%s)", type(error).__name__)


class DetachedTurnObservationRegistrar(Protocol):
    """The registration seam the detached dispatches gate their admission on.

    The structural contract the Level 1 dispatch services duck-type
    fail-closed (``register_session`` / ``register_establishment_session``):
    the serving process's own :class:`DetachedTurnObservationHost` implements
    it directly, and the queue-mode dispatch worker implements the same seam
    over the private authenticated registration transport (issue #346) so its
    pre-enqueue gate attests a live observation registration in the hosting
    API/control-plane process. Both implementations raise the same typed
    :class:`ObservationRegistrationRefusedError` refusal taxonomy; a refusal
    is always a proven pre-effect condition and never degrades into an
    unobserved admission.
    """

    def register_session(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        """Establish the positive observation of one established session."""
        ...

    def register_establishment_session(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        """Establish the positive observation of one initializing session."""
        ...


class _TurnOperationEpoch:
    """The receipt-bound operation epoch of one exact outstanding turn (issue #341,
    as amended by issue #444).

    The epoch binds to the exact outstanding receipt's identity and carries
    only that turn's own correlation facts: whether the receipt is
    autonomous (a formal family — never the discussion family) and whether
    its admitted turn's start was positively attributed. No model-activity
    proof exists on the epoch — current authorized operation eligibility is
    receipt/operation/start correlation, never telemetry. The flags live on
    the epoch, so a successor registration's epoch replacement — atomically
    swapping the whole object under the registry lock — can never inherit,
    erase, or mix predecessor correlation: turn A's attribution can never
    qualify turn B, and predecessor cleanup acts only on the epoch it
    captured. The epoch holds no content and is never persisted: absent
    correlation stays honestly ineligible.
    """

    __slots__ = ("autonomous_turn", "receipt_id", "start_claimed")

    def __init__(self, *, receipt_id: UUID | None, autonomous_turn: bool) -> None:
        self.receipt_id = receipt_id
        self.autonomous_turn = autonomous_turn
        self.start_claimed = False

    def __repr__(self) -> str:
        return (
            f"_TurnOperationEpoch(receipt_id={self.receipt_id!r}, "
            f"autonomous_turn={self.autonomous_turn!r}, "
            f"start_claimed={self.start_claimed!r})"
        )


class _SessionObservation:
    """One registered exact-session observation and its lifecycle lease.

    ``lifecycle_token`` is the small successor guard: every registration
    that reuses the session's live observation renews it, and a cleanup
    whose lease has since been renewed leaves the observation in place.
    ``operation_epoch`` is the exact outstanding turn's receipt-bound
    operation epoch (issue #341, as amended by issue #444), replaced
    whenever a registration advances to a different outstanding receipt.
    """

    __slots__ = (
        "operation_epoch",
        "connection_id",
        "cost_evaluation",
        "external_session_id",
        "lifecycle_token",
        "observation_lease",
        "observed",
        "task_agent_session_id",
        "task_id",
        "terminal_delivery_in_flight",
        "workspace_id",
    )

    def __init__(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        self.workspace_id = workspace_id
        self.task_id = task_id
        self.task_agent_session_id = task_agent_session_id
        self.connection_id = connection_id
        self.external_session_id = external_session_id
        self.observed = False
        self.observation_lease: ObservationLease | None = None
        self.lifecycle_token = 0
        self.operation_epoch: _TurnOperationEpoch | None = None
        self.cost_evaluation: SessionCostEvaluationDriver | None = None
        # The in-flight terminal-delivery marker: set under the registry lock
        # while one delivered TURN_TERMINAL envelope is being routed through
        # the settlement seam, and cleared when that routing returns. The
        # stranded-initialization recovery pass consults it (issue #496) so a
        # healthy observer's in-flight attributable completion is never
        # preempted by a recovery settlement.
        self.terminal_delivery_in_flight = False


class DetachedTurnObservationHost:
    """The serving process's bounded detached-turn observation host.

    Constructed and started exactly once by the regular-mode serving
    lifespan and disposed deterministically at its teardown; construction
    creates no attachment, observation, or connection. Attachments are
    established lazily per Connection on first registration and shared by
    that connection's observed sessions through the injected source.
    """

    def __init__(
        self,
        database_pool_provider: Callable[[], DatabasePool],
        *,
        observation_source: DetachedTurnObservationSource,
        runtime_credential_resolver: RuntimeCredentialResolver = (
            resolve_connection_runtime_credential
        ),
        control_endpoint_resolver: EndpointResolver,
        completion_handoff: DetachedTurnCompletionHandoff | None = None,
        cost_limit_interrupt_dispatch: InterruptDispatch | None = None,
        retry_submission: AuthorizedRetrySubmission | None = None,
    ) -> None:
        self._pool_provider = database_pool_provider
        self._source = observation_source
        self._credential_resolver = runtime_credential_resolver
        self._endpoint_resolver = control_endpoint_resolver
        self._completion_handoff = completion_handoff
        # The F12 (issue #316) post-settlement authorized-retry submission
        # seam: the composition root supplies it so a settled observed
        # failure's committed RETRY_AUTHORIZED disposition arranges its one
        # typed F1 retry invocation strictly after the settlement committed.
        # An unwired seam arranges nothing; the committed authorization row
        # owns recovery. The seam never sleeps on this settlement path — the
        # executing F1 worker/job owns the due wait.
        self._retry_submission = retry_submission
        # The composition-rooted post-commit Interrupt dispatcher (issue
        # #341): the host drives the shared cost-evaluation engine with it
        # only when BOTH trusted seams exist — the source's neutral usage
        # consultation capability and this dispatcher. A source without the
        # consultation capability, or a composition without the dispatcher,
        # still observes every usage signal but never triggers a cost
        # evaluation: a cost-limit block is never composed without a
        # dispatch path for its registered Interrupts.
        self._cost_limit_interrupt_dispatch = cost_limit_interrupt_dispatch
        self._usage_consultation = getattr(observation_source, "consult_session_usage", None)
        self._cost_evaluation_supported = (
            callable(self._usage_consultation) and cost_limit_interrupt_dispatch is not None
        )
        # The optional G5a presentation capability (issue #425): duck-typed
        # fail-closed exactly like the usage consultation. A source without
        # it keeps every operational behavior and reports presentation
        # honestly unsupported.
        self._observe_presentation = getattr(observation_source, "observe_presentation", None)
        self._presentation_consumers: set[TaskSessionPresentationInterest] = set()
        self._presentation_consumer_counts: dict[UUID, int] = {}
        # The presentation-created Connection attachments this host owns
        # (issue #425): released once no presentation consumer and no
        # operational registry entry requires them — an operationally owned
        # attachment is never dropped here and existing operational
        # attachment management is unchanged.
        self._presentation_created_attachments: set[UUID] = set()
        self._lock = threading.Lock()
        self._started = False
        self._disposed = False
        self._sessions: dict[UUID, _SessionObservation] = {}
        self._attach_locks: dict[UUID, threading.Lock] = {}

    @property
    def disposed(self) -> bool:
        """Whether this host has been terminally disposed."""
        with self._lock:
            return self._disposed

    def start(self) -> None:
        """Mark the host running; idempotent, creates nothing."""
        with self._lock:
            if self._disposed:
                raise ConflictError(
                    "the detached-turn observation host has been disposed and cannot restart"
                )
            self._started = True

    def dispose(self) -> None:
        """Release every observation resource; idempotent and terminal.

        Stops admission first, then releases every session observation and
        disposes the source's connection attachments. Disposal never deletes
        or replaces an external session and never implies any workflow
        decision; outstanding receipts simply stay unobserved under the
        accepted v1 fail-closed recovery bounds.
        """
        with self._lock:
            if self._disposed:
                return
            self._disposed = True
            self._started = False
            sessions = list(self._sessions.values())
            self._sessions.clear()
            self._attach_locks.clear()
        for entry in sessions:
            lease = entry.observation_lease
            entry.observation_lease = None
            driver = entry.cost_evaluation
            entry.cost_evaluation = None
            if driver is not None:
                driver.dispose()
            if lease is not None:
                self._release_lease_quietly(lease)
        consumers = list(self._presentation_consumers)
        self._presentation_consumers.clear()
        self._presentation_consumer_counts.clear()
        self._presentation_created_attachments.clear()
        for consumer in consumers:
            consumer._release_quietly()
        self._source.dispose()

    def register_session(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        """Establish the positive detached-turn observation of one exact session.

        The pre-admission gate of the detached dispatch: returns only once
        the exact external session is actively observed through the
        connection's current trusted attachment. Every expected failure
        raises :class:`ObservationRegistrationRefusedError` — the admission
        must not proceed without the observation, because the runtime
        integration cannot replay an arbitrary missed terminal result; known
        attachment-configuration refusals (a missing, cross-Workspace,
        disabled, or non-Cline connection; an unusable credential reference;
        a missing or malformed control endpoint) are typed into the same
        refusal, and unexpected exceptions propagate unchanged for the
        caller's own failure machinery.

        The durable binding is proven within the authenticated
        Workspace/Connection scope before any secret access or dial; a
        registration whose identity tuple does not match the authoritative
        binding fails closed. A repeated registration of an already-observed
        session renews its lifecycle lease and reuses the live observation
        (the successor guard), never double-observing.
        """
        for name, value in (
            ("workspace_id", workspace_id),
            ("task_id", task_id),
            ("task_agent_session_id", task_agent_session_id),
            ("connection_id", connection_id),
        ):
            if not isinstance(value, UUID):
                raise InvalidCommandError(f"{name} must be a UUID")
        if not isinstance(external_session_id, str) or not external_session_id.strip():
            raise InvalidCommandError("external_session_id must be a non-empty string")
        with application_span(_TRACER_SCOPE, _REGISTER_SPAN_NAME) as span:
            annotate_span(
                span,
                operation=_REGISTER_SPAN_NAME,
                workspace_id=str(workspace_id),
                task_id=str(task_id),
                connection_id=str(connection_id),
            )
            self._require_running()
            binding = find_task_agent_session_binding(
                self._pool_provider(),
                workspace_id=workspace_id,
                connection_id=connection_id,
                external_session_id=external_session_id,
            )
            if binding is None or binding.task_id != task_id or binding.id != task_agent_session_id:
                logger.warning(
                    "detached-turn observation registration resolved no matching session "
                    "binding in its connection scope"
                )
                raise self._refusal(ObservationRegistrationRefusalReason.SESSION_BINDING_UNRESOLVED)
            # The registration's receipt-epoch resolution (issue #341): the
            # exact outstanding receipt this observation belongs to. The
            # dispatch flow commits the receipt companion strictly before
            # the registration gate, so the outstanding receipt exists here
            # under the single-outstanding invariant; a transiently missing
            # one binds a non-corroborating epoch instead of guessing.
            try:
                receipt = get_outstanding_task_detached_turn_receipt(
                    self._pool_provider(), task_agent_session_id=task_agent_session_id
                )
            except Exception as error:  # noqa: BLE001 - the read stays best-effort
                logger.warning(
                    "detached-turn observation registration receipt read failed (%s) "
                    "for task session %s",
                    type(error).__name__,
                    task_agent_session_id,
                )
                receipt = None
            self._register_proven_session(
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=task_agent_session_id,
                connection_id=connection_id,
                external_session_id=external_session_id,
                receipt_id=None if receipt is None else receipt.id,
                autonomous_turn=(
                    False
                    if receipt is None
                    else receipt.expected_formal_family != OWNER_REVIEWER_DISCUSSION_FAMILY
                ),
            )

    def register_establishment_session(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> None:
        """Establish the positive observation of one initializing session.

        The detached session establishment's pre-admission gate (issue
        #324): a CONNECTING binding deliberately carries no bound external
        identity, so this registration proves the identity through the
        binding's outstanding ``session_initialization`` receipt instead —
        the receipt must be outstanding in this authenticated
        Workspace/Connection scope and carry exactly the provisional
        ``created_external_session_id`` being registered. Every expected
        failure raises the same
        :class:`ObservationRegistrationRefusedError` refusal taxonomy; the
        admission must not proceed without the observation. A repeated
        registration renews the lifecycle lease and reuses the live
        observation exactly like the established-session gate.
        """
        for name, value in (
            ("workspace_id", workspace_id),
            ("task_id", task_id),
            ("task_agent_session_id", task_agent_session_id),
            ("connection_id", connection_id),
        ):
            if not isinstance(value, UUID):
                raise InvalidCommandError(f"{name} must be a UUID")
        if not isinstance(external_session_id, str) or not external_session_id.strip():
            raise InvalidCommandError("external_session_id must be a non-empty string")
        with application_span(_TRACER_SCOPE, _REGISTER_ESTABLISHMENT_SPAN_NAME) as span:
            annotate_span(
                span,
                operation=_REGISTER_ESTABLISHMENT_SPAN_NAME,
                workspace_id=str(workspace_id),
                task_id=str(task_id),
                connection_id=str(connection_id),
            )
            self._require_running()
            receipt = find_outstanding_session_initialization_receipt(
                self._pool_provider(),
                workspace_id=workspace_id,
                connection_id=connection_id,
                created_external_session_id=external_session_id,
            )
            if (
                receipt is None
                or receipt.task_id != task_id
                or receipt.task_agent_session_id != task_agent_session_id
            ):
                logger.warning(
                    "establishment observation registration resolved no outstanding "
                    "initialization receipt carrying the provisional identity in "
                    "its connection scope"
                )
                raise self._refusal(ObservationRegistrationRefusalReason.SESSION_BINDING_UNRESOLVED)
            self._register_proven_session(
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=task_agent_session_id,
                connection_id=connection_id,
                external_session_id=external_session_id,
                receipt_id=receipt.id,
                autonomous_turn=(
                    receipt.expected_formal_family != OWNER_REVIEWER_DISCUSSION_FAMILY
                ),
            )

    def reconcile_durable_outstanding_sessions(self) -> None:
        """Run the one bounded durable restart reconciliation (issue #346).

        The queue-mode hosting composition invokes this once, after
        ``start()``: the fresh process's empty registry would otherwise leave
        every outstanding receipt unobserved until an unrelated registration
        re-attached its connection. The reconciliation enumerates the durable
        outstanding receipts (bounded by the host's own registry bound) and
        re-proves each candidate through the existing registration gates —
        never through a shortcut — so a candidate is never a proven identity:

        - a READY/LOST binding's immutable external identity goes through
          ``register_session`` (the gate re-proves the exact
          Workspace/Connection/Task/session binding);
        - a CONNECTING initialization session — deliberately carrying no
          bound identity — goes through ``register_establishment_session``
          with its outstanding initialization receipt's provisional
          identity (the gate re-proves that receipt in the binding's own
          Connection scope);
        - a candidate with neither provable identity is skipped with a
          contained warning: nothing is recreated, no session or run is
          redispatched, and no identity is synthesized.

        After a proven registration the same bounded status-only consultation
        the reconnection policy uses applies to the now-observed session's
        admitted receipt — where a completed status alone is never success
        evidence and ambiguity stays honestly unresolved. Per-candidate
        failures are contained and logged; the reconciliation never raises
        past a refused candidate, never polls, and never creates workflow
        work. Regular-mode hosting never invokes it: its accepted v1
        restart limitation is unchanged.
        """
        self._require_running()
        try:
            candidates = list_outstanding_turn_observation_candidates(
                self._pool_provider(), limit=_MAX_CONCURRENT_SESSION_OBSERVATIONS
            )
        except Exception as error:  # noqa: BLE001 - contained best-effort start-up reconciliation
            logger.warning(
                "detached-turn restart reconciliation could not enumerate the "
                "durable outstanding receipts (%s); they stay honestly unobserved",
                type(error).__name__,
            )
            return
        for candidate in candidates:
            try:
                self._reconcile_candidate(candidate)
            except ObservationRegistrationRefusedError as error:
                logger.warning(
                    "detached-turn restart reconciliation registration was refused "
                    "(%s) for task session %s",
                    error.reason,
                    candidate.task_agent_session_id,
                )
            except Exception as error:  # noqa: BLE001 - per-candidate containment
                logger.warning(
                    "detached-turn restart reconciliation failed (%s) for task session %s",
                    type(error).__name__,
                    candidate.task_agent_session_id,
                )

    def _reconcile_candidate(self, candidate: OutstandingTurnObservationCandidate) -> None:
        """Re-prove one durable candidate through its registration gate."""
        if candidate.session_bound_external_session_id is not None:
            self.register_session(
                workspace_id=candidate.workspace_id,
                task_id=candidate.task_id,
                task_agent_session_id=candidate.task_agent_session_id,
                connection_id=candidate.connection_id,
                external_session_id=candidate.session_bound_external_session_id,
            )
        elif candidate.provisional_external_session_id is not None:
            self.register_establishment_session(
                workspace_id=candidate.workspace_id,
                task_id=candidate.task_id,
                task_agent_session_id=candidate.task_agent_session_id,
                connection_id=candidate.connection_id,
                external_session_id=candidate.provisional_external_session_id,
            )
        else:
            logger.warning(
                "detached-turn restart reconciliation skipped an outstanding receipt "
                "with no provable external identity for task session %s",
                candidate.task_agent_session_id,
            )
            return
        with self._lock:
            entry = self._sessions.get(candidate.task_agent_session_id)
        if entry is not None and entry.observed:
            self._reconcile_session_receipt(entry)

    # --- the bounded stranded-initialization recovery pass (issue #496) --------------

    def reconcile_stranded_initialization_receipts(
        self,
        *,
        workspace_id: UUID,
        repository_id: UUID | None,
    ) -> tuple[InitializationRecoveryUnit, ...]:
        """Run the bounded stranded-initialization recovery pass (issue #496).

        The Owner-invoked Workspace/Repository Refresh's runtime unit, executed
        by the process that owns the exact-session observations: the pass
        re-derives its candidates from durable state in the authorized scope
        (current Tasks' outstanding ``admitted`` ``session_initialization``
        receipts with their provisional identities), re-proves each candidate
        through the existing establishment registration gate, consults the
        integration's status-only evidence for the receipt's acknowledged turn
        reference, and settles a positively classified terminal outcome
        through the shared settlement seam — coordinated with this host's own
        delivery machinery so a healthy observer's in-flight attributable
        completion is never preempted. Ambiguous evidence and unestablishable
        observations leave the receipt honestly unresolved; nothing is ever
        redispatched, recreated, or fabricated, and the pass never polls.

        Per-candidate failures are contained and logged; the pass never raises
        past a failed candidate.
        """
        self._require_running()
        candidates = list_stranded_initialization_recovery_candidates(
            self._pool_provider(),
            workspace_id=workspace_id,
            repository_id=repository_id,
            limit=MAX_INITIALIZATION_RECOVERY_CANDIDATES,
        )
        units: list[InitializationRecoveryUnit] = []
        for candidate in candidates:
            units.append(
                InitializationRecoveryUnit(
                    receipt_id=candidate.receipt_id,
                    task_id=candidate.task_id,
                    outcome=self._reconcile_stranded_initialization_candidate(candidate),
                )
            )
        return tuple(units)

    def _reconcile_stranded_initialization_candidate(
        self, candidate: InitializationRecoveryCandidate
    ) -> InitializationRecoveryOutcome:
        """Recover one stranded initialization receipt, contained."""
        try:
            # The identity re-proof through the existing establishment
            # registration gate (issue #324): the gate re-proves the exact
            # outstanding initialization receipt in the binding's own
            # Connection scope and establishes the connection's live
            # attachment and the session's observation through the same
            # trusted composition every registration uses.
            self.register_establishment_session(
                workspace_id=candidate.workspace_id,
                task_id=candidate.task_id,
                task_agent_session_id=candidate.task_agent_session_id,
                connection_id=candidate.connection_id,
                external_session_id=candidate.provisional_external_session_id,
            )
        except ObservationRegistrationRefusedError as error:
            logger.warning(
                "stranded-initialization recovery registration was refused (%s) "
                "for task session %s",
                error.reason,
                candidate.task_agent_session_id,
            )
            return InitializationRecoveryOutcome.UNAVAILABLE
        except Exception as error:  # noqa: BLE001 - per-candidate containment
            logger.warning(
                "stranded-initialization recovery registration failed (%s) for task session %s",
                type(error).__name__,
                candidate.task_agent_session_id,
            )
            return InitializationRecoveryOutcome.UNAVAILABLE
        if self._terminal_delivery_in_flight(candidate.task_agent_session_id):
            # A healthy observer's terminal delivery is being routed right
            # now: the observer owns the completion and the recovery yields.
            return InitializationRecoveryOutcome.DEFERRED
        try:
            status_evidence = self._source.consult_status_evidence(
                connection_id=candidate.connection_id,
                external_session_id=candidate.provisional_external_session_id,
            )
        except Exception as error:  # noqa: BLE001 - per-candidate containment
            logger.warning(
                "stranded-initialization recovery status consultation failed (%s) "
                "for task session %s",
                type(error).__name__,
                candidate.task_agent_session_id,
            )
            return InitializationRecoveryOutcome.UNAVAILABLE
        if self._terminal_delivery_in_flight(candidate.task_agent_session_id):
            # Re-checked immediately before the settlement: a terminal
            # delivery that arrived during the consultation owns the
            # completion, and the durable one-shot settlement serializes the
            # remaining window.
            return InitializationRecoveryOutcome.DEFERRED
        try:
            classification = settle_status_confirmed_initialization_outcome(
                self._pool_provider(),
                classifier=self._source,
                workspace_id=candidate.workspace_id,
                task_id=candidate.task_id,
                receipt_id=candidate.receipt_id,
                status_evidence=status_evidence,
            )
        except Exception as error:  # noqa: BLE001 - per-candidate containment
            logger.warning(
                "stranded-initialization recovery settlement failed (%s) for task session %s",
                type(error).__name__,
                candidate.task_agent_session_id,
            )
            return InitializationRecoveryOutcome.UNRESOLVED
        return self._finish_stranded_initialization_recovery(candidate, classification)

    def _terminal_delivery_in_flight(self, task_agent_session_id: UUID) -> bool:
        """Whether the exact session's terminal delivery is being routed."""
        with self._lock:
            entry = self._sessions.get(task_agent_session_id)
            return entry is not None and entry.terminal_delivery_in_flight

    def _finish_stranded_initialization_recovery(
        self,
        candidate: InitializationRecoveryCandidate,
        classification: TurnStatusClassification,
    ) -> InitializationRecoveryOutcome:
        """Complete one settled recovery: epoch invalidation, checkpoint, cleanup."""
        if classification.kind not in (
            TurnStatusClassificationKind.CLASSIFIED_FAILURE,
            TurnStatusClassificationKind.RESULT_NOT_APPLIED,
        ):
            return InitializationRecoveryOutcome.UNRESOLVED
        with self._lock:
            entry = self._sessions.get(candidate.task_agent_session_id)
            epoch = entry.operation_epoch if entry is not None else None
            if entry is not None and epoch is not None and epoch.receipt_id == candidate.receipt_id:
                # The status-only reconciliation positively settled THIS
                # receipt's turn (issue #341): the matching epoch's stale
                # operation correlation is invalidated — only the epoch bound
                # to the settled receipt id, never a successor's epoch.
                epoch.start_claimed = False
        if entry is not None:
            # The deliberate terminal-turn cost checkpoint (issue #445) rides
            # the positively settling status-only reconciliation exactly as it
            # does through the live reconciliation paths; the recovery pass's
            # own detachment then releases the subscription — the settled
            # initialization is never re-dispatched, so the observation has
            # nothing further to wait for.
            self._terminal_checkpoint_for_entry(entry)
            released = self._detach_entry(entry)
            if released is not None:
                self._release_lease_quietly(released)
        return InitializationRecoveryOutcome.SETTLED

    # --- the Task-scoped presentation-interest lifecycle (issue #425) -----------

    def acquire_task_presentation_interest(
        self,
        *,
        profile_id: UUID,
        workspace_id: UUID,
        task_id: UUID,
    ) -> TaskPresentationInterestAcquisition:
        """Acquire bounded Task-scoped presentation interest for its Owner.

        The demand-driven presentation entry the authorized live-delivery
        transport (#422) consumes: one authorized acquisition of the exact
        Task's existing role sessions' optional presentation interest through
        the source's ``observe_presentation`` capability. The authenticated
        Owner Workspace/Task scope is proven in one short transaction
        strictly before any credential resolution, attachment, or runtime
        access; absent and foreign Tasks keep the uniform not-found
        semantics. Only the Task's own existing durable bindings and their
        admitted Connections are resolved — never client-supplied runtime
        coordinates or Workspace role settings.

        Every outcome is explicit: a registered session returns an opaque
        per-consumer handle exposing only the scoped internal identity; an
        unaddressable session (a non-READY binding, no external identity),
        an unsupported or unavailable source capability, or a bound the
        optional demand yields to mandatory operational observation is a
        typed unavailable outcome — never the dispatch
        :class:`ObservationRegistrationRefusedError` and never a workflow
        failure. After any external I/O, one short revalidation transaction
        re-proves the current authorization and every registered session's
        exact unchanged binding identity; a changed subject releases every
        handle this acquisition created and fails closed. Presentation
        interest carries no workflow authority: it never creates or renews
        a receipt operation epoch, never drives a cost evaluation, and
        never changes settlement, Task state, or retry/interrupt policy.
        """
        for name, value in (
            ("profile_id", profile_id),
            ("workspace_id", workspace_id),
            ("task_id", task_id),
        ):
            if not isinstance(value, UUID):
                raise InvalidCommandError(f"{name} must be a UUID")
        with application_span(_TRACER_SCOPE, _PRESENTATION_SPAN_NAME) as span:
            annotate_span(
                span,
                operation=_PRESENTATION_SPAN_NAME,
                workspace_id=str(workspace_id),
                task_id=str(task_id),
            )
            # --- Phase 1: authorization (one short transaction, strictly
            # before any attachment, credential resolution, or runtime
            # access). ---
            with composed_transaction(self._pool_provider()) as transaction_pool:
                require_account_operational(transaction_pool, profile_id=profile_id)
                require_workspace_task(
                    transaction_pool,
                    profile_id=profile_id,
                    workspace_id=workspace_id,
                    task_id=task_id,
                )
            with self._lock:
                host_unavailable = not self._started or self._disposed
                presentation_supported = callable(self._observe_presentation)
            # --- Phase 2: the Task's own existing durable bindings. ---
            bindings = [
                binding
                for binding in list_task_agent_sessions(self._pool_provider(), task_id=task_id)
                if binding.workspace_id == workspace_id
            ]
            acquired: list[tuple[TaskSessionPresentationInterest, str]] = []
            outcomes: list[TaskPresentationSessionOutcome] = []
            try:
                # --- Phase 3: the bounded per-session acquisitions (no
                # transaction open; a connection-level failure is attempted
                # once per acquisition and memoized for that connection). ---
                connection_failures: dict[UUID, PresentationInterestRefusalReason] = {}
                for binding in bindings:
                    outcome = self._presentation_outcome_for_binding(
                        binding,
                        profile_id=profile_id,
                        workspace_id=workspace_id,
                        task_id=task_id,
                        host_unavailable=host_unavailable,
                        presentation_supported=presentation_supported,
                        connection_failures=connection_failures,
                    )
                    outcomes.append(outcome)
                    external_session_id = binding.external_session_id
                    if outcome.availability is PresentationInterestAvailability.REGISTERED:
                        assert outcome.interest is not None  # registered outcome
                        # A registered outcome implies the established-binding
                        # candidate filter proved the exact external identity.
                        assert external_session_id is not None
                        acquired.append((outcome.interest, external_session_id))
                # --- Phase 4: revalidation after external I/O (one short
                # transaction): the exact binding/current authorization of
                # every registered session must still hold before any
                # interest is exposed. ---
                if acquired:
                    with composed_transaction(self._pool_provider()) as transaction_pool:
                        require_account_operational(transaction_pool, profile_id=profile_id)
                        require_workspace_task(
                            transaction_pool,
                            profile_id=profile_id,
                            workspace_id=workspace_id,
                            task_id=task_id,
                        )
                        for interest, external_session_id in acquired:
                            current = get_task_agent_session_by_id(
                                transaction_pool,
                                task_agent_session_id=interest.task_agent_session_id,
                            )
                            if (
                                current is None
                                or current.workspace_id != workspace_id
                                or current.task_id != task_id
                                or current.external_session_id != external_session_id
                                or current.lifecycle_status is not TaskSessionLifecycleStatus.READY
                            ):
                                raise ConflictError(
                                    "the addressed task session binding changed during the "
                                    "presentation acquisition; no interest is exposed"
                                )
            except BaseException:
                # Fail closed: every handle this acquisition created is
                # released before the failure propagates; a stale or foreign
                # subject can never retain live interest.
                for interest, _external_session_id in acquired:
                    interest.release()
                raise
            return TaskPresentationInterestAcquisition(task_id=task_id, sessions=tuple(outcomes))

    def _presentation_outcome_for_binding(
        self,
        binding: TaskAgentSession,
        *,
        profile_id: UUID,
        workspace_id: UUID,
        task_id: UUID,
        host_unavailable: bool,
        presentation_supported: bool,
        connection_failures: dict[UUID, PresentationInterestRefusalReason],
    ) -> TaskPresentationSessionOutcome:
        """Classify and acquire one candidate binding's presentation interest.

        A non-READY binding or one without an external identity is honestly
        unestablished, never fabricated; a host that is not running and a
        source without the optional capability are reported per session;
        a connection-level failure is attempted once per acquisition and
        memoized for that connection.
        """
        if (
            binding.lifecycle_status is not TaskSessionLifecycleStatus.READY
            or binding.external_session_id is None
            or not binding.external_session_id.strip()
        ):
            return self._unavailable_presentation_outcome(
                binding, PresentationInterestRefusalReason.SESSION_NOT_ESTABLISHED
            )
        if host_unavailable:
            return self._unavailable_presentation_outcome(
                binding, PresentationInterestRefusalReason.HOST_UNAVAILABLE
            )
        if not presentation_supported:
            return self._unavailable_presentation_outcome(
                binding, PresentationInterestRefusalReason.PRESENTATION_UNSUPPORTED
            )
        memoized = connection_failures.get(binding.connection_id)
        if memoized is not None:
            return self._unavailable_presentation_outcome(binding, memoized)
        outcome = self._acquire_presentation_for_binding(
            binding,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
        )
        if (
            outcome.availability is PresentationInterestAvailability.UNAVAILABLE
            and outcome.unavailable_reason is not None
            and outcome.unavailable_reason
            in (
                PresentationInterestRefusalReason.OBSERVER_UNAVAILABLE,
                PresentationInterestRefusalReason.OBSERVATION_ATTACHMENT_FAILED,
                PresentationInterestRefusalReason.OPERATIONAL_REGISTRATION_PENDING,
            )
        ):
            connection_failures[binding.connection_id] = outcome.unavailable_reason
        return outcome

    @staticmethod
    def _unavailable_presentation_outcome(
        binding: TaskAgentSession, reason: PresentationInterestRefusalReason
    ) -> TaskPresentationSessionOutcome:
        return TaskPresentationSessionOutcome(
            task_agent_session_id=binding.id,
            role=binding.role,
            availability=PresentationInterestAvailability.UNAVAILABLE,
            unavailable_reason=reason,
        )

    @staticmethod
    def _presentation_reason(source_reason: str) -> PresentationInterestRefusalReason:
        """Map a typed source failure onto the presentation vocabulary."""
        if source_reason == DetachedTurnObservationSourceError.ATTACHMENT_FAILED:
            return PresentationInterestRefusalReason.OBSERVATION_ATTACHMENT_FAILED
        return PresentationInterestRefusalReason.OBSERVER_UNAVAILABLE

    def _acquire_presentation_for_binding(
        self,
        binding: TaskAgentSession,
        *,
        profile_id: UUID,
        workspace_id: UUID,
        task_id: UUID,
    ) -> TaskPresentationSessionOutcome:
        """Acquire one session's presentation interest under its attach lock.

        The attach decision never triggers the operational reconnect
        reconciliation (issue #425 review): an already-live attachment is
        reused as-is; a disconnected connection with operational registry
        entries defers to the mandatory operational attach — the next
        operational registration performs the fresh attach AND its reconnect
        reconciliation, and a presentation-created attachment here could
        strand the still-registered operational sessions on the replaced
        attachment; only a connection with no operational entries is freshly
        attached, and the presentation-created attachment is host-tracked
        for cleanup. The whole acquisition runs under the connection's
        attach lock, exactly like the operational registration it must
        never race. A failed acquisition releases the attachment it just
        created.
        """
        connection_id = binding.connection_id
        external_session_id = binding.external_session_id
        assert external_session_id is not None  # the candidate filter proved it
        with self._connection_attach_lock(connection_id):
            with self._lock:
                if self._disposed:
                    return self._unavailable_presentation_outcome(
                        binding, PresentationInterestRefusalReason.HOST_UNAVAILABLE
                    )
            created_here = False
            if not self._source.connection_attached(connection_id):
                with self._lock:
                    has_operational = any(
                        entry.connection_id == connection_id for entry in self._sessions.values()
                    )
                if has_operational:
                    return self._unavailable_presentation_outcome(
                        binding,
                        PresentationInterestRefusalReason.OPERATIONAL_REGISTRATION_PENDING,
                    )
                try:
                    inputs = self._attachment_inputs(
                        workspace_id=workspace_id, connection_id=connection_id
                    )
                except ObservationRegistrationRefusedError:
                    return self._unavailable_presentation_outcome(
                        binding,
                        PresentationInterestRefusalReason.OBSERVATION_ATTACHMENT_FAILED,
                    )
                try:
                    self._source.attach_connection(connection_id=connection_id, inputs=inputs)
                except DetachedTurnObservationSourceError as error:
                    return self._unavailable_presentation_outcome(
                        binding, self._presentation_reason(error.reason)
                    )
                with self._lock:
                    self._presentation_created_attachments.add(connection_id)
                created_here = True
            with self._lock:
                if self._disposed:
                    doomed_reason: PresentationInterestRefusalReason | None = (
                        PresentationInterestRefusalReason.HOST_UNAVAILABLE
                    )
                elif len(self._presentation_consumers) >= _MAX_CONCURRENT_PRESENTATION_CONSUMERS:
                    doomed_reason = PresentationInterestRefusalReason.OBSERVER_AT_CAPACITY
                else:
                    doomed_reason = None
            if doomed_reason is not None:
                if created_here:
                    self._release_presentation_attachment_if_unconsumed(connection_id)
                return self._unavailable_presentation_outcome(binding, doomed_reason)
            assert self._observe_presentation is not None  # guarded by presentation_supported
            observe_presentation = self._observe_presentation
            try:
                buffer = observe_presentation(
                    connection_id=connection_id, external_session_id=external_session_id
                )
            except DetachedTurnObservationSourceError as error:
                if created_here:
                    self._release_presentation_attachment_if_unconsumed(connection_id)
                return self._unavailable_presentation_outcome(
                    binding, self._presentation_reason(error.reason)
                )
            interest = TaskSessionPresentationInterest(
                host=self,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=binding.id,
                role=binding.role,
                connection_id=connection_id,
                external_session_id=external_session_id,
                buffer=buffer,
            )
            with self._lock:
                if self._disposed:
                    doomed_reason = PresentationInterestRefusalReason.HOST_UNAVAILABLE
                elif len(self._presentation_consumers) >= _MAX_CONCURRENT_PRESENTATION_CONSUMERS:
                    doomed_reason = PresentationInterestRefusalReason.OBSERVER_AT_CAPACITY
                else:
                    self._presentation_consumers.add(interest)
                    self._presentation_consumer_counts[connection_id] = (
                        self._presentation_consumer_counts.get(connection_id, 0) + 1
                    )
                    doomed_reason = None
            if doomed_reason is not None:
                interest._release_quietly()
                if created_here:
                    self._release_presentation_attachment_if_unconsumed(connection_id)
                return self._unavailable_presentation_outcome(binding, doomed_reason)
            return TaskPresentationSessionOutcome(
                task_agent_session_id=binding.id,
                role=binding.role,
                availability=PresentationInterestAvailability.REGISTERED,
                interest=interest,
            )

    def _presentation_consumer_is_current(self, consumer: TaskSessionPresentationInterest) -> bool:
        """Re-prove the delivery boundary's current authorization and binding.

        The drain-time guard (issue #425): the retained authenticated
        Profile's account-operational state and exact Owner Workspace/Task
        scope, plus the consumer's exact unchanged READY binding identity,
        must still hold before any observation is exposed. A revoked
        authorization, a moved-on subject, or a changed binding fails closed
        — as does any unexpected failure of the proof — so stale interest
        can never publish; the consumer then discards its buffered
        observations and retires its resources. One short transaction; no
        runtime I/O inside it.
        """
        try:
            with composed_transaction(self._pool_provider()) as transaction_pool:
                require_account_operational(transaction_pool, profile_id=consumer._profile_id)
                require_workspace_task(
                    transaction_pool,
                    profile_id=consumer._profile_id,
                    workspace_id=consumer.workspace_id,
                    task_id=consumer.task_id,
                )
                current = get_task_agent_session_by_id(
                    transaction_pool, task_agent_session_id=consumer.task_agent_session_id
                )
        except Exception as error:  # noqa: BLE001 - fail closed at the boundary
            logger.warning(
                "presentation delivery currentness proof failed (%s) for task session %s",
                type(error).__name__,
                consumer.task_agent_session_id,
            )
            return False
        return (
            current is not None
            and current.workspace_id == consumer.workspace_id
            and current.task_id == consumer.task_id
            and current.external_session_id == consumer._external_session_id
            and current.lifecycle_status is TaskSessionLifecycleStatus.READY
        )

    def _release_presentation_attachment_if_unconsumed(self, connection_id: UUID) -> None:
        """Release a presentation-created attachment nobody requires.

        Called under the connection's attach lock. A presentation-created
        Connection attachment is dropped once no presentation consumer and
        no operational registry entry requires it — sequential presentation
        requests can never accumulate unused attachments. A concurrent
        operational registration is serialized by the same attach lock:
        either it installed its entry first and the attachment is retained
        (operationally owned from then on), or the drop happens first and
        that registration re-attaches through its own trusted read and
        reconnect reconciliation. An operationally created attachment is
        never dropped here: existing operational attachment management is
        unchanged.
        """
        with self._lock:
            if self._presentation_consumer_counts.get(connection_id, 0) > 0:
                return
            if connection_id not in self._presentation_created_attachments:
                return
            if any(entry.connection_id == connection_id for entry in self._sessions.values()):
                return
            self._presentation_created_attachments.discard(connection_id)
        try:
            self._source.drop_connection(connection_id)
        except Exception as error:  # noqa: BLE001 - best-effort teardown
            logger.warning(
                "presentation attachment release failed (%s) for connection %s",
                type(error).__name__,
                connection_id,
            )

    def _retire_presentation_consumer(self, consumer: TaskSessionPresentationInterest) -> None:
        """Retire one drained or released presentation consumer; idempotent.

        The last consumer of a presentation-created connection releases the
        attachment under the connection's attach lock — the registry lock is
        never held across the source call, and the attach-before-registry
        lock ordering is preserved.
        """
        with self._lock:
            if consumer not in self._presentation_consumers:
                return
            self._presentation_consumers.discard(consumer)
            connection_id = consumer._connection_id
            remaining = self._presentation_consumer_counts.get(connection_id, 0) - 1
            if remaining > 0:
                self._presentation_consumer_counts[connection_id] = remaining
                return
            self._presentation_consumer_counts.pop(connection_id, None)
        with self._connection_attach_lock(connection_id):
            self._release_presentation_attachment_if_unconsumed(connection_id)

    def _register_proven_session(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
        receipt_id: UUID | None,
        autonomous_turn: bool,
    ) -> None:
        """Attach and observe a registration whose binding is proven."""
        with self._lock:
            if self._disposed:
                raise self._refusal(ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE)
            existing = self._sessions.get(task_agent_session_id)
            if existing is not None and existing.observed:
                # Successor registration: renew the lease and reuse the live
                # observation; a settlement cleanup whose lease this renewal
                # supersedes leaves the observation in place.
                existing.lifecycle_token += 1
                self._advance_operation_epoch_locked(
                    existing, receipt_id=receipt_id, autonomous_turn=autonomous_turn
                )
                return
            if existing is None and len(self._sessions) >= _MAX_CONCURRENT_SESSION_OBSERVATIONS:
                logger.warning(
                    "detached-turn observation registration refused: the host is at "
                    "its concurrent session bound"
                )
                raise self._refusal(ObservationRegistrationRefusalReason.OBSERVER_AT_CAPACITY)
        with self._connection_attach_lock(connection_id):
            with self._lock:
                if self._disposed:
                    raise self._refusal(ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE)
                winner = self._sessions.get(task_agent_session_id)
                if winner is not None and winner.observed:
                    # A concurrent registration established the observation:
                    # renew and advance this registration's own receipt epoch.
                    winner.lifecycle_token += 1
                    self._advance_operation_epoch_locked(
                        winner, receipt_id=receipt_id, autonomous_turn=autonomous_turn
                    )
                    return
            self._ensure_attachment(workspace_id=workspace_id, connection_id=connection_id)
            try:
                lease = self._source.observe_session(
                    connection_id=connection_id,
                    external_session_id=external_session_id,
                    deliver=self._make_listener(task_agent_session_id),
                )
            except DetachedTurnObservationSourceError as error:
                logger.warning(
                    "detached-turn observation subscription failed (%s) for connection %s",
                    error.reason,
                    connection_id,
                )
                # The failed observation proves the current attachment unusable:
                # drop it so the next registration re-attaches through a fresh
                # credential read and re-establishes every outstanding session.
                self._drop_attachment(connection_id)
                raise self._refusal(
                    ObservationRegistrationRefusalReason.OBSERVATION_SUBSCRIPTION_FAILED
                ) from None
            self._install_observation(
                lease=lease,
                task_agent_session_id=task_agent_session_id,
                previous=existing,
                workspace_id=workspace_id,
                task_id=task_id,
                connection_id=connection_id,
                external_session_id=external_session_id,
                receipt_id=receipt_id,
                autonomous_turn=autonomous_turn,
            )

    def _advance_operation_epoch_locked(
        self, entry: _SessionObservation, *, receipt_id: UUID | None, autonomous_turn: bool
    ) -> None:
        """Advance the entry's receipt-epoch when registration resolves another receipt.

        Called under the registry lock. The same outstanding receipt keeps
        its in-progress correlation (a renewal of the same turn); a different
        receipt — including a first registration over reused correlation and
        a successor turn — replaces the whole epoch object, so predecessor
        correlation can never qualify the successor's turn.
        """
        current = entry.operation_epoch
        if current is not None and current.receipt_id == receipt_id:
            return
        entry.operation_epoch = _TurnOperationEpoch(
            receipt_id=receipt_id, autonomous_turn=autonomous_turn
        )

    def _require_running(self) -> None:
        """Fail the registration closed when the host is not running."""
        with self._lock:
            if not self._started or self._disposed:
                raise self._refusal(ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE)

    def _refusal(
        self, reason: ObservationRegistrationRefusalReason
    ) -> ObservationRegistrationRefusedError:
        return ObservationRegistrationRefusedError(
            "positive detached-turn observation could not be established for the exact session",
            reason=reason.value,
        )

    def _connection_attach_lock(self, connection_id: UUID) -> threading.Lock:
        """Return the per-connection attach lock, creating it once.

        Lock ordering: an attach lock is only ever acquired before the
        registry lock, never after it, so ingestion (registry lock only)
        can never be blocked behind an attachment attempt.
        """
        with self._lock:
            attach_lock = self._attach_locks.get(connection_id)
            if attach_lock is None:
                attach_lock = threading.Lock()
                self._attach_locks[connection_id] = attach_lock
            return attach_lock

    def _attachment_inputs(
        self, *, workspace_id: UUID, connection_id: UUID
    ) -> ObservationAttachmentInputs:
        """Resolve the connection's current trusted attachment inputs.

        The same trusted read the runtime attachment composition uses —
        never an in-memory secret. Known, positively established
        pre-attachment failures — a missing or cross-Workspace connection, a
        disabled connection, an unusable credential reference, a missing or
        malformed control endpoint — are typed into the registration refusal
        the dispatch gates the admission on: they are proven pre-effect
        conditions of the observation, never workflow conflicts escaping the
        host and never uncertain outcomes. Unexpected exceptions propagate
        unchanged.
        """
        try:
            credential_connection, secret = self._credential_resolver(
                self._pool_provider(), workspace_id=workspace_id, connection_id=connection_id
            )
            if credential_connection.adapter is not AdapterType.CLINE:
                # Defensive durable-state invariant: a non-Cline connection has
                # nothing to observe and is never guessed around.
                raise ConflictError(
                    "the connection routed for this task/role is not an enabled Cline connection"
                )
            endpoint = self._endpoint_resolver(dict(credential_connection.safe_config))
            if endpoint is None:
                raise ConflictError(
                    "the connection has no configured control endpoint; it is stored but "
                    "not attachable until the Owner configures one"
                )
        except (NotFoundError, ConflictError, ValueError) as error:
            logger.warning(
                "detached-turn observation attachment refused (%s) for connection %s",
                type(error).__name__,
                connection_id,
            )
            raise self._refusal(
                ObservationRegistrationRefusalReason.OBSERVATION_ATTACHMENT_FAILED
            ) from None
        return ObservationAttachmentInputs(
            endpoint=endpoint,
            auth_token=secret.secret_value(),
        )

    def _ensure_attachment(self, *, workspace_id: UUID, connection_id: UUID) -> None:
        """Return with the connection's attachment live, freshly attaching when absent.

        Called under the connection's attach lock. A fresh attach resolves
        the connection's current attachment inputs through the trusted read
        and runs the bounded reconnect reconciliation for the connection's
        still-registered sessions before returning.
        """
        if self._source.connection_attached(connection_id):
            return
        inputs = self._attachment_inputs(workspace_id=workspace_id, connection_id=connection_id)
        try:
            self._source.attach_connection(connection_id=connection_id, inputs=inputs)
        except DetachedTurnObservationSourceError as error:
            logger.warning(
                "detached-turn observation attachment failed (%s) for connection %s",
                error.reason,
                connection_id,
            )
            refusal_reason = (
                ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE
                if error.reason == DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
                else ObservationRegistrationRefusalReason.OBSERVATION_ATTACHMENT_FAILED
            )
            raise self._refusal(refusal_reason) from None
        with self._lock:
            reconnected = any(
                entry.connection_id == connection_id for entry in self._sessions.values()
            )
        if reconnected:
            self._reconcile_reconnected_connection(connection_id=connection_id)

    def _drop_attachment(self, connection_id: UUID) -> None:
        """Discard an unusable attachment and its dead session observations.

        The next registration for this connection re-attaches through a
        fresh credential read and the bounded reconnect reconciliation
        re-establishes the still-outstanding sessions. Each dropped
        observation's operation correlation is invalidated (issue #341, as
        amended by issue #444): an explicitly lost observation proves
        nothing, and a live turn is re-corroborated only by fresh positive
        start attribution on the re-established, actively observed session.
        """
        with self._lock:
            for entry in self._sessions.values():
                if entry.connection_id == connection_id:
                    entry.observed = False
                    epoch = entry.operation_epoch
                    if epoch is not None:
                        epoch.start_claimed = False
            # The attachment no longer exists; a stale presentation-created
            # ownership marker must never release a later, different
            # attachment on this connection.
            self._presentation_created_attachments.discard(connection_id)
        self._source.drop_connection(connection_id)

    def _install_observation(
        self,
        *,
        lease: ObservationLease,
        task_agent_session_id: UUID,
        previous: _SessionObservation | None,
        workspace_id: UUID,
        task_id: UUID,
        connection_id: UUID,
        external_session_id: str,
        receipt_id: UUID | None,
        autonomous_turn: bool,
    ) -> None:
        """Install a freshly established observation, or discard a losing race.

        Called under the connection's attach lock; the registry transition
        itself is guarded by the registry lock and never releases an
        observation under it. A concurrent registration that installed its
        own live observation first, a disposal, or a late capacity breach
        discards the newcomer's observation.
        """
        doomed = False
        doomed_reason: ObservationRegistrationRefusalReason | None = None
        with self._lock:
            if self._disposed:
                doomed = True
                doomed_reason = ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE
            else:
                current = self._sessions.get(task_agent_session_id)
                if current is not None and current.observed:
                    doomed = True  # a concurrent registration owns the observation
                elif (
                    previous is None and len(self._sessions) >= _MAX_CONCURRENT_SESSION_OBSERVATIONS
                ):
                    doomed = True
                    doomed_reason = ObservationRegistrationRefusalReason.OBSERVER_AT_CAPACITY
                else:
                    if current is None:
                        current = _SessionObservation(
                            workspace_id=workspace_id,
                            task_id=task_id,
                            task_agent_session_id=task_agent_session_id,
                            connection_id=connection_id,
                            external_session_id=external_session_id,
                        )
                        self._sessions[task_agent_session_id] = current
                    current.observed = True
                    current.observation_lease = lease
                    current.lifecycle_token += 1
                    # The registration's own receipt-epoch (issue #341): the
                    # fresh observation binds the exact outstanding receipt
                    # this registration resolved, and — when the trusted
                    # composition provided both cost seams — the per-session
                    # evaluation driver the usage pulses request.
                    current.operation_epoch = _TurnOperationEpoch(
                        receipt_id=receipt_id, autonomous_turn=autonomous_turn
                    )
                    if self._cost_evaluation_supported:
                        current.cost_evaluation = self._make_cost_evaluation_driver(current)
        if not doomed:
            return
        self._release_lease_quietly(lease)
        if doomed_reason is None:
            return  # a concurrent registration owns the observation
        if doomed_reason is ObservationRegistrationRefusalReason.OBSERVER_AT_CAPACITY:
            logger.warning(
                "detached-turn observation registration refused: the host is at its "
                "concurrent session bound"
            )
        raise self._refusal(doomed_reason)

    def _make_cost_evaluation_driver(
        self, entry: _SessionObservation
    ) -> SessionCostEvaluationDriver:
        """Compose the session's best-effort cost-evaluation driver (issue #341,
        as amended by issue #444).

        The shared engine behind the lease-attached observer, parameterized
        by this process's trusted seams: the source's neutral cumulative
        usage consultation for the exact session, this host's receipt/operation/
        start eligibility sampled per evaluation, and the composition-rooted
        post-commit Interrupt dispatcher. Called only when both seams exist.
        """
        assert self._usage_consultation is not None  # guarded by _cost_evaluation_supported
        assert self._cost_limit_interrupt_dispatch is not None  # guarded likewise
        consultation = self._usage_consultation
        dispatch = self._cost_limit_interrupt_dispatch
        return SessionCostEvaluationDriver(
            self._pool_provider(),
            workspace_id=entry.workspace_id,
            task_id=entry.task_id,
            task_agent_session_id=entry.task_agent_session_id,
            connection_id=entry.connection_id,
            read_cumulative_usage=lambda: (
                consultation(
                    connection_id=entry.connection_id,
                    external_session_id=entry.external_session_id,
                ).aggregate_total_usd
            ),
            eligible_operation_receipt_id=lambda: self.eligible_operation_receipt_id(
                workspace_id=entry.workspace_id,
                task_id=entry.task_id,
                task_agent_session_id=entry.task_agent_session_id,
                connection_id=entry.connection_id,
                external_session_id=entry.external_session_id,
            ),
            dispatch_interrupt=dispatch,
        )

    def _release_lease_quietly(self, lease: ObservationLease) -> None:
        """Release one observation lease; failures never mask the caller."""
        try:
            self._source.release_observation(lease)
        except Exception as error:  # noqa: BLE001 - best-effort teardown
            logger.warning(
                "detached-turn observation release failed (%s)",
                type(error).__name__,
            )

    def _make_listener(self, task_agent_session_id: UUID) -> Callable[[ObservedTurnEvidence], None]:
        """Build the contained delivery listener of one session observation."""

        def listener(evidence: ObservedTurnEvidence) -> None:
            try:
                self._ingest_evidence(task_agent_session_id, evidence)
            except Exception as error:  # noqa: BLE001 - the source reader is protected
                logger.warning(
                    "detached-turn evidence ingestion ended unexpectedly (%s) for task session %s",
                    type(error).__name__,
                    task_agent_session_id,
                )

        return listener

    def _ingest_evidence(self, task_agent_session_id: UUID, evidence: ObservedTurnEvidence) -> None:
        """Route one delivered evidence envelope for its registered session.

        The envelope's own session identity is authoritative: a session-
        scoped observation must only deliver the exact session's evidence,
        and a mismatched identity is never routed or attributed. The
        delivery-time lifecycle lease and operation epoch are captured
        under the registry lock so the post-settlement cleanup and a
        successor registration can detect what this delivery belongs to.
        """
        with self._lock:
            entry = self._sessions.get(task_agent_session_id)
            if entry is None:
                return  # disposed, superseded, or already cleaned up
            if evidence.external_session_id != entry.external_session_id:
                # The exact-session isolation guard (issue #341): a foreign
                # identity envelope is never routed and never mutates this
                # session's operation epoch — this check precedes every
                # epoch mutation and evaluation trigger below, so foreign
                # evidence can never qualify an operation and a foreign
                # terminal can never erase valid correlation.
                foreign = True
                epoch = None
                driver = None
            else:
                foreign = False
                lease = entry.lifecycle_token
                epoch = entry.operation_epoch
                if evidence.family is TurnEvidenceFamily.TURN_USAGE:
                    # The usage pulse (issue #341): it requests the session's
                    # coalesced cumulative cost evaluation. It carries no
                    # eligibility meaning of its own (issue #444).
                    driver = entry.cost_evaluation
                elif evidence.family is TurnEvidenceFamily.TURN_TERMINAL and epoch is not None:
                    # The observed run ended: its epoch's in-progress
                    # correlation is cleared immediately, so even a
                    # settlement still in flight can never leave a finished
                    # turn eligible. The delivery is marked in flight until
                    # its routing returns, so the stranded-initialization
                    # recovery pass (issue #496) never preempts it with a
                    # status-only settlement.
                    epoch.start_claimed = False
                    entry.terminal_delivery_in_flight = True
                    driver = None
                else:
                    driver = None
                    if evidence.family is TurnEvidenceFamily.TURN_TERMINAL:
                        entry.terminal_delivery_in_flight = True
        if foreign:
            logger.warning(
                "a delivered evidence envelope carried a foreign session identity "
                "for a registered task session; it is not routed"
            )
            return
        if driver is not None and evidence.family is TurnEvidenceFamily.TURN_USAGE:
            # One coalesced cumulative cost evaluation per usage signal
            # (issue #341), driven from the process-resident observation
            # lifetime while the dispatch worker is gone. Best-effort and
            # contained by the shared engine.
            driver.request_evaluation()
            return
        if evidence.family is TurnEvidenceFamily.TURN_TERMINAL:
            try:
                self._route_terminal_observation(entry, lease, evidence)
            finally:
                with self._lock:
                    entry.terminal_delivery_in_flight = False
            return
        if evidence.family is TurnEvidenceFamily.TURN_USAGE:
            return  # the pulse is recorded; nothing else routes
        self._route_start_observation(entry, epoch, evidence)

    def eligible_operation_receipt_id(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        connection_id: UUID,
        external_session_id: str,
    ) -> UUID | None:
        """Return the observing session's eligible operation's receipt identity
        (issue #341, as amended by issue #444).

        The trusted read-only query behind the detached-turn cost path: the
        value is the receipt identity only when this host actively observes
        the exact identity tuple, the observation's receipt-bound epoch
        belongs to an outstanding AUTONOMOUS (formal-family) admitted turn,
        and that turn's start was positively attributed to it. Every other
        state — an unobserved session, a discussion receipt, a turn whose
        start was never attributed, a turn whose terminal was delivered, a
        foreign identity tuple — is honestly ``None``, never eligible. No
        model-activity proof exists or is required: current authorized
        operation eligibility is receipt/operation/start correlation, and
        the shared blocking composition re-proves the durable receipt under
        the Task row lock before composing anything.
        """
        for name, value in (
            ("workspace_id", workspace_id),
            ("task_id", task_id),
            ("task_agent_session_id", task_agent_session_id),
            ("connection_id", connection_id),
        ):
            if not isinstance(value, UUID):
                raise InvalidCommandError(f"{name} must be a UUID")
        if not isinstance(external_session_id, str) or not external_session_id.strip():
            raise InvalidCommandError("external_session_id must be a non-empty string")
        with self._lock:
            entry = self._sessions.get(task_agent_session_id)
            if (
                entry is None
                or not entry.observed
                or entry.workspace_id != workspace_id
                or entry.task_id != task_id
                or entry.connection_id != connection_id
                or entry.external_session_id != external_session_id
            ):
                # A lost observation (a dropped attachment, a disposed host,
                # an unregistered or foreign session) qualifies nothing
                # (issue #341): unavailable evidence is ineligible, and
                # reconnection must re-corroborate with fresh correlation.
                return None
            epoch = entry.operation_epoch
            if epoch is None or not epoch.autonomous_turn or not epoch.start_claimed:
                return None
            if epoch.receipt_id is None:
                return None
            return epoch.receipt_id

    def _route_terminal_observation(
        self,
        entry: _SessionObservation,
        lease: int,
        evidence: ObservedTurnEvidence,
    ) -> None:
        """Settle one delivered terminal observation through the shared seam.

        The seam owns attribution, duplicate/stale rejection, staging for
        the admission race, formal validation, and every workflow
        consequence; this boundary only delivers the observation within its
        authenticated scope and contains every failure so the source's
        delivery thread is never disrupted. Cleanup after a terminal
        classification is guarded by the delivery-time lease: a successor
        registration that renewed the session's observation keeps it.
        """
        with application_span(_TRACER_SCOPE, _INGEST_SPAN_NAME) as span:
            annotate_span(
                span,
                operation=_INGEST_SPAN_NAME,
                workspace_id=str(entry.workspace_id),
                task_id=str(entry.task_id),
                connection_id=str(entry.connection_id),
            )
            try:
                outcome = settle_observed_turn_completion(
                    self._pool_provider(),
                    classifier=self._source,
                    workspace_id=entry.workspace_id,
                    connection_id=entry.connection_id,
                    evidence=evidence,
                    # The F12 (issue #316) post-settlement authorized-retry
                    # seam: an unwired host arranges nothing and the
                    # committed authorization row owns recovery either way.
                    retry_submission=self._retry_submission,
                )
            except Exception as error:  # noqa: BLE001 - best-effort ingestion
                logger.warning(
                    "detached-turn completion settlement failed (%s) for task session %s",
                    type(error).__name__,
                    entry.task_agent_session_id,
                )
                return
        if outcome.kind in _TERMINAL_CHECKPOINT_SETTLEMENT_KINDS:
            # The deliberate terminal-turn cost checkpoint (issue #445):
            # strictly after the settlement committed and strictly before
            # the observation cleanup releases the capability. Checkpoint-
            # only accounting, never an enforcement trigger; a failed or
            # unavailable reading never affects the settlement, the
            # cleanup, or the continuation.
            self._terminal_checkpoint_for_entry(entry)
        if outcome.kind in _CLEANUP_SETTLEMENT_KINDS:
            self._cleanup_after_settlement(entry, lease)
        if (
            outcome.kind
            in (
                TurnSettlementKind.SETTLED_VALIDATED_RESULT,
                TurnSettlementKind.SETTLED_OBSERVED_FAILURE,
            )
            and outcome.receipt is not None
            and self._completion_handoff is not None
            and (
                outcome.handoff_operation is not None
                or outcome.kind is TurnSettlementKind.SETTLED_VALIDATED_RESULT
            )
        ):
            # A settled completion committed (issues #324/#333/#345): the ONE
            # post-commit completion handoff owns the explicit family routing
            # and the resumption. Strictly post-commit, contained, never a
            # workflow authority; a failed routing leaves the durable state to
            # the existing recovery semantics. A validated result routes by
            # the receipt's own operation unless the settlement named the
            # original family explicitly (issue #343); an observed failure
            # routes ONLY when the settlement named an explicit handoff
            # family — the terminalization exception's terminal-cleanup route
            # (issue #345) — because the ordinary families' observed-failure
            # settlements report Level 2 and stop, never routing a
            # continuation. The in-memory validated result is forwarded only
            # for the PR_COMPOSE family (issue #337): its presentation
            # material is deliberately not durable, so the same invocation's
            # bounded publication continuation receives it here; every other
            # family re-derives its continuation from committed durable state.
            try:
                self._completion_handoff.handoff_settled_completion(
                    workspace_id=entry.workspace_id,
                    task_id=entry.task_id,
                    operation=(
                        outcome.handoff_operation
                        if outcome.handoff_operation is not None
                        else outcome.receipt.operation
                    ),
                    validated_result=(
                        outcome.formal_result
                        if outcome.receipt.operation
                        is PendingTaskRuntimeInteractionOperation.PR_COMPOSE_DISPATCH
                        else None
                    ),
                )
            except Exception as error:  # noqa: BLE001 - best-effort handoff
                logger.warning(
                    "the detached-completion handoff failed (%s) after the "
                    "settlement for task session %s",
                    type(error).__name__,
                    entry.task_agent_session_id,
                )
        if (
            outcome.kind is TurnSettlementKind.SETTLED_INTERRUPTED_TURN
            and outcome.receipt is not None
            and self._completion_handoff is not None
        ):
            # A settled interrupted-turn observation committed (issue #342):
            # the ONE post-commit completion handoff owns the Interrupt
            # settlement — the attached adapter's D6b guard release and the
            # annotated intent's outcome recording — exactly as it owns the
            # validated families' continuations, strictly after the
            # settlement composition committed and with no database
            # transaction across the adapter call. Contained best-effort
            # inside the handoff, never a workflow authority: a failed
            # settlement leaves the durable annotated intent exactly as
            # committed — the Owner-facing settlement branch remains the
            # authority.
            self._completion_handoff.handoff_settled_interrupt(
                workspace_id=entry.workspace_id,
                task_id=entry.task_id,
                task_agent_session_id=entry.task_agent_session_id,
                external_session_id=entry.external_session_id,
            )

    def _route_start_observation(
        self,
        entry: _SessionObservation,
        epoch: _TurnOperationEpoch | None,
        evidence: ObservedTurnEvidence,
    ) -> None:
        """Corroborate one delivered turn-start observation through the seam.

        Read-only: the seam resolves the durable correlation and records
        contradictions itself, on this integration's neutral attribution
        classification; this boundary delivers the evidence exactly as
        observed and contains every failure. A positively corroborated
        start claims the captured receipt-epoch's ``start_claimed`` (issue
        #341) only when that same epoch still owns the session's
        observation — a successor registration that advanced the epoch in
        the meantime never inherits a predecessor's start claim.
        """
        try:
            corroboration = check_turn_start_identity(
                self._pool_provider(),
                classifier=self._source,
                workspace_id=entry.workspace_id,
                connection_id=entry.connection_id,
                evidence=evidence,
            )
        except Exception as error:  # noqa: BLE001 - best-effort ingestion
            logger.warning(
                "detached-turn start corroboration failed (%s) for task session %s",
                type(error).__name__,
                entry.task_agent_session_id,
            )
            return
        if corroboration is not TurnStartCorroboration.CORROBORATED:
            return
        with self._lock:
            if (
                self._sessions.get(entry.task_agent_session_id) is entry
                and entry.operation_epoch is epoch
                and epoch is not None
            ):
                # The attributed start opens this epoch's own correlation
                # window (issue #341, as amended by issue #444): a turn's
                # eligibility begins at its positively attributed start —
                # the start claim is the correlation fact, and no activity
                # or usage telemetry ever contributes to it.
                epoch.start_claimed = True

    def _cleanup_after_settlement(self, entry: _SessionObservation, lease: int) -> None:
        """Release the session's observation unless a successor renewed it.

        The lease captured at delivery time is compared under the registry
        lock: a registration that arrived between the settlement and this
        cleanup renewed the session's observation and the cleanup must not
        disconnect it — the turns never overlapped, but the live observation
        now belongs to the successor's authorized turn.
        """
        released = self._detach_renewed_entry(entry, lease)
        if released is None:
            return
        self._release_lease_quietly(released)

    def _detach_renewed_entry(
        self, entry: _SessionObservation, lease: int
    ) -> ObservationLease | None:
        """Detach the entry iff it is still the unrenewed observed session."""
        with self._lock:
            if self._sessions.get(entry.task_agent_session_id) is not entry:
                return None
            if entry.lifecycle_token != lease:
                return None  # a successor registration renewed the observation
            lease_handle = entry.observation_lease
            entry.observation_lease = None
            driver = entry.cost_evaluation
            entry.cost_evaluation = None
            del self._sessions[entry.task_agent_session_id]
        if driver is not None:
            driver.dispose()
        return lease_handle

    def _terminal_checkpoint_for_entry(self, entry: _SessionObservation) -> None:
        """Attempt the entry's checkpoint-only terminal cost evaluation (issue #445).

        The explicit terminal-turn accounting boundary: one bounded
        cumulative usage read and one checkpoint through the
        :class:`SessionCostEvaluationDriver` terminal mode, which supplies
        NO observing-operation eligibility — terminal accounting is
        checkpoint-only and never a cost-limit enforcement trigger, even
        when a successor registration has renewed the observation and
        positively attributed its own operation's start. The driver is
        resolved and liveness-checked under the registry lock, which is
        never held across the SDK I/O; a detached observation skips the
        attempt honestly. The terminal mode is fully contained: an
        unavailable reading or a failed checkpoint never raises and never
        affects the caller's settlement, cleanup, or continuation.
        """
        with self._lock:
            driver = None
            if self._sessions.get(entry.task_agent_session_id) is entry:
                driver = entry.cost_evaluation
        if driver is not None:
            driver.run_terminal_checkpoint()

    def _reconcile_reconnected_connection(self, *, connection_id: UUID) -> None:
        """Re-establish observation after a fresh attachment replaced a dead one.

        Bounded by the registry's session entries; never a table scan and
        never a poll. Each still-registered session is re-observed on the
        fresh attachment, entries whose receipt is no longer outstanding are
        released, and each outstanding admitted receipt's status-only
        evidence is consulted through the seam's classification — where a
        completed status alone is never success evidence and ambiguity stays
        unresolved.
        """
        with self._lock:
            entries = [
                entry for entry in self._sessions.values() if entry.connection_id == connection_id
            ]
        for entry in entries:
            if entry.observed:
                continue
            try:
                lease = self._source.observe_session(
                    connection_id=connection_id,
                    external_session_id=entry.external_session_id,
                    deliver=self._make_listener(entry.task_agent_session_id),
                )
            except DetachedTurnObservationSourceError as error:
                logger.warning(
                    "detached-turn reconnect re-observation failed (%s) for task session %s",
                    error.reason,
                    entry.task_agent_session_id,
                )
                continue
            with self._lock:
                if self._disposed or self._sessions.get(entry.task_agent_session_id) is not entry:
                    doomed = lease
                else:
                    entry.observed = True
                    entry.observation_lease = lease
                    doomed = None
            if doomed is not None:
                self._release_lease_quietly(doomed)
        for entry in entries:
            self._reconcile_session_receipt(entry)

    def _reconcile_session_receipt(self, entry: _SessionObservation) -> None:
        """Recheck one entry's outstanding receipt and consult status evidence."""
        try:
            receipt = get_outstanding_task_detached_turn_receipt(
                self._pool_provider(), task_agent_session_id=entry.task_agent_session_id
            )
        except Exception as error:  # noqa: BLE001 - best-effort reconciliation
            logger.warning(
                "detached-turn reconnect receipt recheck failed (%s) for task session %s",
                type(error).__name__,
                entry.task_agent_session_id,
            )
            return
        if receipt is None:
            # The turn reached a terminal receipt while observation was down;
            # this entry observes nothing further.
            released = self._detach_entry(entry)
            if released is not None:
                self._release_lease_quietly(released)
            return
        if receipt.status is not TaskDetachedTurnReceiptStatus.ADMITTED:
            return  # still claimed: the acknowledgement attach owns any staged completion
        try:
            status_evidence = self._source.consult_status_evidence(
                connection_id=entry.connection_id,
                external_session_id=entry.external_session_id,
            )
        except Exception as error:  # noqa: BLE001 - the consultation stays best-effort
            logger.warning(
                "detached-turn reconnect status consultation failed (%s) for task session %s",
                type(error).__name__,
                entry.task_agent_session_id,
            )
            return
        self._classify_reconnected_receipt(entry, receipt.id, status_evidence)

    def _classify_reconnected_receipt(
        self,
        entry: _SessionObservation,
        receipt_id: UUID,
        status_evidence: NativeTurnEvidence,
    ) -> None:
        """Hand one reconnected receipt's status-only evidence to the seam."""
        with application_span(_TRACER_SCOPE, _RECONNECT_SPAN_NAME) as span:
            annotate_span(
                span,
                operation=_RECONNECT_SPAN_NAME,
                workspace_id=str(entry.workspace_id),
                task_id=str(entry.task_id),
                connection_id=str(entry.connection_id),
            )
            try:
                classification = classify_acknowledged_turn_status(
                    self._pool_provider(),
                    classifier=self._source,
                    workspace_id=entry.workspace_id,
                    task_id=entry.task_id,
                    receipt_id=receipt_id,
                    status_evidence=status_evidence,
                )
            except Exception as error:  # noqa: BLE001 - the consultation stays best-effort
                logger.warning(
                    "detached-turn reconnect status classification failed (%s) for task session %s",
                    type(error).__name__,
                    entry.task_agent_session_id,
                )
                return
        if classification.kind is TurnStatusClassificationKind.CLASSIFIED_FAILURE:
            logger.warning(
                "detached-turn reconnect classified the outstanding turn's status-only "
                "failed evidence for task session %s",
                entry.task_agent_session_id,
            )
            # The status-only reconciliation positively settled THIS
            # receipt's turn (issue #341): the matching epoch's stale
            # operation correlation is invalidated — only the epoch bound to
            # the settled receipt id, never a successor's epoch.
            with self._lock:
                epoch = entry.operation_epoch
                if (
                    self._sessions.get(entry.task_agent_session_id) is entry
                    and epoch is not None
                    and epoch.receipt_id == receipt_id
                ):
                    epoch.start_claimed = False
        if classification.kind in _TERMINAL_CHECKPOINT_STATUS_KINDS:
            # The status-only reconciliation positively settled the receipt's
            # turn to terminal (issue #445): the same checkpoint-only
            # terminal cost evaluation rides the settlement through the
            # entry's still-live observation, before any subsequent detach.
            self._terminal_checkpoint_for_entry(entry)

    def _detach_entry(self, entry: _SessionObservation) -> ObservationLease | None:
        """Detach one entry atomically under the registry lock."""
        with self._lock:
            if self._sessions.get(entry.task_agent_session_id) is not entry:
                return None
            lease = entry.observation_lease
            entry.observation_lease = None
            driver = entry.cost_evaluation
            entry.cost_evaluation = None
            del self._sessions[entry.task_agent_session_id]
        if driver is not None:
            driver.dispose()
        return lease
