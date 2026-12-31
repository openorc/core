"""Normalized Agent Runtime adapter failure taxonomy (issue #67).

These typed errors are the normalized boundary between concrete Agent Runtime
adapters and the application services above. Every failure of the universal
session operations classifies as exactly one of them; services translate them
into the typed application-error vocabulary (:mod:`openorc.services.errors`).
The shared contract never imports services and never creates a runtime-shaped
workflow exception hierarchy, and the taxonomy never mirrors provider status
codes as dozens of enum values.

Outcome classification (the discipline downstream code relies on):

- ``AgentRuntimeConfigurationRejectedError`` — authentication/configuration
  rejection: a known failure decided before any effect. Deliberately distinct
  from runtime unavailability.
- ``AgentRuntimeUnavailableError`` — the runtime was unreachable or
  unavailable with no knowledge of any effect, because the operation never
  got that far (unavailable strictly before known effect).
- ``AgentRuntimeUncertainOutcomeError`` — the outcome is unknown whether the
  operation took effect. This is deliberately not equated with non-delivery:
  callers reconcile against current durable state instead of blindly
  replaying, and the adapter never silently replays an uncertain operation.
  - ``AgentRuntimeTimeoutError`` — the operation exceeded its deadline, so
    the effect may exist even though no answer arrived.
  - ``AgentRuntimeDeliveryUncertainError`` — the transport/connection broke
    mid-operation, so delivery/effect cannot be classified.
- ``AgentSessionNotFoundError`` — the exact supplied opaque session ID does
  not address a live session on this runtime: it never existed there, was
  never successfully created there, or is genuinely lost. Distinct from
  runtime unavailability: the runtime answered, and the addressed session is
  gone. This never triggers session replacement, redirection, or replay.
- ``AgentRuntimeTransportError`` — the runtime answered, but its native
  response could not be extracted from the transport/framing layer before
  any formal-object work.
  - ``AgentRuntimeInterruptedTurnError`` — the runtime answered that the
    dispatched turn was interrupted before any usable formal result. A
    definitive post-effect outcome by construction: the send reached the
    runtime and the runtime terminated the turn by interruption rather than
    completion, so the interrupted turn can never deliver a formal result.
    Callers keep their conservative interrupted-work accounting and never
    resend; the normalized classification carries no provider-native value.
- ``AgentRuntimeProtocolFailureError`` — the extracted candidate response
  failed the shared canonical v1 formal-response contract (issue #65). The
  original typed ``ProtocolError`` stays chained as ``__cause__``; the
  adapter never repairs, reinterprets, manufactures a formal result, or
  silently retries it.

Error messages are safe by authoring: they never contain credentials/tokens,
Workspace guidance, prompt/initialization bodies, raw model/runtime
responses, transcripts, or provider-native exception text, because such
payloads may carry sensitive content. The same discipline holds across the
whole exception chain: traceback/telemetry handling can traverse
``__cause__``/``__context__``, so provider/runtime-native exceptions are
never retained anywhere that traversal can reach — concrete adapters handle
and discard them, then raise the normalized error after the failing handler
exits (``raise ... from None`` inside the handler only suppresses the
displayed chain and still populates ``__context__``), or otherwise convert
the native failure into a separately sanitized summary. The one deliberate
exception is ``AgentRuntimeProtocolFailureError`` chaining the shared #65
``ProtocolError``, whose error vocabulary is itself safe by authoring (it
names only the response family, the failing schema location, and the
failing keyword).

Bounded runtime-failure detail (issue #612): the concrete adapters may carry
the safe machine facts of the actual failing boundary on the normalized
error through ``AgentRuntimeFailureDetail`` — the failing operation/stage
label, a closed bounded reason, a measured monotonic elapsed, and the closed
diagnostic-owner member — strictly as structured fields, never inside any
message, and always degrade-safe (unfamiliar values become ``unknown``,
malformed measurements are dropped). The detail is diagnostic evidence only:
it never changes any classification above, never authorizes or blocks
retry/settlement, and never substitutes for effect evidence.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

__all__ = [
    "AgentRuntimeConfigurationRejectedError",
    "AgentRuntimeDeliveryUncertainError",
    "AgentRuntimeError",
    "AgentRuntimeFailureDetail",
    "AgentRuntimeInterruptedTurnError",
    "AgentRuntimeProtocolFailureError",
    "AgentRuntimeTimeoutError",
    "AgentRuntimeTransportError",
    "AgentRuntimeUnavailableError",
    "AgentRuntimeUncertainOutcomeError",
    "AgentSessionNotFoundError",
    "RUNTIME_DIAGNOSTIC_OWNERS",
    "RUNTIME_REASON_ALLOWLIST",
    "RUNTIME_STAGE_ALLOWLIST",
    "attach_runtime_failure_elapsed",
]

# The bounded machine-identifier shape of the runtime-failure detail's
# operation label (issue #612): lowercase snake_case of bounded length,
# the same safe shape the Cline backend boundary enforces for its codes.
# The label is always supplied by OpenOrc's own adapter code at a known
# failing boundary, never by wire or provider data; the shape validation is
# the degrade-safe guard, not an interpretation.
_MACHINE_IDENTIFIER_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
_MAX_MACHINE_IDENTIFIER_LENGTH = 64

# The closed bounded reason vocabulary of the runtime-failure detail
# (issue #612). It reuses the #564 bounded admission reason vocabulary
# (the qualified transport evidence the pinned bridge reports and decodes)
# and extends it with the positively qualified refusal reasons the
# classification already recognizes. Anything absent, malformed, or
# unfamiliar degrades to ``unknown`` — no arbitrary provider text, raw
# native code, or unbounded machine identifier can pass, and no reason is
# ever inferred (a bare ``connect_failed`` never identifies credentials).
RUNTIME_REASON_ALLOWLIST: frozenset[str] = frozenset(
    {
        "command_timeout",
        "connect_timeout",
        "connect_failed",
        "connection_closed",
        "connection_not_open",
        "invalid_ack",
        "configuration_rejected",
        "not_attached",
        "parse_error",
        "invalid_request",
        "method_not_found",
        "invalid_params",
        "run_admission_rejected",
        "hub_draining",
        "session_not_found",
        "session_already_exists",
        "session_messages_not_found",
        "invalid_resume",
        "unsupported_command",
        "unknown",
    }
)

# The closed stage/operation-label vocabulary of the runtime-failure detail
# (issue #612): the exact failing backend operation boundaries the concrete
# adapters invoke (attachment ``connect``, native session ``start`` and
# ``resume`` reconstruction, initialization/admission ``enqueue``, turn
# ``send`` and control ``stop``/``abort``, and the observational reads), the
# observed local bridge-process admission steps of #564, and the ``unknown``
# fallback. The vocabulary extends only through positively qualified
# boundaries; unfamiliar values degrade to ``unknown``.
RUNTIME_STAGE_ALLOWLIST: frozenset[str] = frozenset(
    {
        "connect",
        "start",
        "resume",
        "send",
        "stop",
        "abort",
        "enqueue",
        "get",
        "read_messages",
        "list_history",
        "get_accumulated_usage",
        "subscribe",
        "subscribe_hub",
        "unsubscribe",
        "list_runs",
        "list_providers",
        "list_provider_models",
        "hub_acquire",
        "command_pending",
        "dispatch_callback",
        "reply_received",
        "bridge_write_failed",
        "bridge_timeout",
        "bridge_lost",
        "invalid_rpc_response",
        "invalid_rpc_result",
        "unknown",
    }
)

# The closed ownership vocabulary (issue #612): which emitter owns the
# diagnostic detail of one failure. The admission seam owns the detail of
# the enqueue failures it already reported through the searchable
# ``runtime_admission_uncertain`` warning (issue #564); every other failure's
# detail is owned by the shared workflow-failure handoff warning, so the
# same observed evidence is never logged twice.
RUNTIME_DIAGNOSTIC_OWNERS: frozenset[str] = frozenset(
    {"runtime_admission_warning", "task_workflow_handoff"}
)


def _canonical_elapsed_ms(value: object) -> int | None:
    """One non-negative measured elapsed in whole milliseconds, or ``None``.

    Malformed (non-numeric), non-finite, or negative values carry no
    evidence and are dropped to ``None`` — never fabricated and never raised.
    """
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    number = float(value)
    if not math.isfinite(number) or number < 0.0:
        return None
    return int(round(number))


@dataclass(frozen=True, slots=True)
class AgentRuntimeFailureDetail:
    """The bounded sanitized detail of one normalized runtime failure (issue #612).

    Exactly the safe machine facts available at the actual failing boundary:
    the failing runtime operation/stage label, the bounded allowlisted reason,
    the measured monotonic elapsed milliseconds when a boundary measured it,
    and the closed diagnostic-owner member naming which emitter owns the
    detail. Construction canonicalizes and degrades by contract: a
    shape-valid but unrecognized operation or reason becomes ``unknown``, a
    malformed elapsed becomes ``None``, and an unfamiliar owner becomes the
    shared-handoff member — every field is validated for both shape and
    closed-vocabulary membership before it is accepted, and unhashable
    malformed values degrade without raising. The detail never carries or
    becomes exception text, raw native codes, payloads, prompts,
    transcripts, credentials, endpoints, or any
    customer content, is excluded from the exception's string and
    representation, and is never workflow authority: it never changes the
    error's class, effect semantics, retry eligibility, or settlement.
    """

    operation: str
    reason: str
    elapsed_ms: float | None
    diagnostic_owner: str

    def __post_init__(self) -> None:
        operation = self.operation
        if (
            not isinstance(operation, str)
            or len(operation) > _MAX_MACHINE_IDENTIFIER_LENGTH
            or _MACHINE_IDENTIFIER_PATTERN.fullmatch(operation) is None
            or operation not in RUNTIME_STAGE_ALLOWLIST
        ):
            operation = "unknown"
        object.__setattr__(self, "operation", operation)
        reason = self.reason
        if not isinstance(reason, str) or reason not in RUNTIME_REASON_ALLOWLIST:
            reason = "unknown"
        object.__setattr__(self, "reason", reason)
        if self.elapsed_ms is not None:
            object.__setattr__(self, "elapsed_ms", _canonical_elapsed_ms(self.elapsed_ms))
        owner = self.diagnostic_owner
        if not isinstance(owner, str) or owner not in RUNTIME_DIAGNOSTIC_OWNERS:
            owner = "task_workflow_handoff"
        object.__setattr__(self, "diagnostic_owner", owner)


def attach_runtime_failure_elapsed(
    error: AgentRuntimeError,
    *,
    operation: str,
    elapsed_ms: float,
) -> AgentRuntimeError:
    """Return ``error`` carrying the measured elapsed in its bounded detail.

    The concrete adapter boundary measures one backend operation call and
    records the monotonic elapsed on the classified normalized failure. An
    existing detail is preserved field-for-field except for an absent
    elapsed (which the measurement fills); a failure classified without
    detail gains the failing operation's label with the shared-handoff
    ownership.
    """
    if not isinstance(error, AgentRuntimeError):
        raise TypeError("attach_runtime_failure_elapsed requires a normalized AgentRuntimeError")
    existing = error.failure_detail
    elapsed: float | None = None
    if existing is None or existing.elapsed_ms is None:
        elapsed = _canonical_elapsed_ms(elapsed_ms)
    else:
        elapsed = existing.elapsed_ms
    error.failure_detail = AgentRuntimeFailureDetail(
        operation=existing.operation if existing is not None else operation,
        reason=existing.reason if existing is not None else "unknown",
        elapsed_ms=elapsed,
        diagnostic_owner=(
            existing.diagnostic_owner if existing is not None else "task_workflow_handoff"
        ),
    )
    return error


class AgentRuntimeError(Exception):
    """Base of the normalized Agent Runtime adapter failure taxonomy.

    The optional ``failure_detail`` (issue #612) carries the bounded safe
    machine diagnostic facts of the failing runtime boundary when a concrete
    adapter positively holds them: the failing operation/stage label, the
    bounded allowlisted reason, the measured monotonic elapsed milliseconds
    when measured, and the closed diagnostic-owner member. It is carried
    strictly as structured fields — never inside the message text — and the
    detail never changes this error's class, its effect semantics, or any
    downstream workflow decision; unknown or missing detail is explicit and
    safe. The attribute defaults to ``None`` everywhere, so every existing
    construction site stays source-compatible.
    """

    def __init__(
        self,
        *args: object,
        failure_detail: AgentRuntimeFailureDetail | None = None,
    ) -> None:
        super().__init__(*args)
        if failure_detail is not None and not isinstance(failure_detail, AgentRuntimeFailureDetail):
            raise TypeError(
                "AgentRuntimeError.failure_detail must be None or an AgentRuntimeFailureDetail"
            )
        self.failure_detail = failure_detail


class AgentRuntimeConfigurationRejectedError(AgentRuntimeError):
    """The runtime rejected the presented authentication/configuration.

    A known failure with no effect: the presented credentials or
    configuration were rejected before the operation could take effect.
    """


class AgentRuntimeUnavailableError(AgentRuntimeError):
    """The runtime was unreachable or unavailable before any known effect."""


class AgentRuntimeUncertainOutcomeError(AgentRuntimeError):
    """The outcome is unknown whether the operation took effect.

    Neither success nor known failure: callers reconcile against current
    durable state instead of blindly replaying the operation.
    """


class AgentRuntimeTimeoutError(AgentRuntimeUncertainOutcomeError):
    """The operation exceeded its deadline.

    A timeout is an uncertain outcome, never a known non-delivery: the
    effect may exist even though no answer arrived.
    """


class AgentRuntimeDeliveryUncertainError(AgentRuntimeUncertainOutcomeError):
    """Delivery/effect became unclassifiable mid-operation.

    The transport or connection broke during the operation, so neither a
    known answer nor a known pre-effect failure is available.
    """


class AgentSessionNotFoundError(AgentRuntimeError):
    """The exact addressed opaque session ID does not address a live session.

    Covers both a session that never existed or was never successfully
    created on this runtime and a session that is genuinely lost.
    Deliberately distinct from runtime unavailability, and never a trigger
    for creating a replacement session, redirecting to another conversation,
    or replaying the operation.
    """


class AgentRuntimeTransportError(AgentRuntimeError):
    """The runtime answered, but its native response could not be extracted.

    A framing/transport failure of the runtime-native response envelope,
    surfaced before any formal-object extraction is attempted.
    """


class AgentRuntimeInterruptedTurnError(AgentRuntimeTransportError):
    """The runtime answered that the dispatched turn was interrupted.

    A definitive post-effect outcome: the send reached the runtime and the
    runtime terminated the turn by interruption rather than completion, so
    the interrupted turn can never deliver a usable formal result. The
    normalized classification carries no provider-native value; concrete
    adapters translate their own interruption signal onto this class.
    Callers keep their conservative interrupted-work accounting — the
    attempt stays unresolved on its durable subject and is never resent —
    and this outcome is never classified as uncertain, because the runtime
    positively answered that the turn ended by interruption.
    """


class AgentRuntimeProtocolFailureError(AgentRuntimeError):
    """The extracted candidate response failed the shared v1 formal contract.

    The shared canonical protocol parser (``openorc.protocol``, issue #65)
    rejected the runtime-envelope-stripped candidate response. The original
    typed protocol error stays chained as ``__cause__``; the adapter never
    repairs, reinterprets, manufactures a formal result, or silently
    retries. The wrapper message carries no response content: the shared
    protocol errors are already safe by authoring, and raw responses never
    enter adapter error messages.
    """
