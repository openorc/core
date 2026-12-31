"""Documented safe classification of #71 backend failures into the #67 taxonomy.

This module carries the one authoritative translation from the
``openorc.adapters.cline.errors`` backend failure taxonomy onto the normalized
universal ``openorc.adapters.agent_runtime`` error taxonomy. It was promoted
from the Cline adapter (issue #74) so the adapter and the attachment
composition (``services/cline_attachment.py``, issue #190) classify the same
backend failure identically from one source of truth; the adapter's behavior
is unchanged.

Documented safe classification grounded in the D2 taxonomy and the qualified
baseline (R2b/R3/R4). The backend error object itself is discarded by the
caller after this classification; only these safe machine-identifier messages
survive. Known pre-effect classifications are preserved only where positive
code/phase evidence supports them: the two qualified hub transport codes
classify attachment state, and a pure read can never take an external effect.
Any other SDK machine code is forwarded by the pinned bridge without
establishing whether the operation took effect, so an unproven effectful
``start``/``resume``/``send``/``stop`` outcome is conservatively uncertain —
never a known pre-effect failure, never a safe retry. Deliberate
non-inferences: bad credentials are never inferred from
``hub_connect_failed`` alone, exact-session loss is never inferred from
connection loss, and an uncertain ``start``/``resume``/``send``/``stop`` is
never downgraded to a safe retry. The backend taxonomy currently carries no
positive timeout marker, so every uncertain backend outcome maps to
delivery uncertainty.

Bounded runtime-failure detail (issue #612): every translated failure also
carries the safe machine facts of the failing boundary — the failing
operation/stage label (a bridge-observed admission stage when one was
decoded, else the backend operation), the bounded reason of the positively
qualified evidence, and the closed diagnostic-owner member — strictly as
structured detail, never inside any message, with unrecognized values
degrading to ``unknown`` and never interpolated into any message. The
detail never changes the classes or the effect semantics below.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Final

from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeConfigurationRejectedError,
    AgentRuntimeDeliveryUncertainError,
    AgentRuntimeError,
    AgentRuntimeFailureDetail,
    AgentRuntimeTransportError,
    AgentRuntimeUnavailableError,
    AgentRuntimeUncertainOutcomeError,
    AgentSessionNotFoundError,
)
from openorc.adapters.cline.errors import (
    ClineBackendUncertainOutcomeError,
    ClineBridgeProtocolError,
    ClineRemoteAttachmentRejectedError,
    ClineRemoteAttachmentUnavailableError,
    ClineSdkBackendError,
    ClineSdkOperationRejectedError,
    ClineSessionNotFoundError,
)

__all__ = ["EFFECTFUL_OPERATIONS", "classify_backend_failure"]


# Safe machine classifications of the qualified baseline's connection-level
# SDK rejection codes (R2b/R4). They classify transport state only — never
# credentials, never exact-session loss.
_HUB_CONNECT_FAILED: Final = "hub_connect_failed"
_HUB_CONNECTION_CLOSED: Final = "hub_connection_closed"

# D3's bridge wire-protocol rejection for operations attempted before a
# successful attachment: positively pre-effect unavailability.
_NOT_ATTACHED: Final = "not_attached"

# The bounded reason each positively qualified SDK machine code carries in
# the normalized failure detail (issue #612). The mapping is one source of
# truth over the qualified transport evidence the pinned bridge reports and
# decodes; unknown effect never erases an observed timeout or transport
# reason, and unrecognized codes never map.
_REASON_BY_QUALIFIED_CODE: Final[MappingProxyType[str, str]] = MappingProxyType(
    {
        "hub_command_timeout": "command_timeout",
        "hub_connect_timeout": "connect_timeout",
        "hub_connect_failed": "connect_failed",
        "hub_connection_closed": "connection_closed",
        "hub_connection_not_open": "connection_not_open",
    }
)

# The positively qualified SDK machine codes (issue #612): the closed set
# whose members may be interpolated into normalized messages and whose
# members carry their bounded reasons in the detail. Shape-valid but
# unrecognized codes are never interpolated into any message and degrade to
# the ``unknown`` reason — the safe boundary is structural, not advisory.
_QUALIFIED_SDK_CODES: Final[frozenset[str]] = frozenset(
    {
        *_REASON_BY_QUALIFIED_CODE,
        "run_admission_rejected",
        "hub_draining",
        "session_already_exists",
        "session_messages_not_found",
        "invalid_resume",
        "unsupported_command",
    }
)

# D3's closed wire-protocol reason vocabulary (issue #612): the qualified
# members that may be interpolated into normalized messages and carry their
# own bounded reason; an unrecognized shape-valid reason is generic.
_QUALIFIED_PROTOCOL_REASONS: Final[frozenset[str]] = frozenset(
    {
        "parse_error",
        "invalid_request",
        "method_not_found",
        "invalid_params",
        "not_attached",
    }
)

# Operations whose effect is an external session allocation, an incarnation
# change, or an activity interruption: a connection-level breakage during
# them leaves the effect unknown, and the D6b in-memory latch records it
# until its explicit settlement. The native ``resume`` reconstruction
# (issue #408) is a consequential incarnation change of exactly this kind.
# The Hub-run admission (``enqueue``, issue #321) is deliberately absent: its
# effect is Hub-side run admission whose uncertainty is owned durably by the
# outstanding receipt at the correlation seam (issue #322), so an unproven
# enqueue rejection classifies as uncertain (see
# ``_UNPROVEN_EFFECT_OPERATIONS``) without ever latching the session's D6b
# effects.
EFFECTFUL_OPERATIONS: Final[frozenset[str]] = frozenset(
    {"start", "resume", "send", "stop", "abort"}
)

# The operations whose unproven rejection is conservatively uncertain: the
# effectful operations plus the Hub-run admission, whose positive pre-effect
# refusals (exact-session absence, unreachability, attachment rejection) stay
# known while every unproven code stays uncertain. An admitted-unknown run
# must never lose its outstanding correlation evidence (issue #324).
_UNPROVEN_EFFECT_OPERATIONS: Final[frozenset[str]] = EFFECTFUL_OPERATIONS | {"enqueue"}

# The Hub-run admission operation and the Hub's positively identified
# admission refusals: the Hub answered with a definitive rejection of the
# enqueue itself (run-queue capacity, a draining Hub), so the run was never
# admitted — positive evidence of non-effect, classified known (issue #324).
# Only the enqueue carries these codes.
_HUB_RUN_ADMISSION: Final = "enqueue"
_HUB_ADMISSION_REFUSED_CODES: Final[frozenset[str]] = frozenset(
    {"run_admission_rejected", "hub_draining"}
)

# The native resume operation (issue #408) and the Hub's positively
# identified reconstruction refusals: the Hub answered the resume command
# definitively without performing the incarnation change — an already-live
# (resident) session, an empty/unavailable saved conversation, an
# unsupported command on this Hub, or a malformed resume request — so the
# reconstruction verifiably did not take effect and the outcome is known.
# The exact saved-record absence (``session_not_found``) maps onto the
# dedicated session-absence error before this set is consulted. A resumed
# session is never silently stopped to satisfy the resident refusal, and no
# fallback reconstruction exists.
_HUB_RESUME: Final = "resume"
_HUB_RESUME_REFUSED_CODES: Final[frozenset[str]] = frozenset(
    {
        "session_already_exists",
        "session_messages_not_found",
        "invalid_resume",
        "unsupported_command",
    }
)


def _bounded_code_message(code: str, qualified_text: str, generic_text: str) -> str:
    """One normalized message interpolating ONLY a qualified code (issue #612).

    A positively qualified machine code may appear in the message (it is the
    closed safe vocabulary downstream classification relies on); a
    shape-valid but unrecognized code never does — the generic safe wording
    is used instead and the detail degrades to the ``unknown`` reason.
    """
    if code in _QUALIFIED_SDK_CODES:
        return qualified_text
    return generic_text


def _failure_detail(
    *,
    operation: str,
    stage: str | None = None,
    reason: str | None = None,
    code: str | None = None,
    diagnostic_owner: str = "task_workflow_handoff",
) -> AgentRuntimeFailureDetail:
    """One bounded detail carrier for the classified failure (issue #612).

    The stage label is the most specific boundary evidence positively held:
    a bridge-observed admission stage when decoded, else the failing backend
    operation label. The reason is the bounded mapped member; construction
    itself degrades any unfamiliar value to ``unknown``.
    """
    resolved_reason = reason
    if resolved_reason is None and code is not None:
        resolved_reason = _REASON_BY_QUALIFIED_CODE.get(code)
    return AgentRuntimeFailureDetail(
        operation=stage if stage is not None else operation,
        reason=resolved_reason if resolved_reason is not None else "unknown",
        elapsed_ms=None,
        diagnostic_owner=diagnostic_owner,
    )


def classify_backend_failure(error: ClineSdkBackendError, *, operation: str) -> AgentRuntimeError:
    """Translate one #71 backend failure into the normalized #67 taxonomy.

    Every normalized failure carries its bounded detail (issue #612) — the
    failing operation/stage label and the bounded reason of the positively
    qualified evidence, with the closed diagnostic-owner member. The detail
    never changes the class or effect semantics below.
    """
    if isinstance(error, ClineSessionNotFoundError):
        return AgentSessionNotFoundError(
            "the exact addressed external session is not live on this runtime",
            failure_detail=_failure_detail(operation=operation, reason="session_not_found"),
        )
    if isinstance(error, ClineBackendUncertainOutcomeError):
        return AgentRuntimeDeliveryUncertainError(
            f"the {operation} outcome is unknown whether it took effect",
            failure_detail=_failure_detail(
                operation=operation,
                stage=error.admission_stage,
                reason=error.admission_reason,
                diagnostic_owner=error.diagnostic_owner,
            ),
        )
    if isinstance(error, ClineRemoteAttachmentRejectedError):
        return AgentRuntimeConfigurationRejectedError(
            f"the runtime rejected the {operation} attachment configuration",
            failure_detail=_failure_detail(operation=operation, reason="configuration_rejected"),
        )
    if isinstance(error, ClineRemoteAttachmentUnavailableError):
        return AgentRuntimeUnavailableError(
            f"the runtime was unreachable for the {operation} before any known effect",
            failure_detail=_failure_detail(operation=operation, reason="connect_failed"),
        )
    if isinstance(error, ClineBridgeProtocolError):
        if error.reason == _NOT_ATTACHED:
            return AgentRuntimeUnavailableError(
                f"the bridge attachment was not established for the {operation}",
                failure_detail=_failure_detail(operation=operation, reason="not_attached"),
            )
        qualified = error.reason in _QUALIFIED_PROTOCOL_REASONS
        return AgentRuntimeConfigurationRejectedError(
            (
                f"the bridge wire protocol rejected the {operation} ({error.reason!r})"
                if qualified
                else f"the bridge wire protocol rejected the {operation}"
            ),
            failure_detail=_failure_detail(
                operation=operation,
                reason=error.reason if qualified else "unknown",
            ),
        )
    if isinstance(error, ClineSdkOperationRejectedError):
        if error.code == _HUB_CONNECT_FAILED:
            return AgentRuntimeUnavailableError(
                f"the remote hub could not be reached for the {operation} ({error.code!r})",
                failure_detail=_failure_detail(operation=operation, code=error.code),
            )
        if operation == _HUB_RUN_ADMISSION and error.code in _HUB_ADMISSION_REFUSED_CODES:
            # The Hub definitively refused the admission itself: the run was
            # never admitted, so this is a positively proven pre-effect
            # refusal — never an uncertainty that strands the receipt.
            return AgentRuntimeUnavailableError(
                f"the hub refused the {operation} ({error.code!r})",
                failure_detail=_failure_detail(operation=operation, reason=error.code),
            )
        if operation == _HUB_RESUME and error.code in _HUB_RESUME_REFUSED_CODES:
            # The Hub definitively refused the native reconstruction itself:
            # the incarnation change verifiably did not take effect, so this
            # is a positively proven pre-effect refusal. The reconstruction
            # fails closed; the resident refusal never authorizes stopping a
            # live incarnation, and no fallback mechanism exists.
            return AgentRuntimeUnavailableError(
                f"the hub refused the {operation} ({error.code!r})",
                failure_detail=_failure_detail(operation=operation, reason=error.code),
            )
        if error.code == _HUB_CONNECTION_CLOSED:
            if operation in _UNPROVEN_EFFECT_OPERATIONS:
                return AgentRuntimeUncertainOutcomeError(
                    "the connection closed around the "
                    f"{operation}; its effect cannot be classified",
                    failure_detail=_failure_detail(operation=operation, code=error.code),
                )
            return AgentRuntimeUnavailableError(
                f"the connection closed before the {operation} could be served ({error.code!r})",
                failure_detail=_failure_detail(operation=operation, code=error.code),
            )
        # Any other code is forwarded by the pinned bridge without
        # establishing whether the operation took effect. For the unproven-
        # effect operations there is no positive evidence of non-effect, so
        # the outcome stays conservatively uncertain (an uncertain Hub-run
        # admission keeps its outstanding receipt instead of latching the
        # D6b effects); a pure read can never take an external effect, so
        # its answered-but-unusable response is a transport-class failure.
        # An unrecognized code is never interpolated into the message and
        # its detail reason degrades to ``unknown`` (issue #612).
        if operation in _UNPROVEN_EFFECT_OPERATIONS:
            return AgentRuntimeUncertainOutcomeError(
                _bounded_code_message(
                    error.code,
                    f"the {operation} was rejected with an unproven effect ({error.code!r})",
                    f"the {operation} was rejected with an unproven effect",
                ),
                failure_detail=_failure_detail(operation=operation, code=error.code),
            )
        return AgentRuntimeTransportError(
            _bounded_code_message(
                error.code,
                f"the {operation} read was answered without a usable response ({error.code!r})",
                f"the {operation} read was answered without a usable response",
            ),
            failure_detail=_failure_detail(operation=operation, code=error.code),
        )
    raise AssertionError(  # pragma: no cover - the D2 taxonomy is closed
        f"unclassified cline backend failure: {type(error).__name__}"
    )
