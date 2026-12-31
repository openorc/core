"""Compact backend-local failure taxonomy of the Cline SDK backend (issue #71).

These typed errors are the failure vocabulary of the language-neutral
``ClineSdkBackend`` seam (:mod:`openorc.adapters.cline.contract`): the
Python transport/process layer (#73) reports them and the Python Cline
adapter (#74) and downstream reconciliation (D6) classify them. They are
deliberately compact — four machine-distinguishable classifications plus the
SDK rejection carrier — and never mirror provider status codes as dozens of
enum values. Mapping onto the normalized universal
``openorc.adapters.agent_runtime`` error taxonomy is the adapter's job
(D5a); this module creates no second public domain taxonomy.

Outcome classification (the discipline downstream code relies on):

- ``ClineRemoteAttachmentRejectedError`` — the remote attachment or its
  configuration was rejected: a known failure decided before any effect.
  Deliberately distinct from unavailability.
- ``ClineRemoteAttachmentUnavailableError`` — the remote could not be
  reached or attached with no knowledge of any effect: unavailable strictly
  before known effect.
- ``ClineBackendUncertainOutcomeError`` — an operation's transport/bridge
  failure or timeout with uncertain effect: an in-flight send/start/control
  might already have reached the Hub. Deliberately not equated with
  non-delivery; callers reconcile against current durable state instead of
  blindly replaying.
- ``ClineSessionNotFoundError`` — positively identified exact-session
  absence: the supplied opaque session ID does not address a session on
  this backend. Distinct from unavailability (the backend answered), and
  never a trigger for session replacement, redirection, or replay.
- ``ClineSdkOperationRejectedError`` — the SDK rejected the operation with
  an available safe machine code (for example the qualified
  ``hub_connection_closed`` / ``hub_connect_failed``) and bounded safe
  structured details (for example a numeric close code). The safe boundary
  is enforced, not advisory: codes are validated machine identifiers and
  details are constrained to the explicitly permitted bounded diagnostic
  fields, so arbitrary provider text or unbounded dictionaries are rejected
  instead of being embedded in exported diagnostics. A bare empty-message
  ``hub_connect_failed`` must not be interpreted as identifying bad
  credentials versus a down Hub: the code is preserved for downstream
  classification, never interpreted here.

Non-inferences: terminal session loss is never inferred from ``stop``,
``abort``, bridge death, WebSocket 1006, or a session record's ``status``.
Public-evidence classification and reconciliation belong to D6; no recovery
algorithm lives in this module.

Safety by authoring and by enforcement: error messages, reprs, and the
``details`` carrier never contain raw SDK/provider exception text, stack
traces, URLs with credentials, tokens, prompts, responses, session
transcripts, or arbitrary JS errors. Native exceptions are discarded at the
boundary — constructors and raisers never chain them (traceback/telemetry
handling can traverse ``__cause__``/``__context__``), so concrete
implementations convert native failures into these sanitized errors after
the failing handler exits. ``ClineSdkOperationRejectedError`` additionally
enforces its own boundary by construction: codes are validated machine
identifiers and details are constrained to the permitted bounded diagnostic
fields, with both excluded from the exception's string and representation.
``ClineBridgeProtocolError`` (the D4 bridge-process transport addition,
#73) carries D3's explicit ``wire_protocol`` rejections — a bounded safe
machine ``reason`` such as ``not_attached`` — and is kept deliberately
distinct from SDK rejection and from positive session absence.
"""

from __future__ import annotations

import re
from types import MappingProxyType
from typing import TYPE_CHECKING

from openorc.adapters.agent_runtime.errors import RUNTIME_DIAGNOSTIC_OWNERS

if TYPE_CHECKING:
    from openorc.adapters.cline.values import JsonObject

__all__ = [
    "ClineBackendUncertainOutcomeError",
    "ClineBridgeProtocolError",
    "ClineRemoteAttachmentRejectedError",
    "ClineRemoteAttachmentUnavailableError",
    "ClineSdkBackendError",
    "ClineSdkOperationRejectedError",
    "ClineSessionNotFoundError",
]


class ClineSdkBackendError(Exception):
    """Base of the Cline SDK backend failure taxonomy."""


class ClineRemoteAttachmentRejectedError(ClineSdkBackendError):
    """The remote attachment/configuration was rejected before any effect.

    A known failure with no effect: the presented attachment inputs or
    configuration were rejected before the operation could take effect.
    """


class ClineRemoteAttachmentUnavailableError(ClineSdkBackendError):
    """The remote was unreachable or unattachable before any known effect."""


class ClineBackendUncertainOutcomeError(ClineSdkBackendError):
    """The outcome is unknown whether the operation took effect.

    A transport/bridge failure or timeout of an operation whose effect — an
    in-flight send/start/control — might already have reached the Hub.
    Neither success nor known failure: callers reconcile against current
    durable state instead of blindly replaying the operation.

    The optional bounded admission-diagnostic fields (issue #612) carry the
    decoded evidence the bridge seam positively observed at the failing
    boundary — the bounded stage and reason of #564's closed vocabularies,
    plus the closed diagnostic-owner member naming which emitter owns the
    detail (the admission seam when it already reported this evidence
    through the searchable ``runtime_admission_uncertain`` warning, else the
    shared workflow-failure handoff). Values are validated against the
    closed vocabularies by construction and degrade safely: an absent,
    malformed, or unfamiliar value becomes ``unknown`` (owner becomes the
    shared-handoff member); no arbitrary text, raw native code, payload, or
    unbounded identifier can pass, and no field ever appears in the
    exception's string or representation. The evidence is transport
    diagnostics only — never delivery, non-delivery, refusal, or
    Hub-acceptance evidence — and never changes the uncertain-outcome
    classification or any effect semantics.
    """

    def __init__(
        self,
        *args: object,
        admission_stage: str | None = None,
        admission_reason: str | None = None,
        diagnostic_owner: str | None = None,
    ) -> None:
        super().__init__(*args)
        self.admission_stage = _canonical_admission_value(admission_stage)
        self.admission_reason = _canonical_admission_value(admission_reason)
        if isinstance(diagnostic_owner, str) and diagnostic_owner in RUNTIME_DIAGNOSTIC_OWNERS:
            self.diagnostic_owner = diagnostic_owner
        else:
            self.diagnostic_owner = "task_workflow_handoff"

    def __repr__(self) -> str:
        return "ClineBackendUncertainOutcomeError()"


class ClineSessionNotFoundError(ClineSdkBackendError):
    """The exact addressed opaque session ID does not address a session here.

    Positively identified exact-session absence — distinct from remote
    unavailability (the backend answered), and never a trigger for creating
    a replacement session, redirecting to another conversation, or
    replaying the operation.
    """


# Safe machine-code shape of ``ClineSdkOperationRejectedError.code``:
# lowercase snake_case identifiers of bounded length. Arbitrary provider
# text (which could carry sensitive content) cannot satisfy the shape, so
# it is rejected instead of being embedded in exported exception text or
# representations. The vocabulary extends through later qualification by
# remaining within this shape.
_MACHINE_CODE_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
_MAX_MACHINE_CODE_LENGTH = 64


def _canonical_admission_value(value: str | None) -> str | None:
    """One bounded admission-diagnostic value, degrading malformed input.

    An absent value stays ``None`` — no evidence is distinguishable from an
    explicitly reported value, as the bridge decode already guarantees. A
    value outside the bounded machine-identifier shape degrades to the
    ``unknown`` member instead of being raised, so no arbitrary text can be
    carried; the closed vocabulary membership itself is enforced upstream by
    the bridge decode and the normalized carrier.
    """
    if value is None:
        return None
    if (
        isinstance(value, str)
        and len(value) <= _MAX_MACHINE_CODE_LENGTH
        and _MACHINE_CODE_PATTERN.fullmatch(value) is not None
    ):
        return value
    return "unknown"


# The explicitly permitted bounded diagnostic fields of
# ``ClineSdkOperationRejectedError.details``, declared here and extended
# only as later SDK requirements demonstrate safe machine evidence (for
# example the numeric close code of the pinned baseline).
_PERMITTED_DETAIL_FIELDS = MappingProxyType({"close_code": int})


class ClineSdkOperationRejectedError(ClineSdkBackendError):
    """The SDK rejected the operation with a safe machine code.

    ``code`` is a safe machine identifier from the qualified baseline (for
    example ``hub_connection_closed`` / ``hub_connect_failed``), preserved
    for downstream classification and enforced by construction to a
    lowercase snake_case machine identifier of bounded length: arbitrary
    provider text is rejected, never embedded in the exception text or
    representation. ``details`` carries only the explicitly permitted
    bounded diagnostic fields (``_PERMITTED_DETAIL_FIELDS``, for example a
    numeric close code); unknown fields or mistyped values are rejected,
    and details never appear in the exception's string or representation.
    Neither value is interpreted here: a bare empty-message
    ``hub_connect_failed`` does not identify bad credentials versus a down
    Hub.
    """

    def __init__(self, code: str, details: JsonObject | None = None) -> None:
        if (
            not isinstance(code, str)
            or len(code) > _MAX_MACHINE_CODE_LENGTH
            or _MACHINE_CODE_PATTERN.fullmatch(code) is None
        ):
            raise ValueError(
                "ClineSdkOperationRejectedError.code must be a lowercase "
                "snake_case machine identifier of at most 64 characters"
            )
        if details is not None:
            if not isinstance(details, dict):
                raise ValueError(
                    "ClineSdkOperationRejectedError.details must be None or a "
                    "JSON object of permitted bounded diagnostic fields"
                )
            for key, value in details.items():
                if type(value) is not _PERMITTED_DETAIL_FIELDS.get(key):
                    raise ValueError(
                        "ClineSdkOperationRejectedError.details may only carry "
                        "the permitted bounded diagnostic fields with their "
                        "declared types"
                    )
        self.code = code
        self.details = details
        super().__init__(f"cline sdk operation rejected with machine code {code!r}")

    def __repr__(self) -> str:
        return f"ClineSdkOperationRejectedError(code={self.code!r})"


class ClineBridgeProtocolError(ClineSdkBackendError):
    """The bridge wire protocol positively rejected an operation or frame.

    D4 transport addition for the concrete bridge-process backend (#73):
    carries D3's explicit ``wire_protocol`` rejections (bounded safe
    ``reason``: ``parse_error`` / ``invalid_request`` / ``method_not_found``
    / ``invalid_params`` / ``not_attached``) and the backend's local
    not-attached rejection, which mirrors them. Deliberately distinct from
    ``ClineSdkOperationRejectedError`` (the SDK answered with a machine
    code) and ``ClineSessionNotFoundError`` (positive exact-session
    absence). ``reason`` is a validated safe machine identifier preserved
    for downstream classification, never interpreted here, and never
    carrying payload content.
    """

    def __init__(self, reason: str) -> None:
        if (
            not isinstance(reason, str)
            or len(reason) > _MAX_MACHINE_CODE_LENGTH
            or _MACHINE_CODE_PATTERN.fullmatch(reason) is None
        ):
            raise ValueError(
                "ClineBridgeProtocolError.reason must be a lowercase "
                "snake_case machine identifier of at most 64 characters"
            )
        self.reason = reason
        super().__init__(f"cline bridge wire protocol rejected with reason {reason!r}")

    def __repr__(self) -> str:
        return f"ClineBridgeProtocolError(reason={self.reason!r})"
