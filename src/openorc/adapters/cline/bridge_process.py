"""Concrete bridge-process implementation of the ``ClineSdkBackend`` (issue #73).

This module is the D4 transport half of the language-neutral Cline SDK
backend seam (:mod:`openorc.adapters.cline.contract`): one concrete,
synchronous Python backend that lazily starts, owns, and supervises a
long-lived **local** Node subprocess running D3's built stdio entrypoint
(``packages/cline-sdk-bridge/dist/cli.js``), and speaks D3's fixed
newline-delimited JSON-RPC 2.0 wire contract with it.

The child process is a replaceable language shim, not a service: it uses
piped stdin/stdout only — no TCP port, daemon, database, or service
discovery — and one backend instance owns at most one child-process
attachment at a time. The backend introduces no workflow, domain, task,
session-readiness, or persistence semantics: it never decides that a
returned session ID is a usable OpenOrc Task session, never replaces or
reconstructs an external Cline session, never replays an uncertain send,
and never issues Cline ``delete`` or an implicit ``stop``/``abort``. It
transports the caller-supplied ``ClineRemoteConfig`` and
``ClineStartRequest`` verbatim, returns the declared D2 typed results, and
converts wire failures into exactly one sanitized
:mod:`openorc.adapters.cline.errors` backend error.

Failure discipline (conservative outcome classification):

- A positively received wire ``error.data`` classification maps one-to-one
  onto the existing D2 error classes. D3's explicit ``wire_protocol``
  rejections map onto the narrowly scoped :class:`ClineBridgeProtocolError`;
  the same error is raised locally for ordinary operations attempted before
  a successful ``connect`` attachment (``not_attached``).
- A timeout, process crash/exit, broken pipe, or malformed wire output
  after a request may have been dispatched resolves that call as
  :class:`ClineBackendUncertainOutcomeError` — never as known
  non-delivery — and invalidates the affected attachment: further use
  requires an explicit reconnect. A demonstrable failure before dispatch
  (missing Node runtime, missing built entrypoint, unserializable caller
  inputs) remains a known failure.
- Native transport exceptions are discarded, never chained: the sanitized
  backend error is raised after the failing handler exits, so ``__cause__``
  and ``__context__`` stay empty and no raw error text, prompt, transcript,
  token, or payload content can leak through exception strings, ``repr``,
  spans, or logs. stdout frames are never logged; the child's stderr is
  discarded (``/dev/null``) and never treated as diagnostic text.

Hub-native admission and observation operations (issue #321) transport the
public SDK Hub command surface verbatim: ``enqueue`` returns the verified
nonblocking acknowledgement as transport evidence for later exact
correlation, ``list_runs`` forwards status-only run records, and
``subscribe_hub`` forwards Hub event envelopes with envelope-owned
identity. Admission is never delivery or execution; transport losses and
dispatch timeouts resolve as uncertain outcomes, never as refusals, and
never authorize a resend.

Consequence tracking (issue #564): an uncertain enqueue admission carries
bounded, sanitized evidence through the pending result — the last observed
SDK step reported by the bridge, or the observed local bridge-process step
when SDK progress is unavailable — and the calling thread emits one
searchable ``runtime_admission_uncertain`` warning before backend failure
normalization discards the evidence. Evidence is never delivery, refusal, or
Hub-acceptance proof and never changes the outcome classification. The
emission and the detail ownership are enqueue-only (issue #612): a
non-enqueue uncertain reply carries its decoded bounded transport reason
through normalization into the shared workflow-failure handoff instead, and
each converted backend error carries exactly the evidence its branch
observed and emitted, stamped with the closed diagnostic-owner member.

Concurrency discipline: request frames are written atomically under a
short write lock (never held while awaiting a reply), a dedicated reader
thread matches replies to their exact per-generation request IDs as they
complete out of order, and event notifications dispatch to their subscription
listeners through two dispatchers (issue #590): a bounded best-effort
presentation dispatcher and an independent, ordered, non-dropping operational
FIFO dispatcher for mandatory run/usage evidence, with unsupported event types
dropped by a strict native event-type allowlist before any queuing (listener
code never runs under transport locks or on the reader thread). Lifecycle
changes — ``connect`` replacement, ``dispose``, explicit reconnection —
are serialized against the process generation and outstanding requests.
A replaced child's late replies can never satisfy the new attachment's
calls, and old subscription handles never resurrect onto a new attachment.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import re
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from openorc.adapters.cline.errors import (
    ClineBackendUncertainOutcomeError,
    ClineBridgeProtocolError,
    ClineRemoteAttachmentRejectedError,
    ClineRemoteAttachmentUnavailableError,
    ClineSdkBackendError,
    ClineSdkOperationRejectedError,
    ClineSessionNotFoundError,
)
from openorc.adapters.cline.values import (
    ClineHubEvent,
    ClineProvider,
    ClineProviderModel,
    ClineRemoteConfig,
    ClineResumeRequest,
    ClineResumeResult,
    ClineRunAdmission,
    ClineSessionEvent,
    ClineStartRequest,
    ClineStartResult,
    JsonObject,
    Subscription,
)
from openorc.observability import annotate_span, application_span, emit_runtime_admission_uncertain

__all__ = ["ClineBridgeProcessBackend"]

logger = logging.getLogger(__name__)

_TRACER_SCOPE = "openorc.adapters.cline.bridge_process"

_CONNECT_SPAN_NAME = "cline_bridge.connect"
_START_SPAN_NAME = "cline_bridge.start"
_RESUME_SPAN_NAME = "cline_bridge.resume_session"
_SEND_SPAN_NAME = "cline_bridge.send"
_ENQUEUE_SPAN_NAME = "cline_bridge.enqueue"
_STOP_SPAN_NAME = "cline_bridge.stop"
_ABORT_SPAN_NAME = "cline_bridge.abort"
_GET_SPAN_NAME = "cline_bridge.get"
_READ_MESSAGES_SPAN_NAME = "cline_bridge.read_messages"
_LIST_HISTORY_SPAN_NAME = "cline_bridge.list_history"
_LIST_RUNS_SPAN_NAME = "cline_bridge.list_runs"
_GET_ACCUMULATED_USAGE_SPAN_NAME = "cline_bridge.get_accumulated_usage"
_LIST_PROVIDERS_SPAN_NAME = "cline_bridge.list_providers"
_LIST_PROVIDER_MODELS_SPAN_NAME = "cline_bridge.list_provider_models"
_SUBSCRIBE_SPAN_NAME = "cline_bridge.subscribe"
_SUBSCRIBE_HUB_SPAN_NAME = "cline_bridge.subscribe_hub"
_UNSUBSCRIBE_SPAN_NAME = "cline_bridge.unsubscribe"
_DISPOSE_SPAN_NAME = "cline_bridge.dispose"

# Deployment configuration of the default launch command. The defaults are
# deterministic for the source-available repository layout (the built D3
# entrypoint inside this repository, Node resolved from PATH); the
# environment overrides exist for deployments that keep the bridge package
# elsewhere. Test doubles inject the full command through the constructor.
_NODE_OVERRIDE_ENV = "OPENORC_CLINE_BRIDGE_NODE"
_ENTRYPOINT_OVERRIDE_ENV = "OPENORC_CLINE_BRIDGE_ENTRYPOINT"

# Bounded request waits appropriate to potentially long model-backed sends;
# both knobs are constructor-configurable so tests can run tight bounds.
_DEFAULT_REQUEST_TIMEOUT_SECONDS = 900.0
_DEFAULT_TEARDOWN_GRACE_SECONDS = 2.0
_REAP_WAIT_SECONDS = 5.0
_DISPATCH_JOIN_SECONDS = 5.0

# One newline-delimited stdout line is one frame. A longer "line" is wire
# corruption, not a frame, and invalidates the attachment.
_MAX_FRAME_BYTES = 64 * 1024 * 1024

# The bounded, best-effort presentation dispatcher per attachment (issue
# #590). Events beyond the bound are dropped observations — honest optional
# telemetry loss, never workflow authority — so a slow presentation listener
# can never stall the reader, an independent RPC, or the operational stream.
_DISPATCH_QUEUE_BOUND = 256

# The strict native event-type allowlist (issue #590), applied before any
# dispatch queuing in both the bridge process and its local dispatch paths.
# It is the closed set of native event kinds today's qualified consumers
# interpret: hub_projection.py's start/terminal run classification,
# telemetry_live.py's liveness tracking, activity.py's session projection,
# and the usage pulse hub_observation.py derives from the shared projection.
# Everything else — raw assistant/reasoning streaming deltas (including the
# unqualified ``chunk`` kind), unqualified nested agent events, and unknown
# kinds — is dropped before queuing and never reaches either dispatcher.
# Discriminator/content-type filtering only: surviving payloads are still
# forwarded verbatim, and the consumers' own projections remain in place.
_HUB_EVENT_KIND_ALLOWLIST: Final[frozenset[str]] = frozenset(
    {
        "run.started",
        "run.completed",
        "run.failed",
        "run.aborted",
        "run.heartbeat",
    }
)

# Hub kinds whose delivery is mandatory operational evidence (start and
# terminal run evidence). Every other allowlisted hub kind is presentation.
_OPERATIONAL_HUB_EVENT_KINDS: Final[frozenset[str]] = frozenset(
    {"run.started", "run.completed", "run.failed", "run.aborted"}
)

_SESSION_EVENT_KIND_ALLOWLIST: Final[frozenset[str]] = frozenset(
    {"agent_event", "status", "ended", "session_snapshot"}
)

# The nested agent-event discriminators activity.py's qualified projection
# can interpret. ``usage`` is the qualifying usage/accounting signal whose
# delivery is mandatory operational evidence (the cost path's cumulative
# re-read trigger); every other qualified nested type is presentation.
_AGENT_EVENT_TYPE_ALLOWLIST: Final[frozenset[str]] = frozenset(
    {
        "content_start",
        "content_update",
        "content_end",
        "iteration_start",
        "iteration_end",
        "notice",
        "usage",
        "done",
        "error",
    }
)

# The content types each content-kind nested agent event may carry for the
# qualified projection. Streaming text/reasoning updates are raw deltas and
# are never supported: only completed content ends become commentary, and
# only tool updates are safe progress.
_AGENT_CONTENT_TYPES: Final[dict[str, frozenset[str]]] = {
    "content_start": frozenset({"reasoning", "tool"}),
    "content_update": frozenset({"tool"}),
    "content_end": frozenset({"reasoning", "tool", "text"}),
}

_ROUTE_OPERATIONAL: Final[str] = "operational"
_ROUTE_PRESENTATION: Final[str] = "presentation"


def _hub_event_route(kind: str) -> str | None:
    """Classify one Hub event kind as operational, presentation, or unsupported.

    ``None`` means the event name is outside the strict allowlist: it is
    dropped before any dispatch queuing and never reaches a dispatcher.
    """
    if kind in _OPERATIONAL_HUB_EVENT_KINDS:
        return _ROUTE_OPERATIONAL
    if kind in _HUB_EVENT_KIND_ALLOWLIST:
        return _ROUTE_PRESENTATION
    return None


def _session_event_route(kind: str, payload: JsonObject) -> str | None:
    """Classify one session event as operational, presentation, or unsupported.

    ``None`` means the native event is outside the strict allowlist — an
    unsupported kind (including raw ``chunk`` deltas), an unqualified or
    malformed nested agent event, or an unqualified content type — and is
    dropped before any dispatch queuing. The nested discriminator and
    content-type checks mirror exactly what the shared qualified projection
    can interpret; no other payload field is inspected.
    """
    if kind not in _SESSION_EVENT_KIND_ALLOWLIST:
        return None
    if kind != "agent_event":
        return _ROUTE_PRESENTATION
    nested = payload.get("event")
    if not isinstance(nested, dict):
        return None
    event_type = nested.get("type")
    if not isinstance(event_type, str) or event_type not in _AGENT_EVENT_TYPE_ALLOWLIST:
        return None
    if event_type == "usage":
        return _ROUTE_OPERATIONAL
    content_types = _AGENT_CONTENT_TYPES.get(event_type)
    if content_types is None:
        return _ROUTE_PRESENTATION
    content_type = nested.get("contentType")
    if not isinstance(content_type, str) or content_type not in content_types:
        return None
    return _ROUTE_PRESENTATION


def _report_operational_dispatch_failure(error: BaseException) -> None:
    """Report one failed mandatory delivery through the existing safe
    observation diagnostics (issue #590).

    A failed operational delivery can leave an admitted run unsettled, so it
    is never silently swallowed and never conflated with the contained
    presentation listener failures: one bounded, type-only warning names the
    failure class while the subscription's existing loss signal marks the
    observation lost. This preserves uncertainty — no recovery, redelivery,
    polling, or synthetic terminal outcome is attempted here — and no event
    kind, payload, session, or transcript material can leak into the
    diagnostic.
    """
    logger.warning(
        "bridge operational event dispatch failed (%s); subscription marked lost",
        type(error).__name__,
    )


_WIRE_PROTOCOL_KIND = "wire_protocol"
_NOT_ATTACHED_REASON = "not_attached"

# The safe machine-identifier shape shared with the D2 error boundary:
# lowercase snake_case of bounded length. Arbitrary provider text cannot
# satisfy the shape and is therefore never embedded in raised errors.
_MACHINE_CODE_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
_MAX_MACHINE_CODE_LENGTH = 64

# Closed admission-diagnostic vocabularies (issue #564): the SDK-side steps
# the bridge can report per enqueue (plus its ``unknown`` fallback) and the
# bounded reason vocabulary mapped from qualified native evidence. Both are
# validated independently when decoding enqueue errors; absent, malformed,
# or unfamiliar values fall back to ``unknown`` and never change the outcome.
_ADMISSION_STAGE_ALLOWLIST = frozenset(
    {
        "hub_acquire",
        "command_pending",
        "dispatch_callback",
        "reply_received",
        "unknown",
    }
)
_ADMISSION_REASON_ALLOWLIST = frozenset(
    {
        "command_timeout",
        "connect_timeout",
        "connect_failed",
        "connection_closed",
        "connection_not_open",
        "invalid_ack",
        "unknown",
    }
)


def _is_machine_identifier(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) <= _MAX_MACHINE_CODE_LENGTH
        and _MACHINE_CODE_PATTERN.fullmatch(value) is not None
    )


@dataclass(frozen=True)
class _Failure:
    """Bounded, sanitized wire-failure classification; no payload content.

    ``admission_stage``/``admission_reason`` carry the optional bounded
    enqueue-admission diagnostic evidence (issue #564): a bridge-reported
    SDK-side observation, or the observed local bridge-process step when SDK
    progress is unavailable. Absent values mean the evidence is unavailable;
    they never change the outcome classification and never authorize
    settlement, retry, redispatch, or release.
    """

    kind: str
    reason: str | None = None
    code: str | None = None
    close_code: int | None = None
    admission_stage: str | None = None
    admission_reason: str | None = None


_UNCERTAIN_FAILURE = _Failure(kind="uncertain_outcome")


def _enqueue_local_failure(method: str, stage: str) -> _Failure:
    """The conservative enqueue failure recording only the observed local
    bridge-process step when SDK progress is unavailable (issue #564)."""
    if method == "enqueue":
        return _Failure(kind="uncertain_outcome", admission_stage=stage)
    return _UNCERTAIN_FAILURE


# Marker returned by result decoding when a reply violates the declared D2
# Python shape for its operation. The stream is still aligned, so only the
# affected call is resolved — conservatively as an uncertain outcome.
_INVALID_RESULT = object()


class _RequestSerializationError(Exception):
    """A caller-supplied parameter object could not be serialized to wire JSON."""


def _decode_admission_diagnostic(data: dict[str, Any]) -> tuple[str | None, str | None]:
    """Decode the optional bounded enqueue-admission diagnostic evidence.

    Stage and reason are validated independently against exact allowlists;
    absent, malformed, or unfamiliar values fall back to ``unknown`` without
    changing the outcome. A reply without any diagnostic object reports no
    evidence at all (older bridge compatibility), which stays distinguishable
    from an explicitly reported ``unknown``. Values are type-checked before
    the membership test — malformed JSON shapes (arrays, objects, numbers)
    degrade to ``unknown`` on the reader thread and can never raise.
    """
    diagnostic = data.get("diagnostic")
    if not isinstance(diagnostic, dict):
        return None, None
    stage = diagnostic.get("stage")
    if not isinstance(stage, str) or stage not in _ADMISSION_STAGE_ALLOWLIST:
        stage = "unknown"
    reason = diagnostic.get("reason")
    if not isinstance(reason, str) or reason not in _ADMISSION_REASON_ALLOWLIST:
        reason = "unknown"
    return stage, reason


def _decode_uncertain_reason(data: dict[str, Any]) -> str | None:
    """Decode the bounded transport reason of a non-enqueue uncertain reply
    (issue #612).

    The bridge attaches the reason-only bounded diagnostic of a mapped
    qualified native evidence code (for example a command timeout) to its
    uncertain replies. Only the reason is read here — a non-enqueue
    operation has no admission stage — and an absent, malformed, or
    unfamiliar value reports no evidence at all. The reason never changes
    the uncertain-outcome classification.
    """
    diagnostic = data.get("diagnostic")
    if not isinstance(diagnostic, dict):
        return None
    reason = diagnostic.get("reason")
    if not isinstance(reason, str) or reason not in _ADMISSION_REASON_ALLOWLIST:
        return None
    return reason


def _classify_error(error: Any, method: str | None = None) -> _Failure:
    """Map one wire ``error`` body onto the bounded failure classification.

    Unknown or malformed classifications resolve conservatively as an
    uncertain outcome; nothing received from the wire is ever embedded in a
    raised error. Uncertain enqueue errors additionally decode the bounded
    admission diagnostic evidence (issue #564); uncertain non-enqueue
    replies decode the bounded transport reason only (issue #612) — an
    observed timeout is never reported as unknown merely because the effect
    is unproven.
    """
    if not isinstance(error, dict):
        return _UNCERTAIN_FAILURE
    data = error.get("data")
    if not isinstance(data, dict):
        return _UNCERTAIN_FAILURE
    kind = data.get("kind")
    if kind in (
        "remote_attachment_rejected",
        "remote_attachment_unavailable",
        "uncertain_outcome",
        "session_not_found",
    ):
        if kind == "uncertain_outcome" and method == "enqueue":
            stage, admission_reason = _decode_admission_diagnostic(data)
            return _Failure(kind=kind, admission_stage=stage, admission_reason=admission_reason)
        if kind == "uncertain_outcome":
            return _Failure(kind=kind, admission_reason=_decode_uncertain_reason(data))
        return _Failure(kind=kind)
    if kind == "sdk_operation_rejected":
        code = data.get("code")
        if not _is_machine_identifier(code):
            return _UNCERTAIN_FAILURE
        close_code = data.get("close_code")
        if close_code is not None and type(close_code) is not int:
            close_code = None
        return _Failure(kind=kind, code=code, close_code=close_code)
    if kind == _WIRE_PROTOCOL_KIND:
        reason = data.get("reason")
        if not _is_machine_identifier(reason):
            return _UNCERTAIN_FAILURE
        return _Failure(kind=kind, reason=reason)
    return _UNCERTAIN_FAILURE


def _failure_to_error(failure: _Failure, *, method: str | None = None) -> ClineSdkBackendError:
    """Convert one classified wire failure into exactly one D2 backend error.

    An uncertain outcome carries the bounded admission-diagnostic evidence
    the seam positively observed (issue #612), stamped with the closed
    diagnostic-owner member: the enqueue admission seam when IT already
    emitted the searchable #564 warning for this evidence, else the shared
    workflow-failure handoff. The evidence never changes the error class.
    """
    if failure.kind == "remote_attachment_rejected":
        return ClineRemoteAttachmentRejectedError()
    if failure.kind == "remote_attachment_unavailable":
        return ClineRemoteAttachmentUnavailableError()
    if failure.kind == "session_not_found":
        return ClineSessionNotFoundError()
    if failure.kind == "sdk_operation_rejected":
        code = failure.code
        assert code is not None  # classification guarantees a validated machine code
        details = None if failure.close_code is None else {"close_code": failure.close_code}
        return ClineSdkOperationRejectedError(code, details)
    if failure.kind == _WIRE_PROTOCOL_KIND:
        reason = failure.reason
        assert reason is not None  # classification guarantees a validated machine reason
        return ClineBridgeProtocolError(reason)
    return ClineBackendUncertainOutcomeError(
        admission_stage=failure.admission_stage,
        admission_reason=failure.admission_reason,
        diagnostic_owner=(
            "runtime_admission_warning"
            if method == "enqueue"
            and (failure.admission_stage is not None or failure.admission_reason is not None)
            else "task_workflow_handoff"
        ),
    )


def _decode_result(method: str, value: Any) -> Any:
    """Structurally validate one reply against the declared D2 Python type.

    Only the declared shape is checked; contents are never interpreted.
    Returns the decoded D2 value or the ``_INVALID_RESULT`` marker.
    """
    if method in ("connect", "stop", "abort", "unsubscribe"):
        return None if value is None else _INVALID_RESULT
    if method in ("send", "get", "get_accumulated_usage"):
        if value is None:
            return None
        return value if isinstance(value, dict) else _INVALID_RESULT
    if method in ("read_messages", "list_history"):
        if isinstance(value, list) and all(isinstance(item, dict) for item in value):
            return list(value)
        return _INVALID_RESULT
    if method == "start":
        if not isinstance(value, dict):
            return _INVALID_RESULT
        session_id = value.get("session_id")
        result = value.get("result")
        if not isinstance(session_id, str) or not session_id.strip():
            return _INVALID_RESULT
        if result is not None and not isinstance(result, dict):
            return _INVALID_RESULT
        return ClineStartResult(session_id=session_id, result=result)
    if method == "resume":
        if not isinstance(value, dict):
            return _INVALID_RESULT
        session_id = value.get("session_id")
        if not isinstance(session_id, str) or not session_id.strip():
            return _INVALID_RESULT
        return ClineResumeResult(session_id=session_id)
    if method == "subscribe":
        if isinstance(value, dict):
            subscription_id = value.get("subscription_id")
            if isinstance(subscription_id, str) and subscription_id.strip():
                return subscription_id
        return _INVALID_RESULT
    if method == "subscribe_hub":
        if isinstance(value, dict):
            subscription_id = value.get("subscription_id")
            if isinstance(subscription_id, str) and subscription_id.strip():
                return subscription_id
        return _INVALID_RESULT
    if method == "enqueue":
        if not isinstance(value, dict):
            return _INVALID_RESULT
        run_id = value.get("run_id")
        accepted_at = value.get("accepted_at")
        queue_position = value.get("queue_position")
        if not isinstance(run_id, str) or not run_id.strip():
            return _INVALID_RESULT
        # Exact-type checks exclude booleans and floats: the bridge verifies
        # safe integers, and anything else cannot carry a verified handle.
        if type(accepted_at) is not int:
            return _INVALID_RESULT
        if type(queue_position) is not int or queue_position < 0:
            return _INVALID_RESULT
        return ClineRunAdmission(
            run_id=run_id, accepted_at=accepted_at, queue_position=queue_position
        )
    if method == "list_runs":
        if isinstance(value, list) and all(isinstance(item, dict) for item in value):
            return list(value)
        return _INVALID_RESULT
    if method in ("list_providers", "list_provider_models"):
        # The declared reply shape is one projected allowlist array keyed in
        # the reply object; contents stay uninterpreted here.
        if isinstance(value, dict):
            records = value.get("providers" if method == "list_providers" else "models")
            if isinstance(records, list) and all(isinstance(item, dict) for item in records):
                return records
        return _INVALID_RESULT
    return _INVALID_RESULT


def _project_providers(records: list[JsonObject]) -> list[ClineProvider]:
    """Project the bridge's allowlisted provider records into typed values.

    A record outside the declared projected shape fails the whole
    observation conservatively — a malformed catalog is never reshaped
    into a partial or empty answer. The raised backend error is clean of
    any chain: the failing record is discarded, never carried.
    """
    providers: list[ClineProvider] = []
    for record in records:
        provider = ClineProvider.from_projected(record)
        if provider is None:
            raise ClineBackendUncertainOutcomeError()
        providers.append(provider)
    return providers


def _project_provider_models(records: list[JsonObject]) -> list[ClineProviderModel]:
    """Project the bridge's allowlisted model records into typed values.

    Same conservative whole-observation discipline as
    :func:`_project_providers`: a record outside the declared projected
    shape fails the entire read, and the raised backend error is clean of
    any chain.
    """
    models: list[ClineProviderModel] = []
    for record in records:
        model = ClineProviderModel.from_projected(record)
        if model is None:
            raise ClineBackendUncertainOutcomeError()
        models.append(model)
    return models


def _remote_params(remote: ClineRemoteConfig) -> JsonObject:
    """Flatten the remote attachment inputs exactly as D3 expects them."""
    params: JsonObject = {"endpoint": remote.endpoint, "client_identity": remote.client_identity}
    if remote.auth_token is not None:
        params["auth_token"] = remote.auth_token
    if remote.remote_options is not None:
        params["remote_options"] = remote.remote_options
    return params


def _start_params(request: ClineStartRequest) -> JsonObject:
    """Flatten the complete fresh-construction bundle verbatim; nothing
    synthesized. Same-ID reconstruction is the ``resume`` operation. An unset
    reasoning-effort preference stays absent on the wire (issue #435), and a
    paired construction-path omission stays absent on the wire (issue #455):
    the intentional native-workspace selection is conveyed by omitting both
    ``cwd`` and ``workspace_root``, never by transmitting nulls."""
    params: JsonObject = {
        "provider_id": request.provider_id,
        "model_id": request.model_id,
        "mode": request.mode.value,
        "rules": request.rules,
        "system_prompt": request.system_prompt,
        "enable_tools": request.enable_tools,
        "interactive": request.interactive,
        "tool_policies": request.tool_policies,
    }
    if request.cwd is not None:
        params["cwd"] = request.cwd
        params["workspace_root"] = request.workspace_root
    if request.reasoning_effort is not None:
        params["reasoning_effort"] = request.reasoning_effort
    return params


def _resume_params(request: ClineResumeRequest) -> JsonObject:
    """Flatten the complete reconstruction bundle verbatim; nothing
    synthesized. The Hub performs the saved-history loading (issue #408) —
    no transcript is ever uploaded. An unset reasoning-effort preference
    stays absent on the wire (issue #435), and a paired construction-path
    omission stays absent on the wire (issue #455): the intentional
    native-workspace selection is conveyed by omitting both ``cwd`` and
    ``workspace_root``, never by transmitting nulls."""
    params: JsonObject = {
        "session_id": request.session_id,
        "provider_id": request.provider_id,
        "model_id": request.model_id,
        "mode": request.mode.value,
        "rules": request.rules,
        "system_prompt": request.system_prompt,
        "enable_tools": request.enable_tools,
        "interactive": request.interactive,
        "tool_policies": request.tool_policies,
    }
    if request.cwd is not None:
        params["cwd"] = request.cwd
        params["workspace_root"] = request.workspace_root
    if request.reasoning_effort is not None:
        params["reasoning_effort"] = request.reasoning_effort
    return params


def _default_entrypoint_path() -> Path:
    """Repository-local built entrypoint of the D3 bridge package."""
    repository_root = Path(__file__).resolve().parents[4]
    return repository_root / "packages" / "cline-sdk-bridge" / "dist" / "cli.js"


class _SubscriptionEntry[EventT: (ClineSessionEvent, ClineHubEvent)]:
    """One local registration of a wire subscription ID to its listener."""

    __slots__ = ("active", "filter_session_id", "listener", "lost", "subscription_id")

    def __init__(
        self,
        subscription_id: str,
        filter_session_id: str | None,
        listener: Callable[[EventT], None],
    ) -> None:
        self.subscription_id = subscription_id
        self.filter_session_id = filter_session_id
        self.listener = listener
        self.active = True
        self.lost = threading.Event()


class _PendingCall:
    """One in-flight request awaiting its exact reply (or a safe failure)."""

    __slots__ = ("event", "method", "outcome", "request_id", "started")

    def __init__(self, request_id: str, method: str) -> None:
        self.request_id = request_id
        self.method = method
        self.event = threading.Event()
        self.outcome: tuple[bool, Any] | None = None
        # Monotonic clock of the admission attempt (issue #564): measured
        # from the pending-call creation through resolution, never a wall
        # clock, never workflow authority.
        self.started = time.monotonic()


class _BridgeAttachment:
    """One local child-process attachment owned by one backend instance.

    Owns exactly one child process, its piped stdio, the per-generation
    pending-call map, the local subscription registry, the dedicated stdout
    reader, and one small event dispatcher. No connection pool, no service
    identity, no durable state.
    """

    def __init__(
        self,
        generation: int,
        process: subprocess.Popen[bytes],
        backend: ClineBridgeProcessBackend,
        request_timeout: float,
        teardown_grace: float,
    ) -> None:
        self.generation = generation
        self.process = process
        self._backend = backend
        self._request_timeout = request_timeout
        self._teardown_grace = teardown_grace
        self._lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._finalization_lock = threading.Lock()
        self._child_lock = threading.Lock()
        self._finalized = False
        self._child_shutdown = False
        self._next_request_number = 0
        self._pending: dict[str, _PendingCall] = {}
        self._subscriptions: dict[str, _SubscriptionEntry[Any]] = {}
        self._closing = threading.Event()
        self._dispatch_queue: queue.Queue[
            tuple[_SubscriptionEntry[Any], ClineSessionEvent | ClineHubEvent]
        ] = queue.Queue(maxsize=_DISPATCH_QUEUE_BOUND)
        # The independent, ordered, non-dropping operational FIFO (issue
        # #590): mandatory operational evidence is deliberately unbounded —
        # no arbitrary drop-on-full count limit — because a discarded start,
        # terminal, or usage signal can leave an admitted run unsettled. Its
        # own dispatcher serves it; presentation interest, slow callbacks, or
        # presentation overflow can never cause an operational event to be
        # dropped or prevent accounting.
        self._operational_queue: queue.Queue[
            tuple[_SubscriptionEntry[Any], ClineSessionEvent | ClineHubEvent]
        ] = queue.Queue()
        self._reader = threading.Thread(
            target=self._reader_loop, name=f"openorc-cline-bridge-reader-{generation}", daemon=True
        )
        self._dispatcher = threading.Thread(
            target=self._dispatcher_loop,
            name=f"openorc-cline-bridge-dispatcher-{generation}",
            daemon=True,
        )
        self._operational_dispatcher = threading.Thread(
            target=self._operational_dispatcher_loop,
            name=f"openorc-cline-bridge-operational-dispatcher-{generation}",
            daemon=True,
        )
        self._reader.start()
        self._dispatcher.start()
        self._operational_dispatcher.start()

    def dispatch(self, method: str, params: JsonObject) -> _PendingCall:
        """Register one pending call, then write its frame atomically.

        The write lock is short — held only for the serialized frame write,
        never while awaiting the reply.
        """
        with self._lock:
            self._next_request_number += 1
            request_id = f"{self.generation}.{self._next_request_number}"
        frame = {"jsonrpc": "2.0", "id": request_id, "method": method, "params": params}
        try:
            payload = json.dumps(frame).encode("utf-8") + b"\n"
        except (TypeError, ValueError):
            raise _RequestSerializationError from None
        pending = _PendingCall(request_id, method)
        with self._lock:
            self._pending[request_id] = pending
        try:
            with self._write_lock:
                stdin = self.process.stdin
                assert stdin is not None  # guaranteed by _launch before the attachment exists
                stdin.write(payload)
                stdin.flush()
        except (OSError, ValueError):
            # OSError: broken pipe (the child is gone). ValueError: the pipe
            # was closed concurrently by teardown. Either way the frame was
            # not reliably delivered — the caller classifies conservatively.
            with self._lock:
                self._pending.pop(request_id, None)
            raise
        return pending

    def await_reply(self, pending: _PendingCall) -> Any:
        """Wait bounded for the exact reply; convert the outcome safely.

        A timeout resolves the call conservatively as an uncertain outcome
        and invalidates the attachment — an in-flight operation may still
        have taken effect, so further use requires an explicit reconnect.
        The timed-out entry is removed, so its late reply can never satisfy
        any other call (IDs are unique per process generation).

        For an enqueue call, the bounded admission evidence of the resolved
        failure (issue #564) is emitted as one searchable warning on this
        calling thread before backend failure normalization discards it —
        exactly once per call, never as delivery or refusal evidence, and
        never as authority for settlement, retry, or redispatch. Non-enqueue
        operations have no admission context, so their evidence is never
        emitted here: it flows through normalization into the shared
        workflow-failure handoff (issue #612) instead.
        """
        if not pending.event.wait(self._request_timeout):
            with self._lock:
                if pending.outcome is None:
                    if pending.method == "enqueue":
                        pending.outcome = (
                            False,
                            _Failure(kind="uncertain_outcome", admission_stage="bridge_timeout"),
                        )
                    else:
                        pending.outcome = (False, _UNCERTAIN_FAILURE)
                    self._pending.pop(pending.request_id, None)
                    pending.event.set()
            self.invalidate()
        settled = pending.outcome
        assert settled is not None  # set by the resolver or the timeout path above
        ok, outcome = settled
        if ok:
            return outcome
        if isinstance(outcome, _Failure):
            # Issue #612: only the enqueue admission seam emits the #564
            # warning and owns the diagnostic detail; non-enqueue evidence
            # stays owned by the shared handoff and is never emitted here.
            if (
                pending.method == "enqueue"
                and outcome.kind == "uncertain_outcome"
                and (outcome.admission_stage is not None or outcome.admission_reason is not None)
            ):
                emit_runtime_admission_uncertain(
                    stage=outcome.admission_stage,
                    reason=outcome.admission_reason,
                    elapsed_ms=(time.monotonic() - pending.started) * 1000.0,
                )
            raise _failure_to_error(outcome, method=pending.method)
        raise ClineBackendUncertainOutcomeError()

    def resolve(self, pending: _PendingCall, outcome: tuple[bool, Any]) -> None:
        """Resolve one pending call exactly once."""
        with self._lock:
            if pending.outcome is not None:
                return
            pending.outcome = outcome
            self._pending.pop(pending.request_id, None)
            pending.event.set()

    def fail_pending(self) -> None:
        """Resolve every outstanding call conservatively; idempotent.

        Outstanding enqueue calls record the observed local attachment-loss
        step (issue #564); other operations keep the plain uncertainty.
        """
        with self._lock:
            outstanding = list(self._pending.values())
            self._pending.clear()
        for pending in outstanding:
            if pending.outcome is None:
                if pending.method == "enqueue":
                    pending.outcome = (
                        False,
                        _Failure(kind="uncertain_outcome", admission_stage="bridge_lost"),
                    )
                else:
                    pending.outcome = (False, _UNCERTAIN_FAILURE)
                pending.event.set()

    def register_subscription(self, entry: _SubscriptionEntry) -> None:
        with self._lock:
            if self._closing.is_set():
                entry.active = False
                entry.lost.set()
            else:
                self._subscriptions[entry.subscription_id] = entry

    def remove_subscription(self, subscription_id: str) -> None:
        with self._lock:
            entry = self._subscriptions.pop(subscription_id, None)
        if entry is not None:
            entry.active = False

    def deactivate_subscriptions(self) -> None:
        with self._lock:
            # Prevent a registration racing teardown from escaping invalidation.
            self._closing.set()
            entries = list(self._subscriptions.values())
            self._subscriptions.clear()
        for entry in entries:
            entry.active = False
            entry.lost.set()

    def offer_event(
        self, entry: _SubscriptionEntry[Any], event: ClineSessionEvent | ClineHubEvent
    ) -> None:
        """Route one allowlisted event to its dispatcher; never block the reader.

        Mandatory operational evidence (run start/terminal envelopes and the
        qualifying usage signal) goes to the independent, ordered, non-dropping
        operational FIFO; every other allowlisted event goes to the bounded,
        best-effort presentation dispatcher, where a dropped event is lost
        telemetry, never authority. Unsupported event types were already
        dropped before queuing by the notification handlers; this routing
        drops defensively as well, so nothing unsupported can reach dispatch.
        """
        if isinstance(event, ClineHubEvent):
            route = _hub_event_route(event.kind)
        else:
            route = _session_event_route(event.kind, event.payload)
        if route is None:
            return
        target = self._operational_queue if route == _ROUTE_OPERATIONAL else self._dispatch_queue
        try:
            target.put_nowait((entry, event))
        except queue.Full:
            # Presentation overflow only: honest optional-telemetry loss that
            # never touches the operational stream. The operational FIFO is
            # unbounded, so its enqueue cannot overflow.
            entry.lost.set()

    def invalidate(self) -> None:
        """Conservative invalidation after the transport lost trust.

        Used after a request timeout or malformed wire output following
        dispatch: outstanding calls resolve conservatively as uncertain
        outcomes (never as known non-delivery), subscriptions are
        deactivated, and the child is torn down. This never implies any
        external session decision; further use requires an explicit
        ``connect`` on the backend.
        """
        self._backend._attachment_died(self)
        self.fail_pending()
        self.deactivate_subscriptions()
        self._closing.set()
        self.shutdown_child()

    def _reader_loop(self) -> None:
        """Consume stdout continuously so replies match out of order while
        notifications interleave. This is the sole stdout-reading path."""
        stdout = self.process.stdout
        assert stdout is not None  # guaranteed by _launch before the attachment exists
        try:
            while True:
                try:
                    line = stdout.readline(_MAX_FRAME_BYTES + 1)
                except (OSError, ValueError):
                    break
                if not line:
                    break  # EOF: the child exited (or closed its stream)
                if not line.endswith(b"\n"):
                    if len(line) > _MAX_FRAME_BYTES:
                        self.shutdown_child()  # oversized: corruption, not a frame
                    break  # final partial line at EOF — never a frame
                try:
                    frame_text = line[:-1].decode("utf-8")
                except UnicodeDecodeError:
                    self.shutdown_child()
                    break
                if frame_text.endswith("\r"):
                    frame_text = frame_text[:-1]
                if not self._handle_line(frame_text):
                    self.shutdown_child()
                    break
        finally:
            self._reader_finished()

    def _handle_line(self, frame_text: str) -> bool:
        """Parse and route one complete stdout line.

        Returns ``False`` when the stream can no longer be trusted
        (unparseable content), which invalidates the attachment
        conservatively. Unknown-but-well-delimited frames are discarded,
        never accepted as responses.
        """
        try:
            frame = json.loads(frame_text)
        except ValueError:
            return False
        if not isinstance(frame, dict) or frame.get("jsonrpc") != "2.0":
            return False  # corrupt wire output: the attachment cannot be trusted
        if "id" not in frame:
            self._handle_notification(frame)
            return True
        request_id = frame.get("id")
        if isinstance(request_id, bool) or not isinstance(request_id, str):
            return True  # uncorrelatable response-shaped frame: discarded
        pending = self._pending.get(request_id)
        if pending is None:
            return True  # late reply for a timed-out/abandoned call: satisfies nothing
        has_result = "result" in frame
        has_error = "error" in frame
        if has_result == has_error:
            # A matched response must carry exactly one of result or error;
            # anything else is malformed wire output after the operation may
            # have taken effect: the call stays an uncertain outcome and the
            # transport is invalidated. An enqueue call records the observed
            # local step (issue #564).
            self.resolve(
                pending, (False, _enqueue_local_failure(pending.method, "invalid_rpc_response"))
            )
            self.invalidate()
            return True
        if has_error:
            self.resolve(pending, (False, _classify_error(frame["error"], pending.method)))
            return True
        decoded = _decode_result(pending.method, frame["result"])
        if decoded is _INVALID_RESULT:
            # The reply violated the declared shape after the operation may
            # have taken effect: the call stays an uncertain outcome and the
            # transport is invalidated; further use requires a reconnect. An
            # enqueue call records the observed local step (issue #564).
            self.resolve(
                pending, (False, _enqueue_local_failure(pending.method, "invalid_rpc_result"))
            )
            self.invalidate()
            return True
        self.resolve(pending, (True, decoded))
        return True

    def _handle_notification(self, frame: dict[str, Any]) -> None:
        """Route one event notification to its exact subscription."""
        if frame.get("method") == "cline.event":
            self._handle_session_notification(frame.get("params"))
        elif frame.get("method") == "cline.hub_event":
            self._handle_hub_notification(frame.get("params"))

    def _handle_session_notification(self, params: Any) -> None:
        """Route one ``cline.event`` notification to its exact subscription."""
        if not isinstance(params, dict):
            return
        subscription_id = params.get("subscription_id")
        session_id = params.get("session_id")
        kind = params.get("kind")
        payload = params.get("payload")
        if not (
            isinstance(subscription_id, str)
            and subscription_id.strip()
            and isinstance(session_id, str)
            and session_id.strip()
            and isinstance(kind, str)
            and kind.strip()
            and isinstance(payload, dict)
        ):
            return
        # Strict allowlist gate (issue #590): unsupported session events —
        # including raw ``chunk`` deltas and unqualified nested agent events —
        # are dropped here, before any dispatch queuing.
        if _session_event_route(kind, payload) is None:
            return
        with self._lock:
            entry = self._subscriptions.get(subscription_id)
        if entry is not None and entry.active:
            self.offer_event(
                entry, ClineSessionEvent(session_id=session_id, kind=kind, payload=payload)
            )

    def _handle_hub_notification(self, params: Any) -> None:
        """Route one ``cline.hub_event`` notification to its exact
        subscription with the Hub envelope's own identity (issue #321)."""
        if not isinstance(params, dict):
            return
        subscription_id = params.get("subscription_id")
        session_id = params.get("session_id")
        kind = params.get("kind")
        sequence = params.get("sequence")
        payload = params.get("payload")
        if not (
            isinstance(subscription_id, str)
            and subscription_id.strip()
            and isinstance(kind, str)
            and kind.strip()
            and isinstance(payload, dict)
            and (session_id is None or (isinstance(session_id, str) and session_id.strip()))
            and (sequence is None or type(sequence) is int)
        ):
            return
        # Strict allowlist gate (issue #590): unsupported Hub event names are
        # dropped here, before any dispatch queuing.
        if _hub_event_route(kind) is None:
            return
        with self._lock:
            entry = self._subscriptions.get(subscription_id)
        if entry is not None and entry.active:
            self.offer_event(
                entry,
                ClineHubEvent(session_id=session_id, kind=kind, sequence=sequence, payload=payload),
            )

    def _dispatcher_loop(self) -> None:
        """The one small event-dispatch boundary: listener code never runs
        under transport locks, on the reader, or one thread per event."""
        while True:
            try:
                item = self._dispatch_queue.get(timeout=0.1)
            except queue.Empty:
                if self._closing.is_set():
                    break
                continue
            if item is None or self._closing.is_set():
                break
            entry, event = item
            if not entry.active:
                continue
            try:
                entry.listener(event)
            except BaseException:
                # Listener failures are contained at this boundary: they must
                # never destroy the dispatcher, stall an independent RPC, or
                # leak event contents into errors or logs.
                continue

    def _operational_dispatcher_loop(self) -> None:
        """The mandatory-evidence dispatch boundary (issue #590): ordered,
        non-dropping delivery of operational events from its own FIFO.

        Mandatory operational evidence — run start/terminal envelopes and the
        qualifying usage signal — is delivered in order with no drop-on-full
        bound, and presentation interest, slow callbacks, or presentation
        overflow can never cause an operational event to be discarded. A
        failed operational delivery is reported through the existing safe
        observation diagnostics and the subscription's loss signal — never
        silently contained like a presentation listener failure, and never
        turned into a synthetic outcome. Listener code still never runs under
        transport locks, on the reader, or one thread per event.
        """
        while True:
            try:
                item = self._operational_queue.get(timeout=0.1)
            except queue.Empty:
                if self._closing.is_set():
                    break
                continue
            if item is None or self._closing.is_set():
                break
            entry, event = item
            if not entry.active:
                continue
            try:
                entry.listener(event)
            except BaseException as error:
                _report_operational_dispatch_failure(error)
                entry.lost.set()
                continue

    def unsubscribe(self, subscription_id: str) -> None:
        """Deactivate the local registration, then best-effort wire-only
        unsubscribe; failures are contained.

        The local registration is removed synchronously first, so events
        already queued for dispatch can no longer reach the listener even if
        the wire unsubscribe is slow or fails; the wire unsubscribe is
        idempotent on the bridge side and stops only its own handle.
        """
        self.remove_subscription(subscription_id)
        if self._finalized or self.process.poll() is not None:
            return
        with application_span(_TRACER_SCOPE, _UNSUBSCRIBE_SPAN_NAME) as span:
            annotate_span(span, operation=_UNSUBSCRIBE_SPAN_NAME)
            try:
                pending = self.dispatch("unsubscribe", {"subscription_id": subscription_id})
                self.await_reply(pending)
            except (ClineSdkBackendError, OSError, ValueError):
                return  # contained: wire-only, idempotent, never a session decision

    def shutdown_child(self) -> None:
        """Bounded child teardown: graceful stdin close, then terminate/kill.

        Never sends any protocol operation: bridge teardown implies neither
        external-session ``stop``, ``abort``, nor ``delete``.
        """
        with self._child_lock:
            if self._child_shutdown:
                return
            self._child_shutdown = True
        stdin = self.process.stdin
        try:
            if stdin is not None and not stdin.closed:
                stdin.close()
        except (OSError, ValueError):
            pass
        with suppress(subprocess.TimeoutExpired):
            self.process.wait(timeout=self._teardown_grace)
        if self.process.poll() is None:
            self.process.terminate()
            with suppress(subprocess.TimeoutExpired):
                self.process.wait(timeout=self._teardown_grace)
            if self.process.poll() is None:
                self.process.kill()
                with suppress(subprocess.TimeoutExpired):
                    self.process.wait(timeout=self._teardown_grace)

    def _reader_finished(self) -> None:
        """Reader exit path (EOF or corruption): invalidate conservatively."""
        with suppress(subprocess.TimeoutExpired):
            self.process.wait(timeout=_REAP_WAIT_SECONDS)
        self._backend._attachment_died(self)
        self.fail_pending()
        self.deactivate_subscriptions()
        self._closing.set()
        self._close_handles()

    def finalize(self, *, join_reader: bool) -> None:
        """Idempotent bounded teardown of the whole attachment."""
        with self._finalization_lock:
            if self._finalized:
                return
            self._finalized = True
        self.shutdown_child()
        self._closing.set()
        if join_reader:
            self._reader.join(_REAP_WAIT_SECONDS + 3 * self._teardown_grace + 1.0)
        self.fail_pending()
        self.deactivate_subscriptions()
        self._dispatcher.join(_DISPATCH_JOIN_SECONDS)
        self._operational_dispatcher.join(_DISPATCH_JOIN_SECONDS)
        self._close_handles()
        self._backend._attachment_died(self)

    def _close_handles(self) -> None:
        for handle in (self.process.stdin, self.process.stdout):
            try:
                if handle is not None and not handle.closed:
                    handle.close()
            except (OSError, ValueError):
                pass


class ClineBridgeProcessBackend:
    """Concrete bridge-process implementation of the D2 ``ClineSdkBackend``.

    Lazily launches and owns one long-lived local Node child running D3's
    built stdio entrypoint, speaks D3's fixed newline-delimited JSON-RPC 2.0
    wire contract, and exposes the exact D2 operation surface with the
    declared typed results and sanitized backend errors. It is a replaceable
    language shim: application code depends only on ``ClineSdkBackend``, and
    a future native Python backend can replace this class without changes
    above that seam.

    The launch command and child environment are injectable for tests
    (``command`` / ``child_env``); the deterministic default launches the
    supported Node executable with this repository's built
    ``packages/cline-sdk-bridge/dist/cli.js`` through a direct argument
    vector (no shell). Request waits and teardown grace are bounded and
    constructor-configurable.
    """

    def __init__(
        self,
        *,
        command: Sequence[str] | None = None,
        child_env: Mapping[str, str] | None = None,
        request_timeout_seconds: float = _DEFAULT_REQUEST_TIMEOUT_SECONDS,
        teardown_grace_seconds: float = _DEFAULT_TEARDOWN_GRACE_SECONDS,
    ) -> None:
        if request_timeout_seconds <= 0:
            raise ValueError("request_timeout_seconds must be positive")
        if teardown_grace_seconds <= 0:
            raise ValueError("teardown_grace_seconds must be positive")
        if command is not None and (
            not command or any(not isinstance(part, str) or not part for part in command)
        ):
            raise ValueError("command must be a non-empty sequence of non-empty strings")
        self._command_override = tuple(command) if command is not None else None
        self._child_env = dict(child_env) if child_env is not None else None
        self._request_timeout = float(request_timeout_seconds)
        self._teardown_grace = float(teardown_grace_seconds)
        self._lifecycle_lock = threading.RLock()
        self._state_lock = threading.Lock()
        self._current: _BridgeAttachment | None = None
        self._attached = False
        self._generation = 0

    def connect(self, remote: ClineRemoteConfig) -> None:
        """Establish/re-establish the client attachment through the bridge.

        Lazily launches the child, then issues D3's ``connect`` RPC with the
        supplied current remote inputs unchanged. Any prior attachment is
        torn down first (replacement); ordinary operations before a
        successful attachment fail cleanly. A missing Node runtime or built
        entrypoint is a safe pre-dispatch failure, never session loss.
        """
        with application_span(_TRACER_SCOPE, _CONNECT_SPAN_NAME) as span:
            annotate_span(span, operation=_CONNECT_SPAN_NAME)
            with self._lifecycle_lock:
                with self._state_lock:
                    previous = self._current
                    self._current = None
                    self._attached = False
                    self._generation += 1
                    generation = self._generation
                if previous is not None:
                    previous.finalize(join_reader=True)
                command = self._resolve_launch_command()
                process = self._launch(command)
                attachment = _BridgeAttachment(
                    generation, process, self, self._request_timeout, self._teardown_grace
                )
                with self._state_lock:
                    self._current = attachment
                try:
                    self._rpc(attachment, "connect", _remote_params(remote))
                except BaseException:
                    attachment.finalize(join_reader=True)
                    raise
                with self._state_lock:
                    if self._current is attachment:
                        self._attached = True

    def _resolve_launch_command(self) -> list[str]:
        if self._command_override is not None:
            return list(self._command_override)
        node = os.environ.get(_NODE_OVERRIDE_ENV) or "node"
        entrypoint = os.environ.get(_ENTRYPOINT_OVERRIDE_ENV) or str(_default_entrypoint_path())
        if shutil.which(node) is None:
            raise ClineRemoteAttachmentUnavailableError()
        if not Path(entrypoint).is_file():
            raise ClineRemoteAttachmentUnavailableError()
        return [node, entrypoint]

    def _launch(self, command: Sequence[str]) -> subprocess.Popen[bytes]:
        child_env = self._child_env
        environment: dict[str, str] | None = None
        if child_env:
            environment = dict(os.environ)
            environment.update(child_env)
        process: subprocess.Popen[bytes] | None = None
        try:
            process = subprocess.Popen(
                list(command),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env=environment,
            )
        except OSError:
            process = None
        if process is None:
            # Raised after the failing handler exits: no native chaining.
            raise ClineRemoteAttachmentUnavailableError()
        if process.stdin is None or process.stdout is None:  # pragma: no cover - PIPE guarantees
            process.kill()
            raise ClineRemoteAttachmentUnavailableError()
        return process

    def _require_attached(self) -> _BridgeAttachment:
        with self._state_lock:
            if self._attached and self._current is not None:
                return self._current
        raise ClineBridgeProtocolError(_NOT_ATTACHED_REASON)

    def _rpc(self, attachment: _BridgeAttachment, method: str, params: JsonObject) -> Any:
        """Dispatch one request on the attachment and await its typed reply.

        Unserializable caller inputs fail before dispatch (known, sanitized
        ``ValueError``); a broken pipe after registration resolves
        conservatively as an uncertain outcome and invalidates the
        attachment.
        """
        started = time.monotonic()
        try:
            pending = attachment.dispatch(method, params)
        except _RequestSerializationError:
            serialization_failed: Exception | None = ValueError(
                "the bridge request parameters could not be serialized to the wire format"
            )
        except (OSError, ValueError):
            self._attachment_died(attachment)
            if method == "enqueue":
                # The frame was not reliably delivered: the observed local
                # step is the write failure (issue #564). One bounded warning
                # on this calling thread; never delivery or refusal evidence.
                # The constructed backend error carries exactly the evidence
                # this branch observed and emitted, with the admission seam's
                # ownership (issue #612).
                emit_runtime_admission_uncertain(
                    stage="bridge_write_failed",
                    reason=None,
                    elapsed_ms=(time.monotonic() - started) * 1000.0,
                )
                serialization_failed = ClineBackendUncertainOutcomeError(
                    admission_stage="bridge_write_failed",
                    diagnostic_owner="runtime_admission_warning",
                )
            else:
                serialization_failed = ClineBackendUncertainOutcomeError()
        else:
            serialization_failed = None
        if serialization_failed is not None:
            # Raised after the failing handler exits: __cause__ and
            # __context__ stay empty, so no native error text can be chained
            # into the sanitized backend error.
            raise serialization_failed
        assert pending is not None  # the failure branches above returned instead
        return attachment.await_reply(pending)

    def _attachment_died(self, attachment: _BridgeAttachment) -> None:
        with self._state_lock:
            if self._current is attachment:
                self._current = None
                self._attached = False

    def start(self, request: ClineStartRequest) -> ClineStartResult:
        """Allocate/bind one fresh external session; allocation, not readiness."""
        with application_span(_TRACER_SCOPE, _START_SPAN_NAME) as span:
            annotate_span(span, operation=_START_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "start", _start_params(request))
            assert isinstance(outcome, ClineStartResult)  # reader-validated invariant
            return outcome

    def resume_session(self, request: ClineResumeRequest) -> ClineResumeResult:
        """Restore the exact existing session through the native Hub resume.

        One consequential Hub command (issue #408) with Hub-side saved
        loading — never a transcript upload and never a resend; the verified
        exact restored identity is the only success value."""
        with application_span(_TRACER_SCOPE, _RESUME_SPAN_NAME) as span:
            annotate_span(span, operation=_RESUME_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "resume", _resume_params(request))
            assert isinstance(outcome, ClineResumeResult)  # reader-validated invariant
            return outcome

    def send(self, session_id: str, prompt: str) -> JsonObject | None:
        """Send the prompt verbatim to the exact supplied session ID."""
        with application_span(_TRACER_SCOPE, _SEND_SPAN_NAME) as span:
            annotate_span(span, operation=_SEND_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "send", {"session_id": session_id, "prompt": prompt})
            assert outcome is None or isinstance(outcome, dict)  # reader-validated invariant
            return outcome

    def enqueue(self, session_id: str, prompt: str) -> ClineRunAdmission:
        """Admit one nonblocking Hub-native run on the exact session ID.

        Admission, not execution: the verified acknowledgement is transport
        evidence for later exact correlation, never a workflow decision, and
        an uncertain outcome never authorizes a resend."""
        with application_span(_TRACER_SCOPE, _ENQUEUE_SPAN_NAME) as span:
            annotate_span(span, operation=_ENQUEUE_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "enqueue", {"session_id": session_id, "prompt": prompt})
            assert isinstance(outcome, ClineRunAdmission)  # reader-validated invariant
            return outcome

    def stop(self, session_id: str) -> None:
        """Release the runtime incarnation for native-resume reconstruction."""
        with application_span(_TRACER_SCOPE, _STOP_SPAN_NAME) as span:
            annotate_span(span, operation=_STOP_SPAN_NAME)
            attachment = self._require_attached()
            self._rpc(attachment, "stop", {"session_id": session_id})

    def abort(self, session_id: str, reason: str | None = None) -> None:
        """Interrupt active work on the exact supplied session."""
        with application_span(_TRACER_SCOPE, _ABORT_SPAN_NAME) as span:
            annotate_span(span, operation=_ABORT_SPAN_NAME)
            attachment = self._require_attached()
            params: JsonObject = {"session_id": session_id}
            if reason is not None:
                params["reason"] = reason
            self._rpc(attachment, "abort", params)

    def get(self, session_id: str) -> JsonObject | None:
        """Read the session's public record/status observation, or None."""
        with application_span(_TRACER_SCOPE, _GET_SPAN_NAME) as span:
            annotate_span(span, operation=_GET_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "get", {"session_id": session_id})
            assert outcome is None or isinstance(outcome, dict)  # reader-validated invariant
            return outcome

    def read_messages(self, session_id: str) -> list[JsonObject]:
        """Read the session's raw public message array, losslessly."""
        with application_span(_TRACER_SCOPE, _READ_MESSAGES_SPAN_NAME) as span:
            annotate_span(span, operation=_READ_MESSAGES_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "read_messages", {"session_id": session_id})
            assert isinstance(outcome, list)  # reader-validated invariant
            return outcome

    def list_history(self) -> list[JsonObject]:
        """List the attachment's public session-history observations."""
        with application_span(_TRACER_SCOPE, _LIST_HISTORY_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_HISTORY_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "list_history", {})
            assert isinstance(outcome, list)  # reader-validated invariant
            return outcome

    def list_runs(self, session_id: str | None) -> list[JsonObject]:
        """Observe the attachment's status-only Hub run records, opaque and
        uninterpreted; an absent or malformed observation fails as an
        uncertain outcome instead of an empty-list "no runs" evidence."""
        with application_span(_TRACER_SCOPE, _LIST_RUNS_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_RUNS_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "list_runs", {"session_id": session_id})
            assert isinstance(outcome, list)  # reader-validated invariant
            return outcome

    def get_accumulated_usage(self, session_id: str) -> JsonObject | None:
        """Read the session's accumulated usage observation, or None."""
        with application_span(_TRACER_SCOPE, _GET_ACCUMULATED_USAGE_SPAN_NAME) as span:
            annotate_span(span, operation=_GET_ACCUMULATED_USAGE_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "get_accumulated_usage", {"session_id": session_id})
            assert outcome is None or isinstance(outcome, dict)  # reader-validated invariant
            return outcome

    def list_providers(self) -> list[ClineProvider]:
        """Read the attachment's projected provider discovery catalog.

        Session-independent, pure observational: the bridge has already
        projected the pinned public reply to the allowlisted facts, and a
        malformed projection fails as a backend error instead of an empty
        list."""
        with application_span(_TRACER_SCOPE, _LIST_PROVIDERS_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_PROVIDERS_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "list_providers", {})
            assert isinstance(outcome, list)  # reader-validated invariant
            return _project_providers(outcome)

    def list_provider_models(self, provider_id: str) -> list[ClineProviderModel]:
        """Read one addressed provider's projected model discovery catalog.

        The exact supplied opaque provider ID is forwarded verbatim and only
        that provider is fetched; the bridge has already validated the
        reply's own provider identity against the request. A malformed
        projection fails as a backend error instead of an empty list."""
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ValueError("provider_id must be a non-empty string")
        with application_span(_TRACER_SCOPE, _LIST_PROVIDER_MODELS_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_PROVIDER_MODELS_SPAN_NAME)
            attachment = self._require_attached()
            outcome = self._rpc(attachment, "list_provider_models", {"provider_id": provider_id})
            assert isinstance(outcome, list)  # reader-validated invariant
            return _project_provider_models(outcome)

    def subscribe(
        self,
        session_id: str | None,
        listener: Callable[[ClineSessionEvent], None],
    ) -> Subscription:
        """Subscribe to session-scoped (or unfiltered) forwarded events.

        Returns the D2 ``Subscription`` handle whose idempotent
        ``unsubscribe`` issues D3's wire-only ``unsubscribe``. Old handles
        never resurrect onto a replaced attachment; fresh explicit
        subscription is required after reconnection.
        """
        with application_span(_TRACER_SCOPE, _SUBSCRIBE_SPAN_NAME) as span:
            annotate_span(span, operation=_SUBSCRIBE_SPAN_NAME)
            attachment = self._require_attached()
            subscription_id = self._rpc(attachment, "subscribe", {"session_id": session_id})
            assert isinstance(subscription_id, str)  # reader-validated invariant
            entry: _SubscriptionEntry[ClineSessionEvent] = _SubscriptionEntry(
                subscription_id, session_id, listener
            )
            attachment.register_subscription(entry)
            return Subscription(
                cancel=lambda: attachment.unsubscribe(subscription_id),
                loss_state=entry.lost.is_set,
            )

    def subscribe_hub(
        self,
        session_id: str | None,
        listener: Callable[[ClineHubEvent], None],
    ) -> Subscription:
        """Subscribe to Hub event envelopes — session-scoped or unfiltered.

        Returns the D2 ``Subscription`` handle whose idempotent
        ``unsubscribe`` issues D3's wire-only ``unsubscribe``. Old handles
        never resurrect onto a replaced attachment; fresh explicit
        subscription is required after reconnection."""
        with application_span(_TRACER_SCOPE, _SUBSCRIBE_HUB_SPAN_NAME) as span:
            annotate_span(span, operation=_SUBSCRIBE_HUB_SPAN_NAME)
            attachment = self._require_attached()
            subscription_id = self._rpc(attachment, "subscribe_hub", {"session_id": session_id})
            assert isinstance(subscription_id, str)  # reader-validated invariant
            entry: _SubscriptionEntry[ClineHubEvent] = _SubscriptionEntry(
                subscription_id, session_id, listener
            )
            attachment.register_subscription(entry)
            return Subscription(
                cancel=lambda: attachment.unsubscribe(subscription_id),
                loss_state=entry.lost.is_set,
            )

    def dispose(self) -> None:
        """Release only local attachment/process resources; idempotent.

        Bounded graceful stdin-close/exit with terminate/kill fallback;
        pending callers are unblocked. Never deletes or replaces an external
        session and never implicitly issues Cline ``stop``/``abort``.
        """
        with application_span(_TRACER_SCOPE, _DISPOSE_SPAN_NAME) as span:
            annotate_span(span, operation=_DISPOSE_SPAN_NAME)
            with self._lifecycle_lock:
                with self._state_lock:
                    current = self._current
                    self._current = None
                    self._attached = False
                if current is not None:
                    current.finalize(join_reader=True)
