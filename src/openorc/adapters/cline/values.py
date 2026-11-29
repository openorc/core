"""JSON-compatible value types of the Cline SDK backend contract (issue #71).

``ClineSdkBackend`` (:mod:`openorc.adapters.cline.contract`) is the
language-neutral seam between the future Python Cline adapter (#74) and
whatever executes the qualified v1 ``@cline/sdk`` / ``ClineCore`` remote
operations — initially the Node JSON-RPC bridge (#72/#73), later possibly a
native Python SDK. Everything that crosses the eventual stdio bridge is a
JSON-compatible Python value: no SDK object references, JS classes, Node
handles, Python process objects, or provider-specific error instances appear
in the public backend API.

Inputs OpenOrc actually controls — the complete v1 construction bundle and
the remote attachment inputs — are narrow typed fields. SDK-native
observations and results whose exact nested contents D5/D6 must interpret
without loss stay opaque as :class:`JsonObject` values: forwarded verbatim,
never interpreted, projected, summarized, or re-shaped here.

Sensitive handling: the remote attachment auth token, the prompt/role-Markdown
and transcript-carrying start-request fields, the SDK-native start result,
and SDK-native event payloads are excluded from ``repr`` and never allowed
into errors, logging, events, or call diagnostics. Representations carry
only safe configuration identity while full values stay intact for lossless
transport. The token is supplied by the caller — Cloud resolves/reissues
managed-Hub attach credentials and owns host/tunnel lifecycle; this
boundary only transports the current inputs.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

__all__ = [
    "ClineConstructionMode",
    "ClineHubEvent",
    "ClineRemoteConfig",
    "ClineResumeRequest",
    "ClineResumeResult",
    "ClineRunAdmission",
    "ClineSessionEvent",
    "ClineStartRequest",
    "ClineStartResult",
    "JsonObject",
    "Subscription",
]

type JsonObject = dict[str, Any]


class ClineConstructionMode(StrEnum):
    """The effective construction mode of a v1 session.

    Restricted to the two modes the pinned baseline demonstrates for v1
    construction. This is the ``config.mode`` construction input,
    deliberately distinct from any SDK top-level session-source ``mode`` or
    a per-turn mode tag.
    """

    PLAN = "plan"
    ACT = "act"


def _require_non_empty_string(owner: str, name: str, value: object) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{owner}.{name} must be a non-empty string")


def _require_json_object(owner: str, name: str, value: object) -> None:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{owner}.{name} must be None or a JSON object")


@dataclass(frozen=True)
class ClineRemoteConfig:
    """Explicit public remote-client inputs for one backend attachment.

    ``connect`` establishes or re-establishes the backend's client
    attachment to the already-running remote Cline Hub described here. Only
    required explicit public remote-client inputs are carried:

    - ``endpoint`` — the remote Hub endpoint;
    - ``auth_token`` — the current attach token when the remote requires
      one. Sensitive: excluded from ``repr`` and never allowed into errors,
      logging, events, or call diagnostics. Cloud — not this backend —
      resolves or reissues current managed-Hub attach credentials and owns
      host/tunnel lifecycle;
    - ``client_identity`` — the attaching client's explicit identity;
    - ``remote_options`` — opaque JSON object of demonstrated remote
      working-context options, forwarded verbatim and never interpreted
      here. Excluded from ``repr`` because its SDK-native contents may be
      sensitive.
    """

    endpoint: str
    client_identity: str
    auth_token: str | None = None
    remote_options: JsonObject | None = None

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineRemoteConfig", "endpoint", self.endpoint)
        _require_non_empty_string("ClineRemoteConfig", "client_identity", self.client_identity)
        if self.auth_token is not None and (
            not isinstance(self.auth_token, str) or not self.auth_token
        ):
            raise ValueError("ClineRemoteConfig.auth_token must be None or a non-empty string")
        if self.remote_options is not None:
            _require_json_object("ClineRemoteConfig", "remote_options", self.remote_options)

    def __repr__(self) -> str:
        return (
            f"ClineRemoteConfig(endpoint={self.endpoint!r}, "
            f"client_identity={self.client_identity!r}, auth_token=<redacted>, "
            f"remote_options=<"
            f"{'set' if self.remote_options is not None else 'absent'}>)"
        )


@dataclass(frozen=True)
class ClineStartRequest:
    """The complete v1 fresh-construction bundle, forwarded unchanged.

    Supplied by the adapter layer (D5a) and transported verbatim; the
    backend neither authors nor defaults any field:

    - ``provider_id``/``model_id`` — opaque identifiers OpenOrc selects;
    - ``mode`` — the effective construction mode (plan or act only); this
      is ``config.mode``, deliberately distinct from the SDK top-level
      session-source ``mode`` or a per-turn mode tag;
    - ``rules`` — role Markdown, and ``system_prompt`` — always explicitly
      present (the adapter supplies the required empty string);
    - ``cwd``/``workspace_root`` — the per-role working context;
    - ``enable_tools``/``interactive`` — the v1 construction booleans;
    - ``tool_policies`` — the full per-session tool-policy JSON object.

    Fresh construction only: same-ID reconstruction is the native
    ``resume`` operation (:class:`ClineResumeRequest`, issue #408) — never
    a same-ID re-start carrying a transcript. Nothing else is synthesized
    here: no ``enableSpawnAgent``/``enableAgentTeams``, provider catalog,
    provider credentials, native tools/executors, approval callbacks,
    session prompt overrides, session history snapshots, or generic SDK
    configuration bags.

    The representation withholds ``rules`` and ``system_prompt``: prompt
    content never enters ``repr``, assertion-failure text, or telemetry,
    while the values themselves stay intact for lossless transport.
    """

    provider_id: str
    model_id: str
    mode: ClineConstructionMode
    rules: str
    system_prompt: str
    cwd: str
    workspace_root: str
    enable_tools: bool
    interactive: bool
    tool_policies: JsonObject

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineStartRequest", "provider_id", self.provider_id)
        _require_non_empty_string("ClineStartRequest", "model_id", self.model_id)
        if not isinstance(self.mode, ClineConstructionMode):
            raise ValueError("ClineStartRequest.mode must be a ClineConstructionMode (plan or act)")
        if not isinstance(self.rules, str):
            raise ValueError("ClineStartRequest.rules must be a string")
        if not isinstance(self.system_prompt, str):
            raise ValueError(
                "ClineStartRequest.system_prompt must be a string and is always "
                "explicitly present (the adapter supplies the required empty string)"
            )
        _require_non_empty_string("ClineStartRequest", "cwd", self.cwd)
        _require_non_empty_string("ClineStartRequest", "workspace_root", self.workspace_root)
        if not isinstance(self.enable_tools, bool) or not isinstance(self.interactive, bool):
            raise ValueError("ClineStartRequest.enable_tools and .interactive must be booleans")
        _require_json_object("ClineStartRequest", "tool_policies", self.tool_policies)

    def __repr__(self) -> str:
        return (
            f"ClineStartRequest(provider_id={self.provider_id!r}, "
            f"model_id={self.model_id!r}, mode={self.mode!r}, "
            f"rules=<withheld>, system_prompt=<withheld>, "
            f"cwd={self.cwd!r}, workspace_root={self.workspace_root!r}, "
            f"enable_tools={self.enable_tools!r}, interactive={self.interactive!r}, "
            f"tool_policies={self.tool_policies!r})"
        )


@dataclass(frozen=True)
class ClineResumeRequest:
    """The complete v1 construction bundle for the exact existing session.

    The native same-ID reconstruction input (issue #408): the addressed
    external session is restored by the Hub's public native
    ``session.resume`` command, which loads the session's own saved history
    Hub-side — no transcript is ever read into the request or uploaded.
    Every field is the caller-authorized current construction input,
    forwarded verbatim; the backend neither authors nor defaults any field:

    - ``session_id`` — the exact external session ID to restore; required;
    - ``provider_id``/``model_id`` — the current authorized role pair;
    - ``mode`` — the caller-authorized target construction mode;
    - ``rules`` — role Markdown, and ``system_prompt`` — always explicitly
      present (the adapter supplies the required empty string);
    - ``cwd``/``workspace_root`` — the phase-selected working context;
    - ``enable_tools``/``interactive`` — the v1 construction booleans;
    - ``tool_policies`` — the full per-session tool-policy JSON object.

    Nothing else is synthesized here: no ``enableSpawnAgent``/
    ``enableAgentTeams``, provider catalog, provider credentials, native
    tools/executors, approval callbacks, or generic SDK configuration bags.

    The representation withholds ``rules`` and ``system_prompt``: prompt
    content never enters ``repr``, assertion-failure text, or telemetry,
    while the values themselves stay intact for lossless transport.
    """

    session_id: str
    provider_id: str
    model_id: str
    mode: ClineConstructionMode
    rules: str
    system_prompt: str
    cwd: str
    workspace_root: str
    enable_tools: bool
    interactive: bool
    tool_policies: JsonObject

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineResumeRequest", "session_id", self.session_id)
        _require_non_empty_string("ClineResumeRequest", "provider_id", self.provider_id)
        _require_non_empty_string("ClineResumeRequest", "model_id", self.model_id)
        if not isinstance(self.mode, ClineConstructionMode):
            raise ValueError(
                "ClineResumeRequest.mode must be a ClineConstructionMode (plan or act)"
            )
        if not isinstance(self.rules, str):
            raise ValueError("ClineResumeRequest.rules must be a string")
        if not isinstance(self.system_prompt, str):
            raise ValueError(
                "ClineResumeRequest.system_prompt must be a string and is always "
                "explicitly present (the adapter supplies the required empty string)"
            )
        _require_non_empty_string("ClineResumeRequest", "cwd", self.cwd)
        _require_non_empty_string("ClineResumeRequest", "workspace_root", self.workspace_root)
        if not isinstance(self.enable_tools, bool) or not isinstance(self.interactive, bool):
            raise ValueError("ClineResumeRequest.enable_tools and .interactive must be booleans")
        _require_json_object("ClineResumeRequest", "tool_policies", self.tool_policies)

    def __repr__(self) -> str:
        return (
            f"ClineResumeRequest(session_id={self.session_id!r}, "
            f"provider_id={self.provider_id!r}, model_id={self.model_id!r}, "
            f"mode={self.mode!r}, rules=<withheld>, system_prompt=<withheld>, "
            f"cwd={self.cwd!r}, workspace_root={self.workspace_root!r}, "
            f"enable_tools={self.enable_tools!r}, interactive={self.interactive!r}, "
            f"tool_policies={self.tool_policies!r})"
        )


@dataclass(frozen=True)
class ClineResumeResult:
    """The verified exact session identity of the restored incarnation.

    ``session_id`` is the identity the native resume reply carried and the
    bridge verified against the requested exact ID; it is the only success
    value of a reconstruction. The reply is transport evidence that the
    Hub-side saved-history loading succeeded — never OpenOrc workflow
    authority — and the restored incarnation's conversation, usage, and
    mode behavior are established by qualification and reconciliation, not
    by this value.
    """

    session_id: str

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineResumeResult", "session_id", self.session_id)

    def __repr__(self) -> str:
        return f"ClineResumeResult(session_id={self.session_id!r})"


@dataclass(frozen=True)
class ClineStartResult:
    """The SDK's allocation outcome for one ``start`` call.

    ``session_id`` is the exact opaque external session identifier the
    backend observed; same-ID reconstruction must keep it exactly. Backend
    ``start`` is allocation only, never OpenOrc readiness: ``session_ready``
    is not validated, the optional SDK ``result`` is not assumed to have
    executed an initial turn, and no ``AgentSessionCreated`` is produced.
    ``result`` is the optional SDK-native plain-JSON result object — or None
    for the SDK's legitimate undefined response — kept opaque. The
    representation withholds ``result``: SDK-native response content never
    enters ``repr``, assertion-failure text, or telemetry.
    """

    session_id: str
    result: JsonObject | None = None

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineStartResult", "session_id", self.session_id)
        if self.result is not None:
            _require_json_object("ClineStartResult", "result", self.result)

    def __repr__(self) -> str:
        return (
            f"ClineStartResult(session_id={self.session_id!r}, "
            f"result=<{'present' if self.result is not None else 'absent'}>)"
        )


@dataclass(frozen=True)
class ClineRunAdmission:
    """The verified Hub admission acknowledgement for one enqueued run.

    ``run_id`` is the exact opaque external run identifier the Hub
    acknowledged, ``accepted_at`` its admission timestamp, and
    ``queue_position`` the acknowledged queue position. This is transport
    evidence for later exact correlation — never a workflow decision, never
    proof of execution, formal-result delivery, or success — and it is
    deliberately distinct from a ``send`` outcome: Hub admission is decoupled
    from execution, and accepted failed runs may emit no terminal event at
    all.

    All three fields are safe machine values carrying no prompt or
    transcript content, so the representation carries them in full.
    """

    run_id: str
    accepted_at: int
    queue_position: int

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineRunAdmission", "run_id", self.run_id)
        if type(self.accepted_at) is not int:
            raise ValueError("ClineRunAdmission.accepted_at must be an integer")
        if type(self.queue_position) is not int or self.queue_position < 0:
            raise ValueError("ClineRunAdmission.queue_position must be a non-negative integer")


@dataclass(frozen=True)
class ClineSessionEvent:
    """One forwarded ``CoreSessionEvent`` observation, retained verbatim.

    ``session_id`` is the event's own session identifier, ``kind`` its safe
    machine event kind, and ``payload`` the opaque JSON event payload. The
    payload is forwarded without interpretation — lifecycle, usage
    continuity, and workflow state are never derived here — and is excluded
    from ``repr`` because its SDK-native contents may be sensitive.
    """

    session_id: str
    kind: str
    payload: JsonObject

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineSessionEvent", "session_id", self.session_id)
        _require_non_empty_string("ClineSessionEvent", "kind", self.kind)
        _require_json_object("ClineSessionEvent", "payload", self.payload)

    def __repr__(self) -> str:
        return (
            f"ClineSessionEvent(session_id={self.session_id!r}, "
            f"kind={self.kind!r}, payload=<withheld>)"
        )


@dataclass(frozen=True)
class ClineHubEvent:
    """One forwarded Hub event envelope observation, retained verbatim.

    Every field is the Hub envelope's own value, forwarded without
    interpretation: ``session_id`` is the envelope's own session identifier
    (None when the envelope carried none — never derived from payload
    contents), ``kind`` its event name, ``sequence`` its durable-log sequence
    when the Hub provided one, and ``payload`` the opaque JSON event payload.
    Terminal run events carry neither run nor request identity, and identity
    is never synthesized here. The payload is excluded from ``repr`` because
    its SDK-native contents may be sensitive.
    """

    session_id: str | None
    kind: str
    sequence: int | None
    payload: JsonObject

    def __post_init__(self) -> None:
        if self.session_id is not None:
            _require_non_empty_string("ClineHubEvent", "session_id", self.session_id)
        _require_non_empty_string("ClineHubEvent", "kind", self.kind)
        if self.sequence is not None and type(self.sequence) is not int:
            raise ValueError("ClineHubEvent.sequence must be None or an integer")
        _require_json_object("ClineHubEvent", "payload", self.payload)

    def __repr__(self) -> str:
        return (
            f"ClineHubEvent(session_id={self.session_id!r}, "
            f"kind={self.kind!r}, sequence={self.sequence!r}, payload=<withheld>)"
        )


class Subscription:
    """Handle for one explicit event subscription.

    Returned by ``ClineSdkBackend.subscribe``; ``unsubscribe`` is explicit
    and idempotent. Subscriptions are an event-forwarding contract, not a
    durable replay guarantee: on the pinned baseline a fresh client did not
    replay an already-running turn's missed mid-flight stream, and nothing
    here promises otherwise.
    """

    __slots__ = ("_active", "_cancel", "_loss_state")

    def __init__(
        self, cancel: Callable[[], None], *, loss_state: Callable[[], bool] | None = None
    ) -> None:
        self._cancel = cancel
        self._active = True
        self._loss_state = loss_state

    def unsubscribe(self) -> None:
        """Stop event delivery for this subscription; safe to call again."""
        if self._active:
            self._active = False
            self._cancel()

    @property
    def active(self) -> bool:
        """Whether delivery is still active for this subscription."""
        return self._active

    @property
    def lost(self) -> bool:
        """Known local delivery loss; false does not establish healthy delivery."""
        return self._loss_state is not None and self._loss_state()
