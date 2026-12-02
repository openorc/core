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

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from openorc.adapters.cline.runtime_config import REASONING_EFFORT_LEVELS

__all__ = [
    "ClineConstructionMode",
    "ClineHubEvent",
    "ClineProvider",
    "ClineProviderModel",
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


def _require_construction_paths(owner: str, cwd: object, workspace_root: object) -> None:
    """Validate the paired construction working-context fields.

    Both fields are supplied together verbatim as one working context, or
    both are ``None`` together as the intentional native-workspace
    selection (issue #455): Cline selects the Reviewer session's neutral
    runtime-side chat working context when the construction payload omits
    both fields. Any other combination — exactly one supplied, or a
    present-but-empty/whitespace value — is a program error, never a
    substituted or guessed path.
    """
    if cwd is None and workspace_root is None:
        return
    if cwd is None or workspace_root is None:
        raise ValueError(f"{owner}.cwd and .workspace_root must both be supplied or both be None")
    _require_non_empty_string(owner, "cwd", cwd)
    _require_non_empty_string(owner, "workspace_root", workspace_root)


def _require_reasoning_effort(owner: str, value: object) -> None:
    """Validate the optional neutral reasoning-effort preference (issue #435)."""
    if value is None:
        return
    if not isinstance(value, str) or value not in REASONING_EFFORT_LEVELS:
        raise ValueError(
            f"{owner}.reasoning_effort must be None (no explicit override) or "
            f"one of the supported reasoning effort levels: "
            f"{', '.join(REASONING_EFFORT_LEVELS)}"
        )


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
    - ``cwd``/``workspace_root`` — the paired per-role working context, or
      both together ``None`` as the intentional native-workspace selection
      (issue #455): the Reviewer session runs in the neutral runtime-side
      chat working context Cline itself selects when both fields are
      omitted from the construction payload;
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
    cwd: str | None
    workspace_root: str | None
    enable_tools: bool
    interactive: bool
    tool_policies: JsonObject
    reasoning_effort: str | None = None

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
        _require_construction_paths("ClineStartRequest", self.cwd, self.workspace_root)
        if not isinstance(self.enable_tools, bool) or not isinstance(self.interactive, bool):
            raise ValueError("ClineStartRequest.enable_tools and .interactive must be booleans")
        _require_json_object("ClineStartRequest", "tool_policies", self.tool_policies)
        _require_reasoning_effort("ClineStartRequest", self.reasoning_effort)

    def __repr__(self) -> str:
        return (
            f"ClineStartRequest(provider_id={self.provider_id!r}, "
            f"model_id={self.model_id!r}, mode={self.mode!r}, "
            f"rules=<withheld>, system_prompt=<withheld>, "
            f"cwd={self.cwd!r}, workspace_root={self.workspace_root!r}, "
            f"enable_tools={self.enable_tools!r}, interactive={self.interactive!r}, "
            f"tool_policies={self.tool_policies!r}, "
            f"reasoning_effort={self.reasoning_effort!r})"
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
    - ``cwd``/``workspace_root`` — the paired phase-selected working context,
      or both together ``None`` as the intentional native-workspace selection
      (issue #455): the Reviewer session reconstructs in the same neutral
      runtime-side chat working context Cline itself selects when both
      fields are omitted from the reconstruction payload;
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
    cwd: str | None
    workspace_root: str | None
    enable_tools: bool
    interactive: bool
    tool_policies: JsonObject
    reasoning_effort: str | None = None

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
        _require_construction_paths("ClineResumeRequest", self.cwd, self.workspace_root)
        if not isinstance(self.enable_tools, bool) or not isinstance(self.interactive, bool):
            raise ValueError("ClineResumeRequest.enable_tools and .interactive must be booleans")
        _require_json_object("ClineResumeRequest", "tool_policies", self.tool_policies)
        _require_reasoning_effort("ClineResumeRequest", self.reasoning_effort)

    def __repr__(self) -> str:
        return (
            f"ClineResumeRequest(session_id={self.session_id!r}, "
            f"provider_id={self.provider_id!r}, model_id={self.model_id!r}, "
            f"mode={self.mode!r}, rules=<withheld>, system_prompt=<withheld>, "
            f"cwd={self.cwd!r}, workspace_root={self.workspace_root!r}, "
            f"enable_tools={self.enable_tools!r}, interactive={self.interactive!r}, "
            f"tool_policies={self.tool_policies!r}, "
            f"reasoning_effort={self.reasoning_effort!r})"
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


@dataclass(frozen=True)
class ClineProvider:
    """One allowlisted projected provider of the pinned discovery catalog
    (issue #409).

    The Node bridge projects the pinned ``providers.list`` ok reply down to
    exactly these fields before anything crosses into Python: the provider's
    opaque ``id`` and ``name`` preserved verbatim, the native ``enabled`` and
    ``configured`` boolean facts, and the nullable native model count
    (``None`` when absent — never invented zero). A declared fact present
    outside its declared type is a malformed native response, never silently
    rewritten. Every other native field — ``apiKey``, ``auth``,
    ``configValues``, ``configFields``, ``baseUrl``, the descriptions, and
    the embedded ``modelList`` — is deliberately never carried across this
    boundary.

    All fields are safe machine values carrying no credential or settings
    content, so the representation carries them in full.
    """

    id: str
    name: str
    enabled: bool
    configured: bool
    model_count: int | None

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineProvider", "id", self.id)
        _require_non_empty_string("ClineProvider", "name", self.name)
        if not isinstance(self.enabled, bool):
            raise ValueError("ClineProvider.enabled must be a boolean")
        if not isinstance(self.configured, bool):
            raise ValueError("ClineProvider.configured must be a boolean")
        if self.model_count is not None and (
            type(self.model_count) is not int or self.model_count < 0
        ):
            raise ValueError("ClineProvider.model_count must be None or a non-negative integer")

    @classmethod
    def from_projected(cls, record: Mapping[str, object]) -> ClineProvider | None:
        """Project one bridge allowlisted provider record onto this value.

        Mirrors the Node projection's semantics exactly: the required
        ``id``/``name``/``enabled``/``configured`` facts must carry their
        declared types or the record is outside the projectable shape
        (``None`` — a malformed native response, never silently rewritten);
        the nullable model count projects as ``None`` when absent or null
        and rejects any other non-integer value. Unknown keys are ignored:
        the bridge allowlist owns containment.
        """
        provider_id = record.get("id")
        name = record.get("name")
        enabled = record.get("enabled")
        configured = record.get("configured")
        if not isinstance(provider_id, str) or not provider_id.strip():
            return None
        if not isinstance(name, str) or not name.strip():
            return None
        if not isinstance(enabled, bool) or not isinstance(configured, bool):
            return None
        model_count = record.get("model_count")
        if model_count is not None and (type(model_count) is not int or model_count < 0):
            return None
        return cls(
            id=provider_id,
            name=name,
            enabled=enabled,
            configured=configured,
            model_count=model_count,
        )


@dataclass(frozen=True)
class ClineProviderModel:
    """One allowlisted projected model of one provider's discovery catalog
    (issue #409).

    The Node bridge projects the pinned ``providers.models.list`` ok reply
    down to exactly these fields before anything crosses into Python: the
    model's opaque ``id`` and ``name`` preserved verbatim and the optional
    native model facts the pinned declarations declare. Every absent
    optional fact stays ``None`` — never an invented false/zero — and the
    native category tokens (``operation``, ``operation_modes``,
    ``input_modalities``, ``output_modalities``) are preserved verbatim.
    Promotional feed metadata is deliberately never carried across this
    boundary.

    All fields are safe machine values carrying no credential or settings
    content, so the representation carries them in full.
    """

    id: str
    name: str
    description: str | None
    context_window: int | None
    supports_attachments: bool | None
    supports_vision: bool | None
    supports_reasoning: bool | None
    operation: str | None
    operation_modes: tuple[str, ...] | None
    input_modalities: tuple[str, ...] | None
    output_modalities: tuple[str, ...] | None

    def __post_init__(self) -> None:
        _require_non_empty_string("ClineProviderModel", "id", self.id)
        _require_non_empty_string("ClineProviderModel", "name", self.name)
        for name in (
            "description",
            "operation",
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise ValueError(f"ClineProviderModel.{name} must be None or a string")
        if self.context_window is not None and type(self.context_window) is not int:
            raise ValueError("ClineProviderModel.context_window must be None or an integer")
        for name in (
            "supports_attachments",
            "supports_vision",
            "supports_reasoning",
        ):
            value = getattr(self, name)
            if value is not None and not isinstance(value, bool):
                raise ValueError(f"ClineProviderModel.{name} must be None or a boolean")
        for name in (
            "operation_modes",
            "input_modalities",
            "output_modalities",
        ):
            value = getattr(self, name)
            if value is None:
                continue
            if not isinstance(value, tuple) or any(
                not isinstance(element, str) for element in value
            ):
                raise ValueError(f"ClineProviderModel.{name} must be None or a tuple of strings")

    @classmethod
    def from_projected(cls, record: Mapping[str, object]) -> ClineProviderModel | None:
        """Project one bridge allowlisted model record onto this value.

        Mirrors the Node projection's semantics exactly: the required
        ``id``/``name`` facts must carry their declared types or the record
        is outside the projectable shape (``None``); every optional native
        fact is preserved verbatim when present with its declared type,
        projects as ``None`` when absent, and makes the record malformed
        (``None`` — a failed read, never a silently rewritten value) when
        present outside its declared type. Unknown keys are ignored: the
        bridge allowlist owns containment.
        """
        model_id = record.get("id")
        name = record.get("name")
        if not isinstance(model_id, str) or not model_id.strip():
            return None
        if not isinstance(name, str) or not name.strip():
            return None
        try:
            return cls(
                id=model_id,
                name=name,
                description=_optional_projected_string(record.get("description")),
                context_window=_optional_projected_integer(record.get("context_window")),
                supports_attachments=_optional_projected_boolean(
                    record.get("supports_attachments")
                ),
                supports_vision=_optional_projected_boolean(record.get("supports_vision")),
                supports_reasoning=_optional_projected_boolean(record.get("supports_reasoning")),
                operation=_optional_projected_string(record.get("operation")),
                operation_modes=_optional_projected_string_tuple(record.get("operation_modes")),
                input_modalities=_optional_projected_string_tuple(record.get("input_modalities")),
                output_modalities=_optional_projected_string_tuple(record.get("output_modalities")),
            )
        except _ProjectedFactError:
            return None


class _ProjectedFactError(Exception):
    """A projected optional fact carried a value outside its declared type."""


def _optional_projected_string(value: object) -> str | None:
    """Absent projects as None; a present value must be a string."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise _ProjectedFactError
    return value


def _optional_projected_boolean(value: object) -> bool | None:
    """Absent projects as None; a present value must be a boolean."""
    if value is None:
        return None
    if not isinstance(value, bool):
        raise _ProjectedFactError
    return value


def _optional_projected_integer(value: object) -> int | None:
    """Absent projects as None; a present value must be an integer
    (booleans excluded)."""
    if value is None:
        return None
    if type(value) is not int:
        raise _ProjectedFactError
    return value


def _optional_projected_string_tuple(value: object) -> tuple[str, ...] | None:
    """Absent projects as None; a present value must be a sequence of
    strings preserved verbatim."""
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or any(
        not isinstance(element, str) for element in value
    ):
        raise _ProjectedFactError
    return tuple(value)
