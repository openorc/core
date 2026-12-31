"""The MCP Events extension transport (issue #544).

The official ``io.modelcontextprotocol/events`` extension (SEP-3415 Beta,
pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``, MCP 2026-07-28)
served on Core's optional MCP surface through the SDK's public extension
seam: a static catalog with empty settings and no list-change notifications,
plus the three webhook-mode methods ``events/list``, ``events/subscribe``
(idempotent refresh) and ``events/unsubscribe`` as typed ``MethodBinding``s.
No poll/push/stream or list-subscriptions mode, no new tools, no custom
protocol, no long-lived MCP SSE, and no SDK-private patch exists here.

Handler discipline (the same thin-transport rules as the tool leaves):

- the caller's identity is resolved only from the per-request verified
  #525 admission attached to the transport — never from arguments;
- blocking service work (authorization re-proofs, persistence, and the
  #551 verification challenge) runs off the event loop via
  ``asyncio.to_thread``;
- the typed application vocabulary projects onto the pinned extension
  error contracts (NotFound -32023, InvalidParams -32602, Forbidden
  -32024, ResourceExhausted -32025, Unsupported -32026,
  CallbackEndpointError -32027); dependency unavailability maps to the
  JSON-RPC internal-error code with its safe typed message — never to a
  falsely revoked authority; and
- no receiver URL, body, secret, signature, or nonce material ever enters
  an error message, data payload, or log; and
- one concise correlated outcome diagnostic per handled subscribe/unsubscribe
  outcome (issue #614): committed created/renewed/removed successes and every
  handled refusal with its pinned error code and fixed allowlisted
  classification, under the ``openorc.api.mcp.events.outcomes`` logger —
  never carrying request, receiver, or secret material.

Routing headers: the ``Mcp-Name``/``Mcp-Method`` routing validation is the
SDK transport's own server-side rule set. At the qualified SDK 2.3.0
baseline its name-bearing table covers the core named methods; extension
method header enforcement arrives with the SDK's own support, and this
surface neither hand-rolls a parallel protocol layer nor patches the SDK.
The named events methods enforce the pinned ``Mcp-Name`` rule here, with
one bounded earlier-draft compatibility fallback (issue #566): a
Beta-declaring client — and every client that supplies the header — must
match ``params.name`` exactly, while a genuinely absent header is admitted
on the earlier-draft wire convention only when the client does not declare
the Beta extension (its declaration is optional under the pinned Beta).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from functools import lru_cache
from typing import Any, NoReturn
from uuid import UUID

from mcp.server.context import ServerRequestContext
from mcp.server.extension import Extension, MethodBinding
from mcp.server.lowlevel.server import Server
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import MCP_NAME_HEADER, decode_header_value
from mcp_types import HEADER_MISMATCH, INTERNAL_ERROR, INVALID_PARAMS, METHOD_NOT_FOUND
from starlette.requests import Request

from openorc.adapters.mcp_webhooks import (
    DEFAULT_ATTEMPT_DEADLINE_SECONDS,
    ChallengeAttemptLimiter,
    ChallengeAttemptLimitExceeded,
    OutboundWebhookClient,
    WebhookChallengeSender,
    WebhookDestination,
    WebhookDestinationError,
    WebhookSigningSecret,
    WebhookSigningSecretFormatError,
    parse_webhook_destination_url,
    parse_webhook_signing_secret,
)
from openorc.adapters.supabase.auth import AUTH_ISSUER_PATH
from openorc.api.mcp.events.params import (
    EventsListParams,
    SubscribeEventsParams,
    UnsubscribeEventsParams,
)
from openorc.api.request_correlation import REQUEST_ID_SCOPE_KEY, new_request_id
from openorc.config import Settings
from openorc.persistence.pool import DatabasePool, get_database_pool
from openorc.services.errors import (
    ApplicationError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    IntegrationNotConfiguredError,
    InvalidCommandError,
    NotFoundError,
)
from openorc.services.mcp_event_catalog import describe_catalog, event_descriptor
from openorc.services.mcp_event_subscriptions import (
    CallbackEndpointVerificationError,
    ChallengeVerifier,
    EventNotInCatalogError,
    McpEventPrincipal,
    SubscriptionForbiddenError,
    SubscriptionKeyNotFoundError,
    SubscriptionQuotaExceededError,
    classify_challenge_outcome,
    subscribe_mcp_event_webhook,
    unsubscribe_mcp_event_webhook,
)

__all__ = [
    "EVENTS_EXTENSION_IDENTIFIER",
    "OpenOrcEventsExtension",
    "apply_events_extension",
    "build_mcp_events_extension",
]

logger = logging.getLogger(__name__)

# The subscription-outcome diagnostic logger (issue #614): a distinct name
# beside the module logger so the pinned #566 compatibility diagnostic —
# captured under the module logger's exact name — stays isolated. The name
# stays inside the ``openorc`` hierarchy the observability bootstrap owns,
# and the app-wide request-correlation middleware enriches every record with
# the trusted ``openorc.request_id`` attribute.
_OUTCOME_LOGGER = logging.getLogger("openorc.api.mcp.events.outcomes")

# The enforced classification allowlist for refusal diagnostics (issue
# #614): only these fixed literal values may ever appear in a diagnostic.
# The exception fields themselves accept arbitrary strings, so membership
# is checked before logging and an unrecognized value emits no
# classification at all.
_SAFE_QUOTA_LIMITS = frozenset({"challenge_attempts", "subscriptions"})
_SAFE_REASONS = frozenset({"challenge_failed", "connection_refused", "timeout", "tls_error"})

# The official extension identifier (pinned SEP-3415 Beta).
EVENTS_EXTENSION_IDENTIFIER = "io.modelcontextprotocol/events"

# The pinned extension error codes (SEP-3415 Beta error handling).
_EVENTS_NOT_FOUND = -32023
_EVENTS_FORBIDDEN = -32024
_EVENTS_RESOURCE_EXHAUSTED = -32025
_EVENTS_UNSUPPORTED = -32026
_EVENTS_CALLBACK_ENDPOINT_ERROR = -32027

# This extension is defined for protocol revision 2026-07-28 and later; the
# qualified SDK serves exactly this modern per-request-envelope revision.
_EVENTS_PROTOCOL_VERSIONS = frozenset({"2026-07-28"})


def _mcp_error(code: int, message: str, data: object = None) -> MCPError:
    """One pinned extension protocol error (safe message and data only)."""
    return MCPError(code=code, message=message, data=data)


def _project_service_error(error: ApplicationError) -> MCPError:
    """Project the typed service vocabulary onto the pinned contracts."""
    if isinstance(error, EventNotInCatalogError):
        return _mcp_error(
            _EVENTS_NOT_FOUND,
            "the requested event is not available",
            data={"kind": "event"},
        )
    if isinstance(error, SubscriptionKeyNotFoundError):
        return _mcp_error(
            _EVENTS_NOT_FOUND,
            "no subscription matches this key",
            data={"kind": "subscription"},
        )
    if isinstance(error, (SubscriptionForbiddenError, NotFoundError)):
        # The uniform events outcome for an unauthorized subject — including
        # the authorization guards' uniform absent/foreign-Workspace
        # vocabulary — is Forbidden: the NotFound contract is reserved for
        # unknown events and missing subscriptions, so an inaccessible
        # subject can never become a probing oracle.
        return _mcp_error(
            _EVENTS_FORBIDDEN,
            "the authenticated principal is not permitted for this subscription",
        )
    if isinstance(error, SubscriptionQuotaExceededError):
        return _mcp_error(
            _EVENTS_RESOURCE_EXHAUSTED,
            "the subscription limit for this principal has been reached",
            data={
                "limit": error.limit,
                **({"max": error.max_subscriptions} if error.max_subscriptions is not None else {}),
            },
        )
    if isinstance(error, CallbackEndpointVerificationError):
        return _mcp_error(
            _EVENTS_CALLBACK_ENDPOINT_ERROR,
            "the callback endpoint failed verification",
            data={"reason": error.reason},
        )
    if isinstance(error, InvalidCommandError):
        return _mcp_error(INVALID_PARAMS, str(error))
    if isinstance(
        error,
        (
            ExternalOperationFailedError,
            ExternalOperationUncertainError,
            IntegrationNotConfiguredError,
        ),
    ):
        # Dependency unavailability is never a revoked authority: the safe
        # typed message travels as the JSON-RPC internal-error outcome.
        return _mcp_error(INTERNAL_ERROR, str(error))
    return _mcp_error(INTERNAL_ERROR, "the subscription operation failed")


def _name_header_mismatch_error() -> MCPError:
    """The pinned HeaderMismatch outcome for a failed ``Mcp-Name`` rule."""
    return MCPError(
        code=HEADER_MISMATCH,
        message=(f"{MCP_NAME_HEADER} header does not match the request body's 'name' parameter"),
    )


def _correlation_id(ctx: ServerRequestContext[Any, Any]) -> str:
    """The trusted per-request correlation identifier for one diagnostic.

    The app-wide request-correlation middleware writes a safe opaque
    server-side request id into request scope for every HTTP request,
    including the MCP surface, and enriches correlated log records with it.
    When the attachment is absent the correlation stays local to the
    invocation with a fresh server-generated id. Caller-supplied material
    never becomes correlation, and the identifier is observational only —
    never authority.
    """
    request = ctx.request
    scope = getattr(request, "scope", None)
    state = scope.get("state") if isinstance(scope, dict) else None
    request_id = state.get(REQUEST_ID_SCOPE_KEY) if isinstance(state, dict) else None
    return request_id if isinstance(request_id, str) else new_request_id()


def _refuse(
    method: str, correlation: str, error: MCPError, *, cause: BaseException | None = None
) -> NoReturn:
    """Emit the one correlated diagnostic for a handled refusal, then raise it.

    The diagnostic carries only fixed safe fields — the method, a fixed
    failure outcome, the pinned error code, and the correlation id. The
    error's message and data payload, any exception text, and every form of
    caller-supplied material stay out of the log; the raised error is
    exactly the wire outcome the transport already produced.
    """
    _OUTCOME_LOGGER.warning("%s refused: code=%s request_id=%s", method, error.code, correlation)
    raise error from cause


def _refuse_service_error(method: str, correlation: str, error: ApplicationError) -> NoReturn:
    """Emit one correlated diagnostic for a projected service refusal, then raise it.

    The classification beyond the pinned error code is a fixed allowlist
    derived from the typed error: the literal ``data.limit`` value (the
    ``challenge_attempts`` limiter refusal versus the per-Profile live
    ``subscriptions`` quota) and the pinned callback-failure reason
    categories. The allowlist is enforced here, not assumed from the
    exception type: an unrecognized field value emits no classification at
    all (the method, request id, and pinned error code remain), so no
    exception-carried string can ever reach the log. The safe typed
    exception message and every other field stay out of the log; the raised
    error is exactly the projected wire outcome.
    """
    projected = _project_service_error(error)
    extra = ""
    if isinstance(error, SubscriptionQuotaExceededError) and error.limit in _SAFE_QUOTA_LIMITS:
        extra = f" limit={error.limit}"
        if error.max_subscriptions is not None:
            extra += f" max={error.max_subscriptions}"
    elif isinstance(error, CallbackEndpointVerificationError) and error.reason in _SAFE_REASONS:
        extra = f" reason={error.reason}"
    _OUTCOME_LOGGER.warning(
        "%s refused: code=%s request_id=%s%s",
        method,
        projected.code,
        correlation,
        extra,
    )
    raise projected from error


def _report_committed(method: str, correlation: str, outcome: str) -> None:
    """Emit the one correlated diagnostic for a committed subscription outcome.

    Success is reported only after the service returned — its composed
    transaction commits before returning — and the outcome word is fixed
    vocabulary from the actual service result, never interpolated request
    material.
    """
    _OUTCOME_LOGGER.info("%s committed: outcome=%s request_id=%s", method, outcome, correlation)


def _verified_principal(
    ctx: ServerRequestContext[Any, Any], settings: Settings
) -> tuple[Request, McpEventPrincipal]:
    """Resolve the caller's grant-bound principal from the verified request.

    Exactly the identity the #525 admission established for this request:
    the Profile and OAuth session claims plus the verified OAuth client —
    never caller-selected identity. A missing transport attachment or an
    unparseable claim is a serving-process invariant failure, never a
    subscription outcome."""
    request = ctx.request
    if not isinstance(request, Request):
        raise MCPError(
            code=INTERNAL_ERROR,
            message="the MCP transport did not attach the verified request",
        )
    user = request.scope.get("user")
    token = getattr(user, "access_token", None)
    claims = getattr(token, "claims", None) or {}
    profile_raw = claims.get("profile_id")
    session_raw = claims.get("session_id")
    client_raw = getattr(token, "client_id", None)
    try:
        profile_id = UUID(str(profile_raw))
        session_id = UUID(str(session_raw))
        oauth_client_id = UUID(str(client_raw))
    except ValueError as error:
        raise MCPError(
            code=INTERNAL_ERROR,
            message="the verified MCP session carries no usable grant identity",
        ) from error
    admission_mode = (
        "compatibility" if settings.mcp_supabase_compat_profile_id is not None else "strict"
    )
    return request, McpEventPrincipal(
        profile_id=profile_id,
        oauth_client_id=oauth_client_id,
        session_id=session_id,
        resource_scope=settings.mcp_resource_url or "",
        issuer=_auth_issuer(settings),
        admission_mode=admission_mode,
    )


def _auth_issuer(settings: Settings) -> str:
    """The configured Supabase Auth issuer URL (deployment configuration)."""
    project_url = (settings.supabase_url or "").strip()
    if not project_url:
        raise IntegrationNotConfiguredError(
            "the Supabase project URL is not configured for this process"
        )
    return project_url.rstrip("/") + AUTH_ISSUER_PATH


def _declares_events_extension(ctx: ServerRequestContext[Any, Any]) -> bool:
    """Whether the client explicitly declares the Beta extension on this request.

    The SDK's public per-request capability surface — exactly the
    ``client_capabilities`` fact ``require_client_extension`` reads — carries
    the modern envelope's ``io.modelcontextprotocol/clientCapabilities``. The
    pinned Beta makes the client's declaration optional, so this is an
    observation the admission rule consults, never a requirement.
    """
    capabilities = ctx.session.client_capabilities
    declared = capabilities.extensions if capabilities else None
    return declared is not None and EVENTS_EXTENSION_IDENTIFIER in declared


def _admit_named_events_method(
    ctx: ServerRequestContext[Any, Any],
    request: Request,
    name: str,
    method: str,
    correlation: str,
) -> None:
    """Admit one named events request through the SEP-3415 routing rule.

    The pinned Beta is the primary contract: a client that declares the
    extension must send a valid ``Mcp-Name`` header matching the typed
    ``params.name``, and a missing header is the pinned HeaderMismatch
    (-32020) rejection (the transport surfaces JSON-RPC errors with the
    HTTP 400 status the spec requires). A supplied header is validated the
    same way regardless of any capability declaration — malformed, empty,
    or mismatching is the same HeaderMismatch, because the typed request
    models admit an unconstrained string name and an empty header must
    never pass by matching one.

    One bounded compatibility fallback keeps an earlier-draft client
    workable (issue #566): when the client does not declare the Beta
    extension AND the ``Mcp-Name`` header is genuinely absent, the request
    is admitted on the earlier-draft wire convention using the
    already-validated typed ``params.name``. This is not proof of real
    client identity and grants no authority: the same verified principal,
    descriptor check, authorization and subscription service serve every
    admitted request. Exactly one credential-safe informational diagnostic
    marks the fallback (method, compatibility path, header absence only —
    never raw headers, body, callback URL, secret, token, filter
    identifiers or Task data) so the live experiment is distinguishable
    from failures before the Events handler.

    A HeaderMismatch refusal emits one correlated outcome diagnostic
    (issue #614) through the events outcome logger, with the method and
    the pinned error code only.
    """
    raw = request.headers.get(MCP_NAME_HEADER)
    if raw is not None:
        # Presence of a raw value (including an empty string) is a supplied
        # header. `decode_header_value` maps both an absent header and a
        # malformed encoded value to None, so the raw read above — not the
        # decode — is what distinguishes absence from corruption.
        decoded = decode_header_value(raw)
        if decoded is None or decoded == "" or decoded != name:
            _refuse(method, correlation, _name_header_mismatch_error())
    elif _declares_events_extension(ctx):
        # A Beta-declaring client must send the named routing header.
        _refuse(method, correlation, _name_header_mismatch_error())
    else:
        # Earlier-draft compatibility path: absent header, no declaration.
        logger.info(
            "the %s request was admitted through the earlier-draft compatibility path: "
            "the optional %s header was absent",
            method,
            MCP_NAME_HEADER,
        )


def _parse_callback_url(value: str, method: str, correlation: str) -> WebhookDestination:
    """Validate the callback URL through the #551 seam, failing closed.

    The InvalidParams refusal emits one correlated outcome diagnostic
    (issue #614) before raising; the URL value itself never appears."""
    try:
        return parse_webhook_destination_url(value)
    except WebhookDestinationError as error:
        _refuse(
            method,
            correlation,
            MCPError(
                code=INVALID_PARAMS,
                message="the delivery url is not a valid https callback URL",
            ),
            cause=error,
        )


def _validate_secret_format(value: str, method: str, correlation: str) -> None:
    """Statically validate the supplied ``whsec_`` signing secret.

    The pinned InvalidParams family covers a delivery secret that is not a
    valid Standard Webhooks signing secret — rejected before any external
    effect. The service re-parses defensively; the raw value travels only
    into the service boundary and the Vault writer, never into a log or an
    error message. The refusal emits one correlated outcome diagnostic
    (issue #614) before raising."""
    try:
        parse_webhook_signing_secret(value)
    except WebhookSigningSecretFormatError as error:
        _refuse(
            method,
            correlation,
            MCPError(
                code=INVALID_PARAMS,
                message="the delivery secret is not a valid Standard Webhooks signing secret",
            ),
            cause=error,
        )


@lru_cache(maxsize=1)
def _outbound_client() -> OutboundWebhookClient:
    """The one process-owned #551 outbound boundary (pinned caps)."""
    return OutboundWebhookClient(deadline_seconds=DEFAULT_ATTEMPT_DEADLINE_SECONDS)


@lru_cache(maxsize=1)
def _challenge_limiter() -> ChallengeAttemptLimiter:
    """The process-owned bounded challenge-admission limiter (issue #551)."""
    return ChallengeAttemptLimiter()


def _challenge_verifier() -> ChallengeVerifier:
    """Compose the #551 signed-challenge verification seam.

    One attempt per call over the single outbound boundary, admitted through
    the bounded per-destination limiter to avoid challenge amplification. No
    URL, nonce, response, or secret material ever escapes the classified
    outcome."""

    def verify(
        destination: WebhookDestination,
        secrets: Sequence[WebhookSigningSecret],
        subscription_id: str,
    ) -> None:
        sender = WebhookChallengeSender(
            _outbound_client(),
            tuple(secrets),
            subscription_id,
        )
        try:
            with _challenge_limiter().attempt(destination.hostname()):
                outcome = sender.send(destination)
        except ChallengeAttemptLimitExceeded as exc:
            raise SubscriptionQuotaExceededError(
                "the callback endpoint verification attempts are temporarily exhausted",
                limit="challenge_attempts",
            ) from exc
        classify_challenge_outcome(outcome)

    return verify


def build_mcp_events_extension(settings: Settings) -> OpenOrcEventsExtension:
    """Build the events extension for one serving-process composition.

    ``settings`` is deployment configuration (never caller-supplied
    material): the pool resolves through this module's own seam per call so
    deterministic tests inject the same controlled fakes the REST tests use.
    """
    return OpenOrcEventsExtension(settings=settings)


class OpenOrcEventsExtension(Extension):
    """The ``io.modelcontextprotocol/events`` server extension (issue #544).

    A purely additive extension: empty settings (the static catalog sends no
    list-change notifications) and the three webhook-mode methods. The
    approved 44-tool catalog is untouched — events are transport
    infrastructure, not another business tool."""

    identifier = EVENTS_EXTENSION_IDENTIFIER

    def __init__(self, *, settings: Settings) -> None:
        self._settings = settings

    def settings(self) -> dict[str, Any]:
        """The pinned server settings: an empty object (no list changes)."""
        return {}

    def methods(self) -> list[MethodBinding]:
        """The three webhook-mode method bindings, protocol-version gated."""
        settings = self._settings

        async def on_events_list(
            _ctx: ServerRequestContext[Any, Any],
            params: EventsListParams,
        ) -> dict[str, Any]:
            if params.cursor is not None:
                raise MCPError(
                    code=INVALID_PARAMS,
                    message="the server's event catalog is complete and does not paginate",
                )
            return {"events": describe_catalog(), "resultType": "complete"}

        async def on_events_subscribe(
            ctx: ServerRequestContext[Any, Any],
            params: SubscribeEventsParams,
        ) -> dict[str, Any]:
            correlation = _correlation_id(ctx)
            request, _ = _verified_principal(ctx, settings)
            _admit_named_events_method(ctx, request, params.name, "events/subscribe", correlation)
            descriptor = event_descriptor(params.name)
            if descriptor is None:
                _refuse(
                    "events/subscribe",
                    correlation,
                    MCPError(
                        code=_EVENTS_NOT_FOUND,
                        message="the requested event is not available",
                        data={"kind": "event"},
                    ),
                )
            if params.delivery.mode != "webhook":
                _refuse(
                    "events/subscribe",
                    correlation,
                    MCPError(
                        code=_EVENTS_UNSUPPORTED,
                        message="the event supports webhook delivery only",
                        data={"feature": "deliveryMode", "value": params.delivery.mode},
                    ),
                )
            destination = _parse_callback_url(params.delivery.url, "events/subscribe", correlation)
            _validate_secret_format(params.delivery.secret, "events/subscribe", correlation)
            _, principal = _verified_principal(ctx, settings)
            # Absent and explicit-null suggestions both resolve to the
            # server's finite default/max grant (Core grants only finite TTLs).
            ttl_suggestion = params.ttl_ms if "ttl_ms" in params.model_fields_set else None
            try:
                grant = await asyncio.to_thread(
                    subscribe_mcp_event_webhook,
                    _pool(settings),
                    principal=principal,
                    event_name=params.name,
                    arguments=params.arguments,
                    destination=destination,
                    signing_secret=params.delivery.secret,
                    ttl_suggestion_ms=ttl_suggestion,
                    now=datetime.now(UTC),
                    verify_callback=_challenge_verifier(),
                )
            except ApplicationError as error:
                _refuse_service_error("events/subscribe", correlation, error)
            _report_committed(
                "events/subscribe",
                correlation,
                "renewed" if grant.renewed else "created",
            )
            return {
                "id": grant.subscription_id,
                "refreshBefore": grant.refresh_before.isoformat(),
                "cursor": None,
                "truncated": False,
                "resultType": "complete",
            }

        async def on_events_unsubscribe(
            ctx: ServerRequestContext[Any, Any],
            params: UnsubscribeEventsParams,
        ) -> dict[str, Any]:
            correlation = _correlation_id(ctx)
            request, _ = _verified_principal(ctx, settings)
            _admit_named_events_method(ctx, request, params.name, "events/unsubscribe", correlation)
            if event_descriptor(params.name) is None:
                _refuse(
                    "events/unsubscribe",
                    correlation,
                    MCPError(
                        code=_EVENTS_NOT_FOUND,
                        message="the requested event is not available",
                        data={"kind": "event"},
                    ),
                )
            destination = _parse_callback_url(
                params.delivery.url, "events/unsubscribe", correlation
            )
            _, principal = _verified_principal(ctx, settings)
            try:
                await asyncio.to_thread(
                    unsubscribe_mcp_event_webhook,
                    _pool(settings),
                    principal=principal,
                    event_name=params.name,
                    arguments=params.arguments,
                    callback_url=destination.value(),
                    now=datetime.now(UTC),
                )
            except ApplicationError as error:
                _refuse_service_error("events/unsubscribe", correlation, error)
            _report_committed("events/unsubscribe", correlation, "removed")
            return {"resultType": "complete"}

        return [
            MethodBinding(
                method="events/list",
                params_type=EventsListParams,
                handler=on_events_list,
                protocol_versions=_EVENTS_PROTOCOL_VERSIONS,
            ),
            MethodBinding(
                method="events/subscribe",
                params_type=SubscribeEventsParams,
                handler=on_events_subscribe,
                protocol_versions=_EVENTS_PROTOCOL_VERSIONS,
            ),
            MethodBinding(
                method="events/unsubscribe",
                params_type=UnsubscribeEventsParams,
                handler=on_events_unsubscribe,
                protocol_versions=_EVENTS_PROTOCOL_VERSIONS,
            ),
        ]


def apply_events_extension(server: Server, extension: OpenOrcEventsExtension) -> None:
    """Apply the extension's contributions through the SDK's public surface.

    The same public application the SDK's composition tier performs for
    ``MCPServer(extensions=[...])`` — register each additive method binding
    (never shadowing an existing handler) and advertise the extension's
    settings under ``ServerCapabilities.extensions`` — composed on the
    low-level server Core already owns. The advertisement flows into both
    ``initialize`` and ``server/discover`` through the SDK's capability
    derivation."""
    for method in extension.methods():
        if server.get_request_handler(method.method) is not None:
            raise ValueError(
                f"extension {extension.identifier!r} binds method {method.method!r}, "
                "which is already registered"
            )
        handler = _version_gated(method) if method.protocol_versions is not None else method.handler
        server.add_request_handler(method.method, method.params_type, handler)
    server.extensions[extension.identifier] = extension.settings()


def _pool(settings: Settings) -> DatabasePool:
    """This transport's own pool seam (deterministic tests patch this module)."""
    return get_database_pool(settings)


def _version_gated(method: MethodBinding) -> Any:
    """The SDK's documented per-version gating for a bound extension method.

     The low-level handler registry is keyed by method only, so a binding
     restricted to the pinned protocol revision enforces its boundary here:
     a request at any other revision is METHOD_NOT_FOUND, exactly as the SDK
    's own composition tier gates its extension methods."""
    versions = method.protocol_versions
    assert versions is not None

    async def gated(ctx: ServerRequestContext[Any, Any], params: Any) -> Any:
        if ctx.protocol_version not in versions:
            raise MCPError(code=METHOD_NOT_FOUND, message="Method not found", data=method.method)
        return await method.handler(ctx, params)

    return gated
