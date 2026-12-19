"""MCP transport surface composition (issue #525).

Composes the qualified MCP Python SDK's supported building blocks — the
low-level ``Server``, the stateless JSON ``StreamableHTTPSessionManager``,
the external ``TokenVerifier`` authentication path, and the RFC 9728
protected-resource metadata routes — into the Core application factory. No
protocol stack is handwritten here; the SDK owns the wire protocol, the
session lifecycle, and the host/origin protections.

Composition boundaries:

- MCP is enabled ONLY by an explicit operator-configured resource URL; when
  it is unset this module builds nothing and the application is unchanged.
- The endpoint mounts at exactly ``/mcp`` as a plain Starlette route and the
  metadata endpoint at exactly the RFC 9728 path derived from the resource
  URL. There is deliberately no root catch-all mount: ordinary REST, health,
  OpenAPI, webhook, browser-SSE, private, and any route an embedding
  application appends after construction are never intercepted.
- Authentication wraps ONLY the MCP route: the SDK's bearer authentication
  middleware and its required-auth challenge run inside the route, so an
  unauthenticated MCP request is answered with the Bearer challenge that
  identifies the protected-resource metadata, and no other route's behavior
  changes.
- The authorization server remains the operator's Supabase Auth project:
  issuer discovery, PKCE authorization, token exchange, refresh, and grant
  revocation are entirely its own. This surface verifies presented tokens
  through the shared admission service and documents the operator
  prerequisites; it supplies no UI and no token endpoints.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from urllib.parse import urlparse
from uuid import UUID

from mcp.server.auth.middleware.bearer_auth import BearerAuthBackend, RequireAuthMiddleware
from mcp.server.auth.routes import build_resource_metadata_url, create_protected_resource_routes
from mcp.server.lowlevel.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPASGIApp, StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from pydantic import AnyHttpUrl
from starlette.middleware.authentication import AuthenticationMiddleware
from starlette.routing import Route

from openorc.adapters.supabase import SupabaseAccessTokenVerifier
from openorc.adapters.supabase.auth import AUTH_ISSUER_PATH
from openorc.api.mcp.admission import (
    CoreMcpTokenVerifier,
    McpRateLimitMiddleware,
    McpUnavailableOutcomeMiddleware,
)
from openorc.api.mcp.events import apply_events_extension, build_mcp_events_extension
from openorc.api.mcp.tools import build_mcp_tools
from openorc.api.mcp.tools.catalog import MCP_SERVER_INSTRUCTIONS
from openorc.config import Settings
from openorc.persistence.pool import get_database_pool
from openorc.services.errors import IntegrationNotConfiguredError
from openorc.services.mcp_admission import admit_mcp_access_token

__all__ = ["MCP_HTTP_PATH", "McpSurface", "build_mcp_surface"]

# The exact HTTP path of the MCP endpoint (issue #525): the configured
# resource URL's path is validated to be exactly this value, and the route
# is registered at exactly this path.
MCP_HTTP_PATH = "/mcp"

# The MCP server's advertised application name (issue #525): neutral product
# identity only — no tool catalog, registry, or synthetic capability is
# introduced here; the tool-owning leaves extend the SDK server afterwards.
_MCP_SERVER_NAME = "openorc"


@dataclass(frozen=True, slots=True)
class McpSurface:
    """The composed MCP transport surface bound into the application.

    ``routes`` are plain Starlette routes (the ``/mcp`` endpoint and the
    RFC 9728 metadata endpoint) appended to the application router at
    factory time; ``session_manager`` is the SDK session manager whose
    lifecycle is entered inside the serving process's lifespan so the
    manager's task group starts and stops with the qualified parent lifespan
    discipline — never at import, never per request.
    """

    routes: tuple[Route, ...]
    session_manager: StreamableHTTPSessionManager
    # The configured compatibility Profile, or None in the strict default.
    # Identity material only (never secret): the serving startup diagnostics
    # report the mode's presence, never deployment values.
    compat_profile_id: UUID | None = None

    def session_manager_run(self):
        """Return the SDK session manager's ``run()`` async context."""
        return self.session_manager.run()


def build_mcp_surface(settings: Settings) -> McpSurface | None:
    """Build the MCP transport surface for one serving process, or None.

    ``None`` means MCP is disabled: the caller must leave the application
    untouched. When enabled, the composition reuses the process's ordinary
    Supabase Auth verifier machinery and the shared database pool through
    the module-level seams below, so deterministic tests can inject the
    same controlled fakes the REST authentication tests use.
    """
    resource_url = settings.mcp_resource_url
    if resource_url is None:
        return None

    supabase_verifier = _supabase_verifier_for(settings)
    compat_profile_id = settings.mcp_supabase_compat_profile_id
    verifier = CoreMcpTokenVerifier(
        supabase_verifier=supabase_verifier,
        # The pool stays a provider: no process resource is created by
        # factory construction; resolution happens per admission, exactly
        # like the authenticated REST dependency. The provider resolves the
        # module seam at call time so deterministic tests control it.
        pool_provider=lambda: get_database_pool(settings),
        admission=admit_mcp_access_token,
        resource_url=resource_url,
        ordinary_audience=settings.supabase_jwt_audience,
        compat_profile_id=compat_profile_id,
    )

    # The MCP protocol server (issue #525, extended by issues #541/#542):
    # ordinary SDK initialization and capability negotiation only. The
    # owning AX leaves compose their exact approved catalogs on this server
    # here: every tool advertisement is registered exactly once and every
    # execution dispatches through the shared application services — no
    # extra tools, no synthetic capability, and no production placeholder.
    # The concise standard instructions field carries product/resource
    # navigation only.
    mcp_tools = build_mcp_tools(settings)
    mcp_server = Server(
        name=_MCP_SERVER_NAME,
        instructions=MCP_SERVER_INSTRUCTIONS,
        on_list_tools=mcp_tools.on_list_tools,
        on_call_tool=mcp_tools.on_call_tool,
    )
    # The official MCP Events extension (issue #544) composes onto the same
    # server through the SDK's public extension application: the static
    # catalog advertisement and the three webhook-mode methods, additive to
    # the approved tool catalog and enabled only with the surface itself.
    apply_events_extension(mcp_server, build_mcp_events_extension(settings))
    session_manager = StreamableHTTPSessionManager(
        app=mcp_server,
        event_store=None,
        json_response=True,
        stateless=True,
        security_settings=_transport_security(resource_url),
        max_request_body_size=settings.api_max_request_body_bytes,
    )
    sdk_endpoint = StreamableHTTPASGIApp(session_manager)

    resource = AnyHttpUrl(resource_url)
    resource_metadata_url = build_resource_metadata_url(resource)
    # Strict mode keeps the SDK's own resource validation enabled against the
    # configured resource URL. The temporary compatibility mode disables that
    # automatic check and Core's admission service enforces the explicit
    # audience policy instead — without ever synthesizing a resource binding.
    backend = BearerAuthBackend(
        verifier,
        resource_server_url=None if compat_profile_id is not None else resource,
    )

    # Outermost-to-innermost: the unavailable-outcome guard (an authoritative
    # lookup failure is 503, never a revoked credential), the SDK's bearer
    # authentication (the external TokenVerifier path, which sets the
    # verified identity into the ASGI scope), the required-auth challenge
    # (the Bearer 401 identifying the metadata URL), the shared per-Profile
    # rate-limit charge, and the SDK transport endpoint. Authentication runs
    # BEFORE the challenge — exactly like the SDK's own app-level
    # composition, but scoped to this one route so no other route's behavior
    # changes.
    endpoint = McpUnavailableOutcomeMiddleware(
        AuthenticationMiddleware(
            RequireAuthMiddleware(
                McpRateLimitMiddleware(sdk_endpoint),
                required_scopes=[],
                resource_metadata_url=resource_metadata_url,
            ),
            backend,
        )
    )

    routes: list[Route] = [
        Route(MCP_HTTP_PATH, endpoint=endpoint, name="openorc-mcp"),
        # The RFC 9728 protected-resource metadata (issue #525): public,
        # unauthenticated, and registered at the compliant path derived from
        # the configured resource URL. It identifies the configured resource
        # and the actual Supabase Auth issuer — the operator's authorization
        # server, which remains authoritative for every OAuth operation.
        *create_protected_resource_routes(
            resource_url=resource,
            authorization_servers=[AnyHttpUrl(_supabase_auth_issuer(settings))],
        ),
    ]
    return McpSurface(
        routes=tuple(routes),
        session_manager=session_manager,
        compat_profile_id=compat_profile_id,
    )


def _supabase_auth_issuer(settings: Settings) -> str:
    """The actual Supabase Auth issuer URL of the configured project."""
    project_url = (settings.supabase_url or "").strip()
    if not project_url:
        raise IntegrationNotConfiguredError(
            "the Supabase project URL is not configured for this process"
        )
    return project_url.rstrip("/") + AUTH_ISSUER_PATH


def _supabase_verifier_for(settings: Settings) -> SupabaseAccessTokenVerifier:
    """Build (or reuse) the process-level access-token verifier for MCP.

    Module-level seam (issue #397 precedent) so deterministic tests inject a
    verifier bound to a locally served JWKS instead of a live project. The
    REST authentication dependency reuses the same verifier construction so
    one process shares one JWKS cache across both surfaces.
    """
    project_url = (settings.supabase_url or "").strip()
    if not project_url:
        raise IntegrationNotConfiguredError(
            "the Supabase project URL is not configured for this process"
        )
    return _cached_verifier(project_url, settings.supabase_jwt_audience)


@lru_cache(maxsize=8)
def _cached_verifier(project_url: str, audience: str) -> SupabaseAccessTokenVerifier:
    # One verifier instance per (project URL, audience) per process: the
    # adapter's JWKS cache is instance-scoped, so per-request construction
    # would refetch signing keys on every request. The inputs are deployment
    # configuration, never caller-supplied material.
    return SupabaseAccessTokenVerifier(project_url=project_url, audience=audience)


def _transport_security(resource_url: str) -> TransportSecuritySettings:
    """Derive the SDK's host/origin protections from the configured resource.

    The configured resource URL is trusted operator configuration — unlike a
    request's Host or Origin headers — so it is the only source of the
    allowed values. DNS-rebinding protection stays enabled: a Host header
    outside the configured host (any port) and an Origin header outside the
    configured origin (any port, or absent) are rejected by the SDK's own
    transport checks inside the MCP boundary only, without touching the REST
    surface's CORS configuration.
    """
    parsed = urlparse(resource_url)
    netloc = parsed.netloc
    if netloc.startswith("["):
        host_token = netloc[: netloc.index("]") + 1]
    else:
        host_token = netloc.rsplit(":", 1)[0] if ":" in netloc else netloc
    origin_base = f"{parsed.scheme}://{host_token}"
    return TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=[netloc, host_token, f"{host_token}:*"],
        allowed_origins=[origin_base, f"{origin_base}:*"],
    )
