"""MCP admission plumbing between the SDK transport and Core services.

The SDK ``TokenVerifier`` adapter plus the two small ASGI middlewares that
keep the MCP boundary's typed behavior: the unavailability guard (an
authoritative lookup failure is 503, never a misreported revoked credential)
and the shared per-Profile rate-limit charge (exactly once per authenticated
MCP HTTP admission, before any handler effect).

The blocking admission service (JWKS verification via its HTTP client,
Profile resolution, and the session-authority lookup are external I/O and
database work) never runs on the event loop: the adapter resolves it with
``asyncio.to_thread``, the same off-loop discipline as the authenticated
REST dependency.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import UUID

from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from openorc.api.rate_limiting import ProfileRequestRateLimited
from openorc.services.errors import (
    AuthenticationError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    IntegrationNotConfiguredError,
)

if TYPE_CHECKING:
    from openorc.adapters.supabase import SupabaseAccessTokenVerifier
    from openorc.persistence.pool import DatabasePool
    from openorc.services.mcp_admission import McpAdmission

__all__ = ["CoreMcpTokenVerifier", "McpRateLimitMiddleware", "McpUnavailableOutcomeMiddleware"]


class CoreMcpTokenVerifier:
    """The SDK ``TokenVerifier`` implementation backed by Core admission.

    Implements the SDK's external-verifier path (issue #525): Core never runs
    an authorization server and never proxies one. ``verify_token`` resolves
    the full admission — Supabase Auth verification, MCP audience/kind
    policy, live-session observation, Profile resolution — and projects the
    verified identity onto the SDK's non-secret ``AccessToken`` shape. The
    RFC 8707 ``resource`` field is populated ONLY from the admission's
    verified resource binding; it is never filled from configuration, which
    would manufacture the very authority the resource check exists to
    verify.

    A rejected credential returns ``None`` — the SDK's unauthenticated
    outcome, answered with the Bearer challenge. The external-operation
    vocabulary propagates to the boundary's unavailability guard, which maps
    it to the 503 semantics without misrepresenting the credential as
    revoked.
    """

    def __init__(
        self,
        *,
        supabase_verifier: SupabaseAccessTokenVerifier,
        pool_provider: Callable[[], DatabasePool],
        admission: Callable[..., McpAdmission],
        resource_url: str,
        ordinary_audience: str,
        compat_profile_id: UUID | None,
    ) -> None:
        self._supabase_verifier = supabase_verifier
        self._pool_provider = pool_provider
        self._admission = admission
        self._resource_url = resource_url
        self._ordinary_audience = ordinary_audience
        self._compat_profile_id = compat_profile_id

    async def verify_token(self, token: str) -> AccessToken | None:
        """Resolve one bearer token through the full admission boundary."""
        try:
            admission = await asyncio.to_thread(
                self._admission,
                self._pool_provider(),
                self._supabase_verifier,
                token=token,
                resource_url=self._resource_url,
                ordinary_audience=self._ordinary_audience,
                compat_profile_id=self._compat_profile_id,
            )
        except (
            ExternalOperationFailedError,
            ExternalOperationUncertainError,
            IntegrationNotConfiguredError,
        ):
            # The authority itself is unavailable: propagate to the guard
            # middleware so the response carries the unavailable semantics —
            # never the unauthenticated challenge of a rejected credential.
            raise
        except AuthenticationError:
            # A fail-closed admission refusal is the SDK's unauthenticated
            # outcome: the boundary answers it with the Bearer challenge.
            return None
        return AccessToken(
            token=token,
            client_id=str(admission.oauth_client_id),
            scopes=[],
            expires_at=int(admission.principal.expires_at.timestamp()),
            resource=self._resource_url if admission.resource_bound else None,
            subject=str(admission.principal.user_id),
            claims={
                "profile_id": str(admission.profile.id),
                "session_id": str(admission.session_id),
            },
        )


class McpUnavailableOutcomeMiddleware:
    """Map admission-authority unavailability onto the 503 semantics.

    The MCP route is a plain ASGI route outside the FastAPI dependency
    machinery, so the boundary carries the same typed external-operation
    mapping the application-error handler provides for /api/v1: a failed or
    uncertain authoritative lookup is 503 with the safe typed message — the
    credential is never misrepresented as revoked. The correlation
    middleware wraps the whole application, so the response still carries
    the request ID like every other API response.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await self._app(scope, receive, send)
        except (
            ExternalOperationFailedError,
            ExternalOperationUncertainError,
            IntegrationNotConfiguredError,
        ) as error:
            if scope.get("type") != "http":
                raise
            response = JSONResponse({"detail": str(error)}, status_code=503)
            await response(scope, receive, send)


class McpRateLimitMiddleware:
    """Charge the shared per-Profile request limiter once per admission.

    Runs after authentication (the verified identity is present in the ASGI
    scope) and before any handler effect, so an over-budget caller is
    answered with the same HTTP 429 + ``Retry-After`` transport outcome as
    every other authenticated request — a transport outcome, never a workflow
    failure. Unauthenticated requests are not charged; the authentication
    layer answers them first.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        user = scope.get("user")
        if isinstance(user, AuthenticatedUser):
            claims = user.access_token.claims or {}
            profile_id = UUID(str(claims.get("profile_id")))
            limiter = scope["app"].state.request_rate_limiter
            try:
                limiter.charge(profile_id)
            except ProfileRequestRateLimited as limited:
                response = JSONResponse(
                    {"detail": str(limited)},
                    status_code=429,
                    headers={"Retry-After": str(limited.retry_after_seconds)},
                )
                await response(scope, receive, send)
                return
        await self._app(scope, receive, send)
