"""MCP resource-server admission application service (issue #525).

The transport-neutral admission boundary for authenticated MCP HTTP
requests. It composes the EXISTING Supabase Auth verification machinery
(signature/JWKS, trusted issuer, expiry, authenticated role, non-anonymous
identity, GitHub-only account origin) with the MCP-specific policy that is
applied only after cryptographic verification:

- credential kind: a genuine OAuth client access token — a well-formed
  signed subject, OAuth client ID and session ID; an ID token, a browser
  session token, a static key, or a caller-supplied identity is never
  admitted;
- audience: strict resource-bound validation is the default — the verified
  ``aud`` claim must identify the exact configured MCP resource. The
  temporary Supabase audience-compatibility mode, valid only when the
  operator explicitly configures its single Profile, additionally accepts
  the issuer's exact ordinary generic audience for that one Profile; the
  signed subject must match the configured Profile BEFORE any Profile
  creation or business action;
- current grant/session validity: Supabase Auth remains the authority for
  revocation, so every admission requires a positive live-session
  observation (:mod:`openorc.persistence.auth_sessions`); signature and
  expiry alone never admit;
- Profile resolution reuses the existing bootstrap/deletion/authority
  safeguards and canonical Workspace membership in the shared services —
  this service creates no alternative business authorization and grants
  only the disclosed Profile-wide scope.

Admission is fail closed: every invalid, expired, wrong-kind,
wrong-audience, wrong-Profile or revoked credential raises
:class:`AuthenticationError` (the transport translates it into the Bearer
challenge); a failed authoritative session lookup raises the external-
operation vocabulary — the credential is never misrepresented as revoked
when the authority itself is unavailable. Error messages are safe by
construction: no bearer token, claim payload, or credential material ever
enters an exception, return value, or log.

The returned admission is the reusable, non-secret verified
client/session/Profile identity seam: later event-delivery consumers reuse
the same identity and validity-check machinery without ever retaining
bearer credentials (issue #525).
"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

import psycopg

from openorc.adapters.supabase import (
    SupabaseAccessTokenRejectedError,
    SupabaseAccessTokenVerifier,
    SupabaseJwksOutcomeUnknownError,
    SupabaseJwksUnavailableError,
)
from openorc.domain.identity import AuthenticatedPrincipal
from openorc.domain.ownership import Profile
from openorc.observability import annotate_span, application_span
from openorc.persistence.auth_sessions import (
    SupabaseOAuthSessionLookup,
    lookup_live_oauth_session,
)
from openorc.persistence.ownership import ensure_profile
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import (
    AuthenticationError,
    ExternalOperationUncertainError,
)

__all__ = ["McpAdmission", "admit_mcp_access_token"]

_MCP_ADMISSION_TRACER_SCOPE = "openorc.services.mcp_admission"
_MCP_ADMIT_SPAN_NAME = "mcp_admission.admit_mcp_access_token"


@dataclass(frozen=True, slots=True)
class McpAdmission:
    """One successful MCP admission: the verified identity seam.

    ``oauth_client_id`` and ``session_id`` are the verified OAuth client UUID
    and session identifiers the admission positively observed live in
    Supabase Auth; ``profile`` is the canonical OpenOrc Profile;
    ``resource_bound`` records whether the verified audience identified the
    exact configured MCP resource — the only basis on which the transport
    may populate the SDK token's RFC 8707 ``resource`` field. Non-secret by
    construction, and never carrying bearer credential material.
    """

    principal: AuthenticatedPrincipal
    profile: Profile
    oauth_client_id: UUID
    session_id: UUID
    resource_bound: bool


def admit_mcp_access_token(
    pool: DatabasePool,
    verifier: SupabaseAccessTokenVerifier,
    *,
    token: str,
    resource_url: str,
    ordinary_audience: str,
    compat_profile_id: UUID | None,
) -> McpAdmission:
    """Admit one raw bearer token as an authenticated MCP caller, or fail closed.

    ``resource_url`` is the deployment's configured MCP resource URL and
    ``ordinary_audience`` the issuer's ordinary generic audience; both are
    deployment configuration, never caller-supplied. ``compat_profile_id``
    is None in the strict default and the explicitly configured single
    Profile in the temporary Supabase audience-compatibility mode.
    """
    with application_span(_MCP_ADMISSION_TRACER_SCOPE, _MCP_ADMIT_SPAN_NAME) as span:
        annotate_span(span, operation=_MCP_ADMIT_SPAN_NAME)
        try:
            verified = verifier.verify_with_claims(token, require_audience=False)
        except SupabaseAccessTokenRejectedError as exc:
            raise AuthenticationError(
                "authentication failed: the access token is not valid"
            ) from exc
        except SupabaseJwksOutcomeUnknownError as exc:
            raise ExternalOperationUncertainError(
                "admission is temporarily unavailable: the identity provider "
                "signing-key source could not be reached"
            ) from exc
        except SupabaseJwksUnavailableError as exc:
            raise ExternalOperationUncertainError(
                "admission is temporarily unavailable: the identity provider "
                "signing-key source rejected the lookup"
            ) from exc

        claims = verified.claims
        resource_bound = _audience_identifies_resource(claims, resource_url)
        if compat_profile_id is None:
            # Strict mode (default): the exact configured MCP resource in the
            # verified audience, no generic-audience fallback.
            if not resource_bound:
                raise AuthenticationError(
                    "authentication failed: the access token is not bound to this MCP resource"
                )
        else:
            # Temporary Supabase audience-compatibility mode (explicit
            # operator opt-in, single Profile): additionally accept the
            # issuer's exact ordinary generic audience for the configured
            # Profile only. Every other generic audience stays rejected.
            if not resource_bound and not _audience_is_ordinary(claims, ordinary_audience):
                raise AuthenticationError(
                    "authentication failed: the access token is not bound to this MCP resource"
                )
            if verified.principal.user_id != compat_profile_id:
                # Checked BEFORE any Profile creation or business action: a
                # rejected subject never bootstraps a Profile.
                raise AuthenticationError(
                    "authentication failed: the access token subject is not "
                    "admitted to this MCP resource"
                )

        oauth_client_id, session_id = _require_oauth_client_identity(claims)
        _require_live_session(
            pool,
            session_id=session_id,
            user_id=verified.principal.user_id,
            oauth_client_id=oauth_client_id,
        )

        try:
            profile = ensure_profile(pool, profile_id=verified.principal.user_id)
        except psycopg.errors.ForeignKeyViolation as exc:
            # The same fail-closed account-identity boundary as ordinary
            # authentication: never re-create an application identity whose
            # Supabase Auth user is gone.
            raise AuthenticationError(
                "authentication failed: the account backing this session no longer exists"
            ) from exc

        return McpAdmission(
            principal=verified.principal,
            profile=profile,
            oauth_client_id=oauth_client_id,
            session_id=session_id,
            resource_bound=resource_bound,
        )


def _audience_members(claims: dict[str, object]) -> tuple[object, ...] | None:
    """The verified ``aud`` claim's members, or None when it is absent/invalid."""
    aud = claims.get("aud")
    if isinstance(aud, str):
        return (aud,)
    if isinstance(aud, list) and all(isinstance(member, str) for member in aud):
        return tuple(aud)
    return None


def _audience_identifies_resource(claims: dict[str, object], resource_url: str) -> bool:
    """Whether the verified audience identifies the exact configured resource.

    Exact string equality on an audience member — the configured resource URL
    is never normalized, and the token's audience is never mutated into a
    resource binding it did not carry.
    """
    members = _audience_members(claims)
    return members is not None and resource_url in members


def _audience_is_ordinary(claims: dict[str, object], ordinary_audience: str) -> bool:
    """Whether the verified audience is exactly the issuer's ordinary audience.

    As a string or its sole audience member only: a multi-audience token that
    merely includes the ordinary audience among others is not the qualified
    compatibility shape.
    """
    members = _audience_members(claims)
    if members is None or len(members) != 1:
        return False
    return members[0] == ordinary_audience


def _require_oauth_client_identity(
    claims: dict[str, object],
) -> tuple[UUID, UUID]:
    """Require the well-formed OAuth client identity of a genuine client token.

    A genuine OAuth client access token carries a signed OAuth client UUID
    and session UUID. Supabase Auth binds the token's ``client_id`` claim to
    the OAuth client's primary UUID identity. An ID token, a browser session
    token, a static key, or a token with malformed client-identity claims is
    never an MCP credential.
    """
    try:
        oauth_client_id = UUID(str(claims.get("client_id")))
    except (TypeError, ValueError) as exc:
        raise AuthenticationError(
            "authentication failed: the access token is not an OAuth client "
            "credential for this MCP resource"
        ) from exc
    try:
        session_id = UUID(str(claims.get("session_id")))
    except (TypeError, ValueError) as exc:
        raise AuthenticationError(
            "authentication failed: the access token is not an OAuth client "
            "credential for this MCP resource"
        ) from exc
    return oauth_client_id, session_id


def _require_live_session(
    pool: DatabasePool,
    *,
    session_id: UUID,
    user_id: UUID,
    oauth_client_id: UUID,
) -> None:
    """Require the positive live-session observation from Supabase Auth.

    Supabase Auth remains the authority for revocation. A confirmed-absent
    lookup is a revoked, superseded, expired, or never-existent session: not
    admitted even though the JWT signature and expiry remain valid. An
    infrastructure failure of the authoritative lookup denies admission as
    the external-operation vocabulary — the credential is never represented
    as revoked, and nothing about the failure is cached.
    """
    try:
        lookup = lookup_live_oauth_session(
            pool,
            session_id=session_id,
            user_id=user_id,
            oauth_client_id=oauth_client_id,
        )
    except psycopg.Error as exc:
        raise ExternalOperationUncertainError(
            "admission is temporarily unavailable: the session authority could not be consulted"
        ) from exc
    if lookup is not SupabaseOAuthSessionLookup.LIVE:
        raise AuthenticationError(
            "authentication failed: the access token's OAuth session is not currently valid"
        )
