"""Deterministic tests for the MCP admission service (issue #525).

The admission service composes the REAL Supabase Auth verifier (deterministic
ES256 fixture keys served by the in-memory JWKS fake, exactly like the
verifier's own tests) with the MCP audience/kind policy and the session
validity seam. The session lookup and Profile bootstrap are monkeypatched at
the service's import boundary with recording fakes, so each case proves the
admission policy itself — strict versus compatibility audience handling,
oAuth client credential-kind requirements, revocation semantics, and the
no-bootstrap-before-subject-check ordering — without re-proving the JWT
verification matrix or the persistence layers again.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4

import psycopg.errors
import pytest

from openorc.adapters.supabase import SupabaseAccessTokenVerifier
from openorc.domain.ownership import Profile
from openorc.persistence.auth_sessions import SupabaseOAuthSessionLookup
from openorc.services.errors import AuthenticationError, ExternalOperationUncertainError
from openorc.services.mcp_admission import admit_mcp_access_token
from tests.test_adapters_supabase_auth import (
    _base_claims,
    _ec_private_key,
    _jwk_entry,
    _sign,
    _verifier,
)

RESOURCE = "https://mcp.example.com/mcp"
CLIENT_ID = "8f2f2a52-6d63-4f88-a0f4-4a08e2f88e07"
# Supabase Auth binds the signed client_id claim to the client table's primary UUID identity.
CLIENT_UUID = UUID(CLIENT_ID)


class _FakePool:
    """Sentinel pool: the patched seams below are the only data access."""


class SessionAuthorityFake:
    """Recording stand-in for the Supabase session lookup seam."""

    def __init__(
        self,
        outcome: SupabaseOAuthSessionLookup = SupabaseOAuthSessionLookup.LIVE,
        error: Exception | None = None,
    ) -> None:
        self._outcome = outcome
        self._error = error
        self.calls: list[tuple[UUID, UUID, UUID]] = []

    def __call__(self, pool: Any, *, session_id: UUID, user_id: UUID, oauth_client_id: UUID):
        self.calls.append((session_id, user_id, oauth_client_id))
        if self._error is not None:
            raise self._error
        return self._outcome


class EnsureProfileFake:
    """Recording stand-in for the Profile bootstrap seam."""

    def __init__(self, error: Exception | None = None) -> None:
        self._error = error
        self.calls: list[UUID] = []

    def __call__(self, pool: Any, *, profile_id: UUID) -> Profile:
        self.calls.append(profile_id)
        if self._error is not None:
            raise self._error
        return Profile(id=profile_id, created_at=datetime(2026, 12, 18, tzinfo=UTC))


def _client_token(
    *,
    aud: Any,
    subject: UUID | None = None,
    with_client_id: bool = True,
    with_session_id: bool = True,
) -> tuple[SupabaseAccessTokenVerifier, str]:
    """Mint a signed OAuth-client access token with the given audience shape."""
    claims = _base_claims()
    if subject is not None:
        claims["sub"] = str(subject)
    claims["aud"] = aud
    if with_client_id:
        claims["client_id"] = CLIENT_ID
    if with_session_id:
        claims["session_id"] = str(uuid4())
    key = _ec_private_key()
    verifier = _verifier([_jwk_entry(key, "key-1", "ES256")])
    return verifier, _sign(key, claims)


def _admit(
    verifier: SupabaseAccessTokenVerifier,
    token: str,
    *,
    compat_profile_id: UUID | None = None,
    session_authority: SessionAuthorityFake | None = None,
    ensure_profile: EnsureProfileFake | None = None,
    monkeypatch: pytest.MonkeyPatch,
):
    authority = session_authority if session_authority is not None else SessionAuthorityFake()
    bootstrap = ensure_profile if ensure_profile is not None else EnsureProfileFake()
    import openorc.services.mcp_admission as admission

    monkeypatch.setattr(admission, "lookup_live_oauth_session", authority)
    monkeypatch.setattr(admission, "ensure_profile", bootstrap)
    return (
        admit_mcp_access_token(
            cast(Any, _FakePool()),
            verifier,
            token=token,
            resource_url=RESOURCE,
            ordinary_audience="authenticated",
            compat_profile_id=compat_profile_id,
        ),
        authority,
        bootstrap,
    )


def test_strict_resource_bound_token_is_admitted(monkeypatch: pytest.MonkeyPatch) -> None:
    verifier, token = _client_token(aud=RESOURCE)

    admission, authority, bootstrap = _admit(verifier, token, monkeypatch=monkeypatch)

    assert admission.oauth_client_id == CLIENT_UUID
    assert admission.resource_bound is True
    assert admission.profile.id == admission.principal.user_id
    assert len(authority.calls) == 1
    assert authority.calls[0][1] == admission.principal.user_id
    assert authority.calls[0][2] == CLIENT_UUID
    assert bootstrap.calls == [admission.principal.user_id]


def test_strict_accepts_the_resource_as_a_list_audience_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud=[RESOURCE, "other-audience"])

    admission, _, _ = _admit(verifier, token, monkeypatch=monkeypatch)

    assert admission.resource_bound is True


def test_strict_rejects_the_generic_audience(monkeypatch: pytest.MonkeyPatch) -> None:
    verifier, token = _client_token(aud="authenticated")

    with pytest.raises(AuthenticationError, match="not bound to this MCP resource"):
        _admit(verifier, token, monkeypatch=monkeypatch)


def test_compat_accepts_the_configured_profile_with_the_ordinary_audience(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = uuid4()
    verifier, token = _client_token(aud="authenticated", subject=subject)

    admission, _, bootstrap = _admit(
        verifier,
        token,
        compat_profile_id=subject,
        monkeypatch=monkeypatch,
    )

    assert admission.profile.id == subject
    assert admission.resource_bound is False
    assert admission.principal.user_id == subject
    assert bootstrap.calls == [subject]


def test_compat_accepts_the_ordinary_audience_only_as_sole_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = uuid4()
    verifier, token = _client_token(aud=["authenticated", "other"], subject=subject)

    with pytest.raises(AuthenticationError, match="not bound to this MCP resource"):
        _admit(verifier, token, compat_profile_id=subject, monkeypatch=monkeypatch)


def test_compat_still_admits_a_genuinely_resource_bound_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Even in compatibility mode, admission is limited to the configured
    # Profile — a genuinely resource-bound token from the same issuer is
    # admitted only for that Profile's subject.
    subject = uuid4()
    verifier, token = _client_token(aud=RESOURCE, subject=subject)

    admission, _, bootstrap = _admit(
        verifier,
        token,
        compat_profile_id=subject,
        monkeypatch=monkeypatch,
    )

    assert admission.resource_bound is True
    assert admission.profile.id == subject
    assert bootstrap.calls == [subject]


def test_compat_rejects_a_foreign_subject_before_any_bootstrap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud="authenticated", subject=uuid4())
    bootstrap = EnsureProfileFake()

    with pytest.raises(AuthenticationError, match="not admitted"):
        _admit(
            verifier,
            token,
            compat_profile_id=uuid4(),
            ensure_profile=bootstrap,
            monkeypatch=monkeypatch,
        )

    assert bootstrap.calls == []  # no Profile was created for the rejected subject


def test_compat_rejects_other_generic_audiences(monkeypatch: pytest.MonkeyPatch) -> None:
    subject = uuid4()
    verifier, token = _client_token(aud="anonymous", subject=subject)

    with pytest.raises(AuthenticationError, match="not bound to this MCP resource"):
        _admit(verifier, token, compat_profile_id=subject, monkeypatch=monkeypatch)


def test_a_browser_session_token_without_client_identity_is_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud=RESOURCE, with_client_id=False)

    with pytest.raises(AuthenticationError, match="not an OAuth client credential"):
        _admit(verifier, token, monkeypatch=monkeypatch)


def test_a_malformed_session_claim_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    key = _ec_private_key()
    verifier = _verifier([_jwk_entry(key, "key-1", "ES256")])
    claims = _base_claims()
    claims.update({"aud": RESOURCE, "client_id": CLIENT_ID, "session_id": "not-a-uuid"})
    token = _sign(key, claims)

    with pytest.raises(AuthenticationError, match="not an OAuth client credential"):
        _admit(verifier, token, monkeypatch=monkeypatch)


def test_a_revoked_or_missing_session_is_not_admitted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud=RESOURCE)
    authority = SessionAuthorityFake(outcome=SupabaseOAuthSessionLookup.NOT_LIVE)

    with pytest.raises(AuthenticationError, match="OAuth session is not currently valid"):
        _admit(verifier, token, session_authority=authority, monkeypatch=monkeypatch)

    assert len(authority.calls) == 1  # the live-session observation ran


def test_a_session_authority_outage_fails_closed_as_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud=RESOURCE)
    authority = SessionAuthorityFake(error=psycopg.errors.OperationalError("db gone"))

    with pytest.raises(ExternalOperationUncertainError, match="session authority"):
        _admit(verifier, token, session_authority=authority, monkeypatch=monkeypatch)


def test_a_deleted_auth_user_is_translated_to_authentication_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verifier, token = _client_token(aud=RESOURCE)
    bootstrap = EnsureProfileFake(
        error=psycopg.errors.ForeignKeyViolation("profiles_id_auth_users_fk")
    )

    with pytest.raises(AuthenticationError, match="no longer exists"):
        _admit(verifier, token, ensure_profile=bootstrap, monkeypatch=monkeypatch)
