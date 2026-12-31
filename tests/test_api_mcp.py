"""Deterministic tests for the MCP transport surface (issue #525).

The tests drive the ACTUAL composed application (``create_app`` with the
MCP surface built from the qualified SDK) over real HTTP via the test
client, with only the external-world edges made deterministic: the Supabase
Auth verifier is bound to an in-memory JWKS serving locally generated ES256
keys, the session-authority lookup and Profile bootstrap are recorded fakes
at the admission service's import boundary, and the lifespan's notification
listener uses the established module-level fake seam. The wire behavior —
protocol negotiation, the OAuth protected-resource metadata, the Bearer
challenge, the strict/compatibility audience policy, credential-kind
separation, host/origin and body bounds, and route isolation — is the real
SDK-plus-Core integration behavior.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi.testclient import TestClient
from mcp_types import CLIENT_CAPABILITIES_META_KEY, PROTOCOL_VERSION_META_KEY

from openorc.adapters.supabase import SupabaseAccessTokenVerifier
from openorc.api import app as app_module
from openorc.api.app import create_app
from openorc.config import Settings
from openorc.domain.ownership import Profile
from tests.conftest import install_startup_recovery_dependencies
from tests.test_adapters_supabase_auth import FakeJwksClient, _jwk_entry

PROJECT_URL = "https://issuer.example.com"
ISSUER = PROJECT_URL + "/auth/v1"
RESOURCE = "https://mcp.example.com/mcp"
MODERN_PROTOCOL_VERSION = "2026-07-28"
# Supabase Auth binds the signed client_id claim to the client table's primary
# UUID identity (upstream removed the separate text column).
CLIENT_ID = "8f2f2a52-6d63-4f88-a0f4-4a08e2f88e07"
LEGACY_PROTOCOL_VERSION = "2025-06-18"


class FakeNotificationListener:
    """The established deterministic lifespan seam (issue #397)."""

    def __init__(self) -> None:
        self.start_calls = 0
        self.stop_calls = 0
        self.consumer_callbacks: list[Any] = []

    def start(self) -> None:
        self.start_calls += 1

    def stop(self) -> None:
        self.stop_calls += 1

    def register_consumer(self, callback: Any) -> Any:
        self.consumer_callbacks.append(callback)
        return (len(self.consumer_callbacks), 0)

    def unregister_consumer(self, registration: Any) -> None:
        return None


class FakeDeliveryEngine:
    """The deterministic delivery-engine lifespan seam (issue #529)."""

    def __init__(self) -> None:
        self.start_calls = 0
        self.dispose_calls = 0

    def start(self) -> None:
        self.start_calls += 1

    def dispose(self) -> None:
        self.dispose_calls += 1


class FakeSessionAuthority:
    """Recording stand-in for the Supabase session lookup seam."""

    def __init__(self, live: bool = True) -> None:
        self._live = live
        self.calls: list[tuple[str, str, str]] = []

    def __call__(self, pool: Any, *, session_id: UUID, user_id: UUID, oauth_client_id: str):
        from openorc.persistence.auth_sessions import SupabaseOAuthSessionLookup

        self.calls.append((str(session_id), str(user_id), str(oauth_client_id)))
        return (
            SupabaseOAuthSessionLookup.LIVE if self._live else SupabaseOAuthSessionLookup.NOT_LIVE
        )


class FakeProfileBootstrap:
    """Recording stand-in for the Profile bootstrap seam."""

    def __init__(self) -> None:
        self.calls: list[UUID] = []

    def __call__(self, pool: Any, *, profile_id: UUID) -> Profile:
        self.calls.append(profile_id)
        return Profile(id=profile_id, created_at=datetime(2026, 12, 18, tzinfo=UTC))


def _fixture_key_and_verifier() -> tuple[ec.EllipticCurvePrivateKey, SupabaseAccessTokenVerifier]:
    key = ec.generate_private_key(ec.SECP256R1())
    verifier = SupabaseAccessTokenVerifier(
        project_url=PROJECT_URL,
        audience="authenticated",
        jwks_client=FakeJwksClient([_jwk_entry(key, "key-1", "ES256")]),
    )
    return key, verifier


def _sign(key: ec.EllipticCurvePrivateKey, claims: dict[str, Any]) -> str:
    return jwt.encode(claims, key, algorithm="ES256", headers={"kid": "key-1"})


def _client_token(
    key: ec.EllipticCurvePrivateKey,
    *,
    aud: Any,
    subject: UUID | None = None,
    with_client_id: bool = True,
) -> str:
    claims: dict[str, Any] = {
        "iss": ISSUER,
        "sub": str(subject or uuid4()),
        "aud": aud,
        "role": "authenticated",
        "exp": int(time.time()) + 300,
        "iat": int(time.time()),
        "session_id": str(uuid4()),
        "is_anonymous": False,
        "app_metadata": {"provider": "github", "providers": ["github"]},
    }
    if with_client_id:
        claims["client_id"] = CLIENT_ID
    return _sign(key, claims)


def _install_seams(
    monkeypatch: pytest.MonkeyPatch,
    *,
    settings: Settings,
    verifier: SupabaseAccessTokenVerifier,
    live_session: bool = True,
) -> tuple[FakeSessionAuthority, FakeProfileBootstrap]:
    """Make every external-world edge of the composed app deterministic."""
    import openorc.api.mcp.surface as surface
    import openorc.services.mcp_admission as admission

    monkeypatch.setattr(surface, "_supabase_verifier_for", lambda settings: verifier)
    monkeypatch.setattr(surface, "get_database_pool", lambda settings: object())
    authority = FakeSessionAuthority(live=live_session)
    bootstrap = FakeProfileBootstrap()
    monkeypatch.setattr(admission, "lookup_live_oauth_session", authority)
    monkeypatch.setattr(admission, "ensure_profile", bootstrap)
    listener = FakeNotificationListener()
    monkeypatch.setattr(app_module, "_build_notification_listener", lambda settings: listener)
    # The delivery engine (issue #529) is a startup dependency too: bound
    # deterministically so no engine threads or database pool are started.
    monkeypatch.setattr(
        app_module,
        "_build_mcp_event_delivery_engine",
        lambda settings, listener: FakeDeliveryEngine(),
    )
    # The lifespan's startup dependencies (issue #257/#316 recovery passes)
    # are bound deterministically: without this the startup recovery would
    # acquire a real pool connection against unavailable infrastructure.
    install_startup_recovery_dependencies(monkeypatch, settings)
    return authority, bootstrap


def _mcp_client(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
    *,
    live_session: bool = True,
    **settings_overrides: Any,
) -> tuple[TestClient, ec.EllipticCurvePrivateKey, FakeSessionAuthority, FakeProfileBootstrap]:
    """Build the enabled-MCP application with deterministic edges, ready to serve."""
    key, verifier = _fixture_key_and_verifier()
    settings = settings_factory(
        supabase_url=PROJECT_URL,
        mcp_resource_url=RESOURCE,
        **settings_overrides,
    )
    authority, bootstrap = _install_seams(
        monkeypatch, settings=settings, verifier=verifier, live_session=live_session
    )
    app = create_app(settings)
    client = TestClient(app, base_url="https://mcp.example.com")
    return client, key, authority, bootstrap


def _modern_discover(request_id: int = 1) -> dict[str, Any]:
    """A representative modern-era request.

    The 2026-07-28 revision removed the handshake-era ``ping`` from the
    client-request surface; ``server/discover`` is the revision's own
    capability-negotiation request and the SDK server answers it by default.
    """
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "server/discover",
        "params": {
            "_meta": {
                PROTOCOL_VERSION_META_KEY: MODERN_PROTOCOL_VERSION,
                CLIENT_CAPABILITIES_META_KEY: {},
            }
        },
    }


def _modern_headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "MCP-Protocol-Version": MODERN_PROTOCOL_VERSION,
        "MCP-Method": "server/discover",
    }


def _legacy_initialize() -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": LEGACY_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": "legacy-client", "version": "0.0.0"},
        },
    }


def test_mcp_disabled_by_default_leaves_the_application_unchanged(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = settings_factory()
    # The lifespan's F11/F12 startup-recovery passes are bound deterministically
    # (no-candidates scripted pool); the disabled-transport route surface is
    # the subject here.
    install_startup_recovery_dependencies(monkeypatch, settings)
    app = create_app(settings)
    paths = {getattr(route, "path", "") for route in app.routes}
    assert "/mcp" not in paths
    assert "/.well-known/oauth-protected-resource/mcp" not in paths

    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        assert client.post("/mcp", json=_modern_discover()).status_code == 404


def test_metadata_and_bearer_challenge_identify_the_resource_and_issuer(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    with client:
        metadata = client.get("/.well-known/oauth-protected-resource/mcp")
        assert metadata.status_code == 200
        body = metadata.json()
        assert body["resource"] == RESOURCE
        assert body["authorization_servers"] == [ISSUER]

        challenge = client.post("/mcp", json=_modern_discover())
        assert challenge.status_code == 401
        www_authenticate = challenge.headers["www-authenticate"]
        assert www_authenticate.startswith("Bearer ")
        assert (
            'resource_metadata="https://mcp.example.com/.well-known/oauth-protected-resource/mcp"'
            in www_authenticate
        )


def test_modern_protocol_request_admits_a_resource_bound_token(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = uuid4()
    client, key, authority, bootstrap = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=subject)
    with client:
        response = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(token),
        )
    assert response.status_code == 200
    result = response.json()["result"]
    assert result["supportedVersions"] == [MODERN_PROTOCOL_VERSION]
    # The tools capability (issues #541/#542): the composed AX leaves'
    # registered catalog is the advertised capability; the catalog never
    # changes at runtime, so the listChanged flag is absent (False). The
    # official MCP Events extension (issue #544) is advertised beside it
    # with its empty settings object (no list-change notifications).
    assert result["capabilities"] == {
        "tools": {"listChanged": False},
        "extensions": {"io.modelcontextprotocol/events": {}},
    }
    assert result["instructions"].startswith("OpenOrc is a Cline-first")
    # The advisory Workspace-event-subscription lifecycle guidance (issue
    # #614) is advertised through the same standard instructions field.
    assert (
        "For ongoing Workspace monitoring, prefer persistent Workspace-scoped "
        "event subscriptions. Reuse existing subscription identities when "
        "renewing and maintain them across individual Task lifecycles. "
        "Unsubscribe when monitoring is no longer needed. Use Task-specific "
        "subscriptions when monitoring an individual Task is explicitly "
        "intended." in result["instructions"]
    )
    assert result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"] == "openorc"
    assert response.headers["content-type"].startswith("application/json")
    assert len(authority.calls) == 1
    assert authority.calls[0][2] == CLIENT_ID
    assert bootstrap.calls == [subject]


def test_representative_legacy_client_initializes_and_serves_a_request(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = uuid4()
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=subject)
    legacy = {"Authorization": f"Bearer {token}", "MCP-Protocol-Version": LEGACY_PROTOCOL_VERSION}
    with client:
        initialize = client.post("/mcp", json=_legacy_initialize(), headers=legacy)
        assert initialize.status_code == 200
        result = initialize.json()["result"]
        assert result["protocolVersion"] == LEGACY_PROTOCOL_VERSION
        assert result["serverInfo"]["name"] == "openorc"

        follow_up = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 2, "method": "ping"},
            headers=legacy,
        )
    assert follow_up.status_code == 200
    assert follow_up.json()["result"] == {}


def test_strict_mode_rejects_the_generic_audience_with_the_bearer_challenge(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, authority, bootstrap = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud="authenticated")
    with client:
        response = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(token),
        )
    assert response.status_code == 401
    assert "resource_metadata=" in response.headers["www-authenticate"]
    assert authority.calls == []
    assert bootstrap.calls == []


def test_compatibility_mode_admits_only_the_configured_profile(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = uuid4()
    client, key, _, bootstrap = _mcp_client(
        settings_factory, monkeypatch, mcp_supabase_compat_profile_id=subject
    )

    def headers_for(tok: str) -> dict[str, str]:
        return _modern_headers(tok)

    with client:
        admitted = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=headers_for(_client_token(key, aud="authenticated", subject=subject)),
        )
        foreign = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=headers_for(_client_token(key, aud="authenticated", subject=uuid4())),
        )
    assert admitted.status_code == 200
    assert bootstrap.calls == [subject]
    assert foreign.status_code == 401


def test_browser_session_token_is_denied_on_mcp(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    browser_token = _client_token(key, aud="authenticated", with_client_id=False)
    with client:
        response = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(browser_token),
        )
    assert response.status_code == 401


def test_a_revoked_or_missing_session_is_denied_despite_a_valid_signature(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, authority, bootstrap = _mcp_client(
        settings_factory, monkeypatch, live_session=False
    )
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(token),
        )
    assert response.status_code == 401
    assert len(authority.calls) == 1  # the authority was consulted
    assert bootstrap.calls == []  # no business action followed the refusal


def test_a_session_authority_outage_is_unavailable_not_revoked(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg.errors

    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)

    import openorc.services.mcp_admission as admission

    def outage(pool: Any, *, session_id: UUID, user_id: UUID, oauth_client_id: str):
        raise psycopg.errors.OperationalError("authority unreachable")

    monkeypatch.setattr(admission, "lookup_live_oauth_session", outage)
    with client:
        response = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(token),
        )
    assert response.status_code == 503
    assert "session authority" in response.json()["detail"]


def test_host_and_origin_protections_reject_foreign_values(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    headers = _modern_headers(token)
    with client:
        bad_host = client.post(
            "/mcp",
            json=_modern_discover(),
            headers={**headers, "Host": "evil.example.com"},
        )
        bad_origin = client.post(
            "/mcp",
            json=_modern_discover(),
            headers={**headers, "Origin": "https://evil.example.com"},
        )
    assert bad_host.status_code == 421
    assert bad_origin.status_code == 403


def test_oversized_request_bodies_are_refused_before_processing(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, authority, _ = _mcp_client(
        settings_factory, monkeypatch, api_max_request_body_bytes=1024
    )
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = client.post(
            "/mcp",
            content=b"x" * 2048,
            headers={
                **_modern_headers(token),
                "content-type": "application/json",
            },
        )
    assert response.status_code == 413


def test_the_shared_rate_limiter_charges_once_per_authenticated_admission(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(
        settings_factory, monkeypatch, api_rate_limit_requests_per_minute=1
    )
    token = _client_token(key, aud=RESOURCE)
    headers = _modern_headers(token)
    with client:
        first = client.post("/mcp", json=_modern_discover(), headers=headers)
        second = client.post("/mcp", json=_modern_discover(2), headers=headers)
    assert first.status_code == 200
    assert second.status_code == 429
    assert int(second.headers["retry-after"]) >= 1


def test_health_and_routes_registered_after_construction_stay_reachable(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    app: Any = client.app

    @app.get("/embedded-extension-route")
    def embedded_route() -> dict[str, bool]:
        return {"ok": True}

    with client:
        health = client.get("/healthz")
        embedded = client.get("/embedded-extension-route")
        mcp_request = client.post(
            "/mcp",
            json=_modern_discover(),
            headers=_modern_headers(token),
        )
    assert health.status_code == 200
    assert embedded.status_code == 200
    assert embedded.json() == {"ok": True}
    assert mcp_request.status_code == 200


def test_compatibility_mode_startup_diagnostics_identify_the_non_conformance(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    subject = uuid4()
    client, key, _, _ = _mcp_client(
        settings_factory,
        monkeypatch,
        mcp_supabase_compat_profile_id=subject,
    )
    with (
        caplog.at_level(logging.WARNING, logger="openorc"),
        client,
    ):
        pass  # the lifespan startup itself carries the diagnostic

    warnings = [record.message for record in caplog.records if record.levelno == logging.WARNING]
    assert any("audience-compatibility mode" in message for message in warnings)
    assert any("single operator-configured Profile" in message for message in warnings)
    # The diagnostic never carries the configured Profile identity.
    assert all(subject.hex not in message for message in warnings)

    strict_client, _, _, _ = _mcp_client(settings_factory, monkeypatch)
    caplog.clear()
    with (
        caplog.at_level(logging.WARNING, logger="openorc"),
        strict_client,
    ):
        pass

    assert not any("audience-compatibility mode" in record.message for record in caplog.records)
