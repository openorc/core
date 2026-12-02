"""Tests for the baseline authenticated request rate limit (issue #429).

Unit coverage of the process-local fixed-window limiter (allowance,
exhaustion, meaningful Retry-After, window recovery, Profile isolation,
fail-closed bounded saturation, concurrent atomicity) and transport coverage
through the real authenticated dependency seams with the authentication
service scripted at its seam: a throttled request never reaches the
route's effectful application service, and the accounting is shared across
the ``authenticated_profile`` and ``authenticated_session`` seams.
"""

from __future__ import annotations

import threading
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials
from fastapi.testclient import TestClient

from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.rate_limiting import (
    ProfileRequestRateLimited,
    ProfileRequestRateLimiter,
)
from openorc.domain.identity import AuthenticatedPrincipal
from openorc.domain.ownership import Profile
from openorc.services import github_refresh
from openorc.services.authentication import AuthenticatedUser
from openorc.services.errors import NotFoundError

_OBSERVED = datetime(2026, 12, 2, 11, 0, 0, tzinfo=UTC)


# --- Unit tests: the process-local limiter ------------------------------------


def test_allows_up_to_the_budget_then_rejects_with_meaningful_retry_after() -> None:
    limiter = ProfileRequestRateLimiter(2, clock=lambda: 1000.0)
    profile_id = uuid.uuid4()
    limiter.charge(profile_id)
    limiter.charge(profile_id)
    with pytest.raises(ProfileRequestRateLimited) as limited:
        limiter.charge(profile_id)
    assert 1 <= limited.value.retry_after_seconds <= 60


def test_retry_after_points_at_the_window_boundary() -> None:
    # now=1000.0: the window is [960, 1020); the boundary is 20s away.
    limiter = ProfileRequestRateLimiter(1, clock=lambda: 1000.0)
    profile_id = uuid.uuid4()
    limiter.charge(profile_id)
    with pytest.raises(ProfileRequestRateLimited) as limited:
        limiter.charge(profile_id)
    assert limited.value.retry_after_seconds == 20


def test_the_budget_recovers_at_the_next_window_boundary() -> None:
    clock = {"now": 1000.0}
    limiter = ProfileRequestRateLimiter(1, clock=lambda: clock["now"])
    profile_id = uuid.uuid4()
    limiter.charge(profile_id)
    with pytest.raises(ProfileRequestRateLimited):
        limiter.charge(profile_id)
    clock["now"] = 1060.0
    limiter.charge(profile_id)


def test_profiles_are_isolated() -> None:
    limiter = ProfileRequestRateLimiter(1, clock=lambda: 1000.0)
    first, second = uuid.uuid4(), uuid.uuid4()
    limiter.charge(first)
    with pytest.raises(ProfileRequestRateLimited):
        limiter.charge(first)
    limiter.charge(second)


def test_saturation_fails_closed_and_expired_entries_recover_capacity() -> None:
    limiter = ProfileRequestRateLimiter(1, max_tracked_profiles=2, clock=lambda: 1000.0)
    first, second, third = (uuid.uuid4() for _ in range(3))
    limiter.charge(first)
    limiter.charge(second)
    # No key slot can be reclaimed for a new Profile in the same window: the
    # limiter fails closed instead of silently disabling limiting.
    with pytest.raises(ProfileRequestRateLimited):
        limiter.charge(third)
    # Tracked Profiles still make their own admission decisions.
    with pytest.raises(ProfileRequestRateLimited):
        limiter.charge(first)
    # The next window expires the stale entries and capacity is recovered.
    recovered = ProfileRequestRateLimiter(1, max_tracked_profiles=2, clock=lambda: 1060.0)
    recovered.charge(first)
    recovered.charge(second)


def test_concurrent_charges_never_exceed_the_budget() -> None:
    limiter = ProfileRequestRateLimiter(50, clock=lambda: 1000.0)
    profile_id = uuid.uuid4()
    successes: list[int] = []
    failures: list[int] = []
    lock = threading.Lock()

    def worker() -> None:
        for _ in range(10):
            try:
                limiter.charge(profile_id)
                with lock:
                    successes.append(1)
            except ProfileRequestRateLimited:
                with lock:
                    failures.append(1)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)
    assert len(successes) == 50
    assert len(failures) == 50


@pytest.mark.parametrize("limit", [0, -3])
def test_non_positive_budgets_are_rejected_at_construction(limit: int) -> None:
    with pytest.raises(ValueError):
        ProfileRequestRateLimiter(limit)


# --- Transport tests: the real authenticated dependency seams -----------------


def _fake_user(profile_id: uuid.UUID) -> AuthenticatedUser:
    return AuthenticatedUser(
        principal=AuthenticatedPrincipal(
            user_id=profile_id, expires_at=datetime(2099, 1, 1, tzinfo=UTC)
        ),
        profile=Profile(id=profile_id, created_at=_OBSERVED),
    )


def _install_auth_seam(monkeypatch: pytest.MonkeyPatch, profile_id: uuid.UUID) -> None:
    """Script the #52 authentication boundary; the real dependencies run."""

    def _authenticate(pool: Any, verifier: Any, *, token: str) -> AuthenticatedUser:
        assert token
        return _fake_user(profile_id)

    monkeypatch.setattr(authentication_dependency, "authenticate", _authenticate)
    monkeypatch.setattr(authentication_dependency, "_verifier_for", lambda settings: object())
    monkeypatch.setattr(authentication_dependency, "get_database_pool", lambda settings: object())


def _script_refresh_status_service(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[uuid.UUID, uuid.UUID, uuid.UUID]]:
    """Record every effectful service invocation; each one answers 404."""
    calls: list[tuple[uuid.UUID, uuid.UUID, uuid.UUID]] = []

    def _service(
        pool: Any, *, profile_id: uuid.UUID, workspace_id: uuid.UUID, refresh_id: uuid.UUID
    ) -> Any:
        calls.append((profile_id, workspace_id, refresh_id))
        raise NotFoundError("the addressed subject does not exist in this workspace")

    monkeypatch.setattr(github_refresh, "get_workspace_github_refresh_for_owner", _service)
    return calls


def _patch_route_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    import openorc.api.routers.workspace_refresh as refresh_router

    monkeypatch.setattr(refresh_router, "get_database_pool", lambda settings: object())


_AUTH = {"Authorization": "Bearer test-token"}


def test_throttled_requests_never_reach_the_effectful_service(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any
) -> None:
    settings = settings_factory(
        supabase_url="https://supabase.example.com",
        api_rate_limit_requests_per_minute=2,
    )
    _install_auth_seam(monkeypatch, uuid.uuid4())
    _patch_route_pool(monkeypatch)
    calls = _script_refresh_status_service(monkeypatch)
    client = TestClient(create_app(settings))
    url = f"/api/v1/workspaces/{uuid.uuid4()}/refresh/{uuid.uuid4()}"

    first = client.get(url, headers=_AUTH)
    second = client.get(url, headers=_AUTH)
    assert first.status_code == 404
    assert second.status_code == 404
    third = client.get(url, headers=_AUTH)
    assert third.status_code == 429
    retry_after = third.headers.get("Retry-After")
    assert retry_after is not None and 1 <= int(retry_after) <= 60
    # The throttled request never invoked the route's effectful service.
    assert len(calls) == 2


def test_profile_isolation_keeps_other_profiles_admissible(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any
) -> None:
    settings = settings_factory(
        supabase_url="https://supabase.example.com",
        api_rate_limit_requests_per_minute=1,
    )
    _install_auth_seam(monkeypatch, uuid.uuid4())
    _patch_route_pool(monkeypatch)
    calls = _script_refresh_status_service(monkeypatch)
    client = TestClient(create_app(settings))
    url = f"/api/v1/workspaces/{uuid.uuid4()}/refresh/{uuid.uuid4()}"

    assert client.get(url, headers=_AUTH).status_code == 404
    assert client.get(url, headers=_AUTH).status_code == 429
    _install_auth_seam(monkeypatch, uuid.uuid4())
    assert client.get(url, headers=_AUTH).status_code == 404
    assert len(calls) == 2


def test_accounting_is_shared_across_both_authentication_seams(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any
) -> None:
    """One charge through ``authenticated_session`` exhausts ``authenticated_profile``."""
    settings = settings_factory(
        supabase_url="https://supabase.example.com",
        api_rate_limit_requests_per_minute=1,
    )
    profile_id = uuid.uuid4()
    _install_auth_seam(monkeypatch, profile_id)
    app = create_app(settings)
    request = Request(
        {"type": "http", "app": app, "state": {}, "query_string": b"", "headers": []}
    )
    credentials = HTTPAuthorizationCredentials(scheme="Bearer", credentials="token")

    session = authentication_dependency.authenticated_session(request, credentials)
    assert session.profile.id == profile_id
    with pytest.raises(HTTPException) as refused:
        authentication_dependency.authenticated_profile(request, credentials)
    assert refused.value.status_code == 429
    assert refused.value.headers is not None
    assert "Retry-After" in refused.value.headers
