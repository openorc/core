"""Tests for the concurrent Workspace SSE subscription capacity (issue #429).

Route-level coverage driven by a deterministic fake of the G4a listener
delivery interface at the lifespan seam: per-Profile (429) and per-process
(503) capacity refusal strictly before any listener consumer registration
or telemetry allocation, capacity release on normal stream termination, on
the raced-loss setup-failure path, and — the review-mandated boundary —
actual resource cleanup and capacity recovery when the stream's ASGI call
exits before body iteration ever starts.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import Request
from fastapi.testclient import TestClient
from starlette.types import Message

import openorc.api.app as app_module
from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.dependencies.authentication import AuthenticatedSession
from openorc.api.routers import workspace_stream as stream_router
from openorc.domain.ownership import Profile
from openorc.notifications.listener import (
    NotificationConsumerRegistration,
    NotificationDeliveryLost,
)
from openorc.observability import shutdown_observability
from openorc.workers.invocation import (
    LateBoundDetachedTurnObserver,
    LateBoundProcessSubmitter,
    OperationDependencies,
)

_OBSERVED = datetime(2026, 12, 2, 11, 0, 0, tzinfo=UTC)


class FakeNotificationListener:
    """Deterministic fake of the G4a delivery interface at the lifespan seam."""

    def __init__(self, *, ready: bool = True, burst_on_register: list[Any] | None = None) -> None:
        self._ready = ready
        self.generation_value = 1
        self.consumers: list[Any] = []
        self.unregistered: list[Any] = []
        self.burst_on_register = list(burst_on_register or [])

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    @property
    def ready(self) -> bool:
        return self._ready

    @property
    def generation(self) -> int:
        return self.generation_value

    def register_consumer(self, callback: Any) -> NotificationConsumerRegistration:
        self.consumers.append(callback)
        registration = NotificationConsumerRegistration(
            consumer_id=len(self.consumers), generation=self.generation_value
        )
        for event in self.burst_on_register:
            callback(event)
        return registration

    def unregister_consumer(self, registration: Any) -> None:
        self.unregistered.append(registration)


@pytest.fixture()
def owner_profile() -> Profile:
    return Profile(id=uuid.uuid4(), created_at=_OBSERVED)


def _session(profile: Profile, *, expires_at: datetime) -> AuthenticatedSession:
    return AuthenticatedSession(profile=profile, expires_at=expires_at)


_LIVE = datetime(2099, 1, 1, tzinfo=UTC)
_EXPIRED = datetime(2020, 1, 1, tzinfo=UTC)


@contextmanager
def _stream_client(
    monkeypatch: pytest.MonkeyPatch,
    settings: Any,
    session: AuthenticatedSession,
    listener: FakeNotificationListener,
) -> Iterator[tuple[TestClient, Any]]:
    """Serve the app once with the fake listener bound at the lifespan seam."""
    monkeypatch.setattr(app_module, "_build_notification_listener", lambda _settings: listener)
    monkeypatch.setattr(
        app_module,
        "build_default_operation_dependencies",
        lambda settings: OperationDependencies(
            settings=settings,
            continuation_submitter_provider=LateBoundProcessSubmitter(),
            detached_turn_observer_provider=LateBoundDetachedTurnObserver(),
        ),
        raising=True,
    )
    app = create_app(settings)
    app.dependency_overrides[authentication_dependency.authenticated_session] = lambda: session
    with TestClient(app) as client:
        yield client, app
    shutdown_observability()


def _revalidation_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        stream_router.workspace_stream,
        "revalidate_workspace_stream_access",
        lambda pool, *, profile_id, workspace_id: None,
    )


# --- Capacity refusal and release through the served route ---------------------


def test_profile_capacity_is_refused_before_any_listener_or_telemetry_allocation(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any, owner_profile: Profile
) -> None:
    settings = settings_factory(api_max_sse_subscriptions_per_profile=1)
    listener = FakeNotificationListener()
    _revalidation_seam(monkeypatch)
    workspace_id = uuid.uuid4()
    with _stream_client(
        monkeypatch, settings, _session(owner_profile, expires_at=_LIVE), listener
    ) as (client, app):
        # A held subscription for the same Profile across Workspaces.
        held = app.state.workspace_stream_capacity.acquire(owner_profile.id)
        response = client.get(f"/api/v1/workspaces/{workspace_id}/stream")

        assert response.status_code == 429
        # Refused strictly before the listener consumer was registered.
        assert listener.consumers == []
        assert listener.unregistered == []

        # Release the held slot; the same Profile subscribes again and the
        # stream terminates immediately on its already-expired credential.
        held.release()
        expired = _session(owner_profile, expires_at=_EXPIRED)
        app.dependency_overrides[authentication_dependency.authenticated_session] = (
            lambda: expired
        )
        recovered = client.get(f"/api/v1/workspaces/{workspace_id}/stream")
        assert recovered.status_code == 200


def test_process_capacity_is_refused_as_503_before_any_allocation(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any, owner_profile: Profile
) -> None:
    settings = settings_factory(api_max_sse_subscriptions_per_process=1)
    listener = FakeNotificationListener()
    _revalidation_seam(monkeypatch)
    workspace_id = uuid.uuid4()
    with _stream_client(
        monkeypatch, settings, _session(owner_profile, expires_at=_LIVE), listener
    ) as (client, app):
        # Another Profile holds the process's one slot.
        held = app.state.workspace_stream_capacity.acquire(uuid.uuid4())
        response = client.get(f"/api/v1/workspaces/{workspace_id}/stream")

        assert response.status_code == 503
        assert listener.consumers == []
        held.release()


def test_capacity_is_released_when_the_stream_terminates_normally(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any, owner_profile: Profile
) -> None:
    settings = settings_factory(api_max_sse_subscriptions_per_profile=1)
    listener = FakeNotificationListener()
    _revalidation_seam(monkeypatch)
    workspace_id = uuid.uuid4()
    with _stream_client(
        monkeypatch, settings, _session(owner_profile, expires_at=_EXPIRED), listener
    ) as (client, app):
        response = client.get(f"/api/v1/workspaces/{workspace_id}/stream")
        assert response.status_code == 200

        # The reservation was held for the subscription lifetime and released
        # at termination: exactly one unregistration, capacity recovered.
        assert len(listener.unregistered) == 1
        recovered = app.state.workspace_stream_capacity.acquire(owner_profile.id)
        recovered.release()


def test_the_raced_loss_setup_failure_releases_capacity(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any, owner_profile: Profile
) -> None:
    settings = settings_factory(api_max_sse_subscriptions_per_profile=1)
    listener = FakeNotificationListener(
        burst_on_register=[NotificationDeliveryLost(generation=1)]
    )
    _revalidation_seam(monkeypatch)
    workspace_id = uuid.uuid4()
    with _stream_client(
        monkeypatch, settings, _session(owner_profile, expires_at=_LIVE), listener
    ) as (client, app):
        # The loss lands between the registration and the post-registration
        # recheck: the setup fails closed after the reservation.
        response = client.get(f"/api/v1/workspaces/{workspace_id}/stream")
        assert response.status_code == 503
        assert len(listener.unregistered) == 1

        # The failed setup released the whole owned bundle: capacity recovered.
        recovered = app.state.workspace_stream_capacity.acquire(owner_profile.id)
        recovered.release()


# --- The review-mandated cleanup boundary ---------------------------------------


def test_resources_are_released_when_stream_iteration_never_starts(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any, owner_profile: Profile
) -> None:
    """The ASGI call exits before body iteration: every owned resource releases.

    Per-Profile capacity is configured to ONE, so the post-scenario
    acquisition genuinely proves the reservation was released (a leaked
    reservation would refuse it). The optional telemetry engine is included,
    and teardown is verified against the existing mechanisms: the listener
    consumer unregistration, the subscription closure, and the engine's
    non-blocking ``close``.
    """
    settings = settings_factory(api_max_sse_subscriptions_per_profile=1)
    listener = FakeNotificationListener()
    app = create_app(settings)
    app.state.notification_listener = listener
    monkeypatch.setattr(stream_router, "get_database_pool", lambda settings: object())
    _revalidation_seam(monkeypatch)

    def _authorize(pool: Any, *, profile_id: Any, workspace_id: Any, task_id: Any) -> None:
        return None

    monkeypatch.setattr(
        stream_router.workspace_stream, "authorize_workspace_stream_task", _authorize
    )

    # Observe teardown through the real classes: record the created
    # subscription, its closure, and the engine's existing non-blocking close.
    subscriptions: list[Any] = []
    closures: list[bool] = []
    real_subscription_cls = stream_router.WorkspaceStreamSubscription

    class _RecordingSubscription(real_subscription_cls):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            subscriptions.append(self)

        def mark_closed(self) -> None:
            super().mark_closed()
            closures.append(True)

    engine_closes: list[bool] = []
    real_engine_cls = stream_router.workspace_stream.WorkspaceStreamTelemetryEngine

    class _RecordingEngine(real_engine_cls):
        def close(self) -> None:
            engine_closes.append(True)
            super().close()

    monkeypatch.setattr(stream_router, "WorkspaceStreamSubscription", _RecordingSubscription)
    monkeypatch.setattr(
        stream_router.workspace_stream, "WorkspaceStreamTelemetryEngine", _RecordingEngine
    )

    session = _session(owner_profile, expires_at=_LIVE)
    request = Request(
        {"type": "http", "app": app, "state": {}, "query_string": b"", "headers": []}
    )
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()

    async def receive() -> dict[str, Any]:
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        # Deterministically prevent body iteration: the ASGI send fails
        # before the response body can ever start.
        raise RuntimeError("simulated transport failure before iteration")

    async def scenario() -> None:
        response = await stream_router.stream_workspace_updates(
            request=request,
            session=session,
            workspace_id=workspace_id,
            telemetry_task_id=task_id,
        )
        with pytest.raises(RuntimeError):
            await response(
                {
                    "type": "http",
                    "method": "GET",
                    "path": "/x",
                    "headers": [],
                    "query_string": b"",
                },
                receive,
                send,
            )

    asyncio.run(scenario())

    # The full owned bundle was released despite no iteration: the listener
    # consumer was unregistered, the subscription was closed, the existing
    # telemetry teardown mechanism ran, and — with per-Profile capacity of
    # one — the reservation was genuinely released.
    assert len(listener.unregistered) == 1
    assert len(subscriptions) == 1
    assert closures == [True]
    assert engine_closes == [True]
    registry = app.state.workspace_stream_capacity
    recovered = registry.acquire(owner_profile.id)
    recovered.release()

