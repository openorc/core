"""Tests for the thin Task telemetry snapshot transport (issue #424).

Route-level coverage of the HTTP mapping: the authenticated-Profile
dependency, the typed application-error mapping, and transport thinness —
the route delegates every decision to the patched application-service
boundary and maps the G5a neutral snapshot into the wire DTOs verbatim,
including preserved genuine zeros and honestly unknown facts for a session
that could not be read.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from openorc.adapters.agent_runtime.telemetry import (
    RuntimeTelemetrySnapshot,
    TelemetryAvailability,
    TelemetryFact,
    TelemetryFreshness,
    TelemetryUsage,
)
from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.routers import tasks as tasks_router
from openorc.domain.connections import WorkflowRole
from openorc.domain.ownership import Profile
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.services.errors import ConflictError, NotFoundError
from openorc.services.task_telemetry_projection import (
    TaskSessionTelemetry,
    TaskTelemetrySnapshotProjection,
)

_OBSERVED = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
_WORKSPACE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_PRODUCER_SESSION_ID = uuid.uuid4()
_REVIEWER_SESSION_ID = uuid.uuid4()

_URL = f"/api/v1/workspaces/{_WORKSPACE_ID}/tasks/{_TASK_ID}/telemetry"


def _producer_snapshot() -> RuntimeTelemetrySnapshot:
    return RuntimeTelemetrySnapshot(
        session_id="prod-1",
        connectivity=TelemetryFact(
            TelemetryAvailability.OBSERVED, "connected", TelemetryFreshness.FRESH
        ),
        health=TelemetryFact(TelemetryAvailability.UNKNOWN),
        work=TelemetryFact(TelemetryAvailability.OBSERVED, "working"),
        root_usage=TelemetryFact(
            TelemetryAvailability.OBSERVED, TelemetryUsage(input_tokens=0, cost_usd=0.0)
        ),
        aggregate_usage=TelemetryFact(
            TelemetryAvailability.OBSERVED,
            TelemetryUsage(input_tokens=12, output_tokens=34, cost_usd=0.0),
        ),
        reported_provider=TelemetryFact(TelemetryAvailability.OBSERVED, "cline"),
        reported_model=TelemetryFact(TelemetryAvailability.UNKNOWN),
        context_window_tokens=TelemetryFact(TelemetryAvailability.UNSUPPORTED),
        context_used_tokens=TelemetryFact(TelemetryAvailability.OBSERVED, 1024),
    )


def _projection() -> TaskTelemetrySnapshotProjection:
    return TaskTelemetrySnapshotProjection(
        task_id=_TASK_ID,
        sessions=(
            TaskSessionTelemetry(
                task_agent_session_id=_PRODUCER_SESSION_ID,
                role=WorkflowRole.PRODUCER,
                lifecycle_status=TaskSessionLifecycleStatus.READY,
                snapshot=_producer_snapshot(),
            ),
            TaskSessionTelemetry(
                task_agent_session_id=_REVIEWER_SESSION_ID,
                role=WorkflowRole.REVIEWER,
                lifecycle_status=TaskSessionLifecycleStatus.ENDED,
                snapshot=None,
            ),
        ),
    )


@pytest.fixture
def owner_profile() -> Profile:
    return Profile(id=uuid.uuid4(), created_at=_OBSERVED)


def _client(settings: Any, owner_profile: Profile) -> TestClient:
    app = create_app(settings)
    app.dependency_overrides[authentication_dependency.authenticated_profile] = lambda: (
        owner_profile
    )
    return TestClient(app)


@pytest.fixture
def telemetry_seam(monkeypatch: pytest.MonkeyPatch):
    """Patch the router module's service boundary with recorded doubles."""

    def _make(*, projection: Any = None, projection_error: Exception | None = None) -> Any:
        calls: dict[str, list[Any]] = {"factory": [], "projection": []}

        def _factory(pool: Any, **kwargs: Any) -> Any:
            calls["factory"].append({"pool": pool, **kwargs})
            return object()

        def _projection(pool: Any, **command: Any) -> Any:
            calls["projection"].append(command)
            if isinstance(projection_error, Exception):
                raise projection_error
            assert projection is not None
            return projection

        monkeypatch.setattr(tasks_router, "get_database_pool", lambda settings: object())
        monkeypatch.setattr(tasks_router, "build_cline_telemetry_factory", _factory)
        monkeypatch.setattr(tasks_router, "project_task_telemetry_snapshot", _projection)
        return calls

    return _make


def test_the_authorized_snapshot_maps_the_neutral_facts_verbatim(
    settings_factory: Any, owner_profile: Profile, telemetry_seam: Any
) -> None:
    client = _client(settings_factory(), owner_profile)
    calls = telemetry_seam(projection=_projection())

    response = client.get(_URL)

    assert response.status_code == 200
    body = response.json()
    assert body["task_id"] == str(_TASK_ID)
    producer, reviewer = body["sessions"]
    assert producer["task_agent_session_id"] == str(_PRODUCER_SESSION_ID)
    assert producer["role"] == "producer"
    assert producer["lifecycle_status"] == "ready"
    assert producer["connectivity"] == {
        "availability": "observed",
        "freshness": "fresh",
        "value": "connected",
    }
    assert producer["root_usage"] == {
        "availability": "observed",
        "freshness": "unknown",
        "value": {
            "input_tokens": 0,
            "output_tokens": None,
            "cache_read_tokens": None,
            "cache_write_tokens": None,
            "cost_usd": 0.0,
        },
    }
    assert producer["context_window_tokens"]["availability"] == "unsupported"
    assert producer["context_window_tokens"]["value"] is None
    assert producer["context_used_tokens"]["value"] == 1024
    assert producer["reported_model"]["availability"] == "unknown"
    # An unreadable session reports honestly unknown facts, never omission.
    assert reviewer["task_agent_session_id"] == str(_REVIEWER_SESSION_ID)
    assert reviewer["role"] == "reviewer"
    assert reviewer["lifecycle_status"] == "ended"
    for fact_name in (
        "connectivity",
        "health",
        "work",
        "reported_provider",
        "reported_model",
    ):
        assert reviewer[fact_name] == {
            "availability": "unknown",
            "freshness": "unknown",
            "value": None,
        }
    for fact_name in ("root_usage", "aggregate_usage"):
        assert reviewer[fact_name]["availability"] == "unknown"
        assert reviewer[fact_name]["value"] is None
    assert reviewer["context_window_tokens"]["availability"] == "unknown"
    # Transport thinness: the exact scope is delegated to the service.
    assert calls["factory"][0]["workspace_id"] == _WORKSPACE_ID
    assert calls["factory"][0]["task_id"] == _TASK_ID
    assert calls["projection"][0]["profile_id"] == owner_profile.id
    assert calls["projection"][0]["workspace_id"] == _WORKSPACE_ID
    assert calls["projection"][0]["task_id"] == _TASK_ID


def test_an_absent_or_foreign_task_is_the_typed_not_found(
    settings_factory: Any, owner_profile: Profile, telemetry_seam: Any
) -> None:
    client = _client(settings_factory(), owner_profile)
    telemetry_seam(projection_error=NotFoundError("absent task"))

    response = client.get(_URL)

    assert response.status_code == 404


def test_lost_currentness_after_the_read_is_the_typed_conflict(
    settings_factory: Any, owner_profile: Profile, telemetry_seam: Any
) -> None:
    client = _client(settings_factory(), owner_profile)
    telemetry_seam(projection_error=ConflictError("binding changed during the read"))

    response = client.get(_URL)

    assert response.status_code == 409
