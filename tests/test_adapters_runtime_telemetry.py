"""Focused current-snapshot coverage for the optional telemetry seam."""

from __future__ import annotations

from dataclasses import replace
from uuid import uuid4

import pytest

from openorc.adapters.agent_runtime.errors import AgentSessionNotFoundError
from openorc.adapters.agent_runtime.results import AgentSessionCreationRequest
from openorc.adapters.agent_runtime.telemetry import (
    BufferedPresentationObservation,
    TelemetryAvailability,
    TelemetryEvent,
    TelemetryEventKind,
    TelemetryFact,
    TelemetryUsage,
    unknown_snapshot,
)
from openorc.adapters.cline.telemetry import project_snapshot
from openorc.domain.connections import WorkflowRole
from tests.fakes.agent_runtime import FakeAgentRuntimeAdapter


def test_snapshot_preserves_partial_zero_scopes_and_never_derives_idle() -> None:
    snapshot = project_snapshot(
        "session",
        {"sessionId": "session", "status": "completed", "provider": "cline", "model": "m"},
        {"usage": {"inputTokens": 0, "totalCost": 0}, "aggregateUsage": {"outputTokens": 8}},
        record_available=True,
        usage_available=True,
    )
    assert snapshot.connectivity.value == "reachable"
    assert snapshot.health.availability is TelemetryAvailability.UNKNOWN
    assert snapshot.work.availability is TelemetryAvailability.UNKNOWN
    assert snapshot.root_usage.value == TelemetryUsage(input_tokens=0, cost_usd=0)
    assert snapshot.aggregate_usage.value == TelemetryUsage(output_tokens=8)
    assert snapshot.reported_provider.value == "cline"
    assert snapshot.context_used_tokens.availability is TelemetryAvailability.UNSUPPORTED


def test_mismatched_record_does_not_supply_identity_or_usage() -> None:
    snapshot = project_snapshot(
        "session",
        {"sessionId": "other", "provider": "foreign"},
        {"aggregateUsage": {"totalCost": 3}},
        record_available=True,
        usage_available=True,
    )
    assert snapshot.connectivity.availability is TelemetryAvailability.UNKNOWN
    assert snapshot.reported_provider.value is None
    assert snapshot.aggregate_usage.value is None


def test_usage_is_unknown_when_record_identity_cannot_be_verified() -> None:
    snapshot = project_snapshot(
        "session",
        None,
        {"usage": {"totalCost": 0}},
        record_available=False,
        usage_available=True,
    )
    assert snapshot.connectivity.availability is TelemetryAvailability.UNAVAILABLE
    assert snapshot.root_usage.availability is TelemetryAvailability.UNKNOWN
    assert snapshot.aggregate_usage.availability is TelemetryAvailability.UNKNOWN


def test_runtime_identifiers_do_not_leak_arbitrary_fields() -> None:
    snapshot = project_snapshot(
        "session",
        {"sessionId": "session", "provider": "secret value", "prompt": "secret prompt"},
        None,
        record_available=True,
        usage_available=True,
    )
    assert snapshot.reported_provider.availability is TelemetryAvailability.UNKNOWN
    assert "secret" not in repr(snapshot)


def test_fake_runtime_implements_current_read_for_exact_session() -> None:
    fake = FakeAgentRuntimeAdapter()
    request = AgentSessionCreationRequest(
        workspace_id=uuid4(), task_id=uuid4(), role=WorkflowRole.PRODUCER, initialization="init"
    )
    session = fake.allocate_detached_session(request).external_session_id
    assert fake.read_telemetry_snapshot(session) == unknown_snapshot(session)
    scripted = replace(
        unknown_snapshot(session),
        root_usage=TelemetryFact(TelemetryAvailability.OBSERVED, TelemetryUsage(cost_usd=0)),
    )
    fake.set_telemetry_snapshot(scripted)
    assert fake.read_telemetry_snapshot(session) == scripted
    connection_id = uuid4()
    observation = fake.observe_presentation(
        connection_id=connection_id, external_session_id=session
    )
    foreign = fake.observe_presentation(connection_id=uuid4(), external_session_id=session)
    event = TelemetryEvent(session, TelemetryEventKind.THINKING_STARTED)
    fake.emit_telemetry(connection_id, event)
    assert observation.drain() == (event,)
    assert foreign.drain() == ()
    observation.release()
    fake.emit_telemetry(connection_id, event)
    assert observation.drain() == ()
    with pytest.raises(AgentSessionNotFoundError):
        fake.read_telemetry_snapshot("other")


def test_released_consumer_cannot_receive_late_invalidation() -> None:
    released: list[bool] = []
    observation = BufferedPresentationObservation("s", lambda: released.append(True))
    observation.release()
    observation.invalidate()
    observation.release()
    assert observation.drain() == ()
    assert released == [True]


def test_cross_session_presentation_event_invalidates_without_delivery() -> None:
    observation = BufferedPresentationObservation("expected", lambda: None)
    observation.offer(TelemetryEvent("foreign", TelemetryEventKind.THINKING_STARTED))
    events = observation.drain()
    assert len(events) == 1
    assert events[0].session_id == "expected"
    assert events[0].kind is TelemetryEventKind.INVALIDATED
    with pytest.raises(ValueError):
        BufferedPresentationObservation("expected", lambda: None, limit=0)
