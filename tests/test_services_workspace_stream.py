"""Focused tests for the Workspace stream subscription policy (issue #399).

Proven here: the bounded thread-to-asyncio handoff (bounded staging buffer,
the single coalesced wake, terminal-before-data drain ordering), the
Workspace scoping and generation-currentness drops at the consumer callback,
the terminal facts (buffer overflow closes only the affected subscription;
listener loss is recorded synchronously and never delayed behind staged
data), the earlier-of credential/lifetime deadline policy, the composed
account-identity + Workspace-ownership revalidation, and the batch
projection (data_changed mapped through the closed vocabulary; workflow_event
resolved through the focused authorized G2c read with unresolvable events
omitted).

The listener transport, the notification contract, and the G2c read
composition are owned by their own suites — these tests script them, never
re-prove them. The subscription is driven directly on the test thread, which
is exactly how the listener's dispatcher thread invokes the consumer
callback; no event loop is needed to prove the handoff bounds.
"""

from __future__ import annotations

import threading
import time
import uuid
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from psycopg.errors import ForeignKeyViolation

from openorc.adapters.agent_runtime.telemetry import TelemetryEventKind, TelemetryFreshness
from openorc.domain.connections import WorkflowRole
from openorc.notifications.contract import (
    DataChangedNotification,
    NotificationResourceType,
    WorkflowEventNotification,
)
from openorc.notifications.listener import (
    NotificationDelivery,
    NotificationDeliveryLost,
)
from openorc.persistence.pool import DatabasePool
from openorc.services import workspace_stream
from openorc.services.errors import AuthenticationError, InvalidCommandError, NotFoundError
from openorc.services.event_reads import PublicWorkflowEvent
from openorc.services.task_detached_turn_observation import (
    PresentationDelivery,
    PresentationInterestAvailability,
    PresentationInterestRefusalReason,
    PresentationInterestStatus,
    TaskPresentationInterestAcquisition,
    TaskPresentationSessionOutcome,
)
from openorc.services.workspace_stream import (
    STREAM_STAGING_BUFFER_DEPTH,
    WorkspaceStreamSubscription,
    WorkspaceStreamTelemetryEngine,
    WorkspaceStreamTermination,
)

_NOW = datetime(2026, 11, 26, 12, 0, 0, tzinfo=UTC)
_PROFILE_ID = uuid.uuid4()
_WORKSPACE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_FOREIGN_WORKSPACE_ID = uuid.uuid4()
_OBSERVED = datetime(2026, 11, 26, 11, 30, 0, tzinfo=UTC)


def _workflow_hint(
    workspace_id: Any = _WORKSPACE_ID, event_id: Any = None
) -> WorkflowEventNotification:
    return WorkflowEventNotification(
        workspace_id=workspace_id, workflow_event_id=event_id or uuid.uuid4()
    )


def _data_changed(
    workspace_id: Any = _WORKSPACE_ID,
    resource_type: NotificationResourceType = NotificationResourceType.TASK,
) -> DataChangedNotification:
    return DataChangedNotification(
        workspace_id=workspace_id, resource_type=resource_type, resource_id=uuid.uuid4()
    )


def _delivery(message: Any, generation: int = 1) -> NotificationDelivery:
    return NotificationDelivery(generation=generation, message=message)


class _Harness:
    """Deterministic subscription harness: recording wake and controlled generation."""

    def __init__(self, *, staging_depth: int = STREAM_STAGING_BUFFER_DEPTH) -> None:
        self.wakes = 0
        self.generation = 1
        self.subscription = WorkspaceStreamSubscription(
            workspace_id=_WORKSPACE_ID,
            schedule_wake=self._wake,
            current_generation=lambda: self.generation,
            staging_depth=staging_depth,
        )

    def _wake(self) -> None:
        self.wakes += 1


def cast_pool() -> DatabasePool:
    """The scripted seams never touch a real pool."""
    return None  # type: ignore[return-value]


# --- deadline policy ----------------------------------------------------------


def test_the_deadline_is_the_earlier_of_credential_expiry_and_lifetime() -> None:
    earlier_expiry = datetime(2026, 11, 26, 12, 0, 5, tzinfo=UTC)
    assert (
        workspace_stream.stream_deadline(earlier_expiry, now=_NOW, max_lifetime_seconds=900.0)
        == earlier_expiry
    )
    later_expiry = datetime(2026, 11, 26, 13, 0, 0, tzinfo=UTC)
    assert workspace_stream.stream_deadline(
        later_expiry, now=_NOW, max_lifetime_seconds=900.0
    ) == _NOW + timedelta(seconds=900)


def test_the_deadline_normalizes_a_non_utc_expiry() -> None:
    offset_expiry = datetime(2026, 11, 26, 14, 0, 5, tzinfo=timezone(timedelta(hours=2)))
    assert workspace_stream.stream_deadline(
        offset_expiry, now=_NOW, max_lifetime_seconds=900.0
    ) == datetime(2026, 11, 26, 12, 0, 5, tzinfo=UTC)


@pytest.mark.parametrize(
    ("expires_at", "now", "lifetime"),
    [
        (_NOW.replace(tzinfo=None), _NOW, 900.0),
        (_NOW, _NOW.replace(tzinfo=None), 900.0),
        (_NOW, _NOW, 0),
        (_NOW, _NOW, -5.0),
    ],
)
def test_malformed_deadline_inputs_are_typed_invalid_commands(
    expires_at: datetime, now: datetime, lifetime: float
) -> None:
    with pytest.raises(InvalidCommandError):
        workspace_stream.stream_deadline(expires_at, now=now, max_lifetime_seconds=lifetime)


# --- revalidation composition -------------------------------------------------


def test_revalidation_composes_the_account_identity_and_ownership_checks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    def _ensure_profile(pool: Any, *, profile_id: Any) -> None:
        calls.append("ensure_profile")

    def _require_ownership(pool: Any, *, profile_id: Any, workspace_id: Any) -> None:
        assert profile_id == _PROFILE_ID
        assert workspace_id == _WORKSPACE_ID
        calls.append("require_profile_workspace")

    monkeypatch.setattr(workspace_stream, "ensure_profile", _ensure_profile)
    monkeypatch.setattr(workspace_stream, "require_profile_workspace", _require_ownership)

    workspace_stream.revalidate_workspace_stream_access(
        cast_pool(), profile_id=_PROFILE_ID, workspace_id=_WORKSPACE_ID
    )

    # Both established checks ran, identity first — never ownership alone.
    assert calls == ["ensure_profile", "require_profile_workspace"]


def test_a_deleted_auth_account_fails_closed_on_revalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _ensure_profile(pool: Any, *, profile_id: Any) -> None:
        raise ForeignKeyViolation("deleted auth user")

    def _require_ownership(pool: Any, **command: Any) -> None:
        raise AssertionError("ownership is never re-proved after identity fails closed")

    monkeypatch.setattr(workspace_stream, "ensure_profile", _ensure_profile)
    monkeypatch.setattr(workspace_stream, "require_profile_workspace", _require_ownership)

    with pytest.raises(AuthenticationError, match="no longer exists"):
        workspace_stream.revalidate_workspace_stream_access(
            cast_pool(), profile_id=_PROFILE_ID, workspace_id=_WORKSPACE_ID
        )


def test_lost_ownership_is_the_typed_not_found_on_revalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(workspace_stream, "ensure_profile", lambda pool, **command: None)

    def _require_ownership(pool: Any, **command: Any) -> None:
        raise NotFoundError("the requested workspace is not available to this Profile")

    monkeypatch.setattr(workspace_stream, "require_profile_workspace", _require_ownership)

    with pytest.raises(NotFoundError):
        workspace_stream.revalidate_workspace_stream_access(
            cast_pool(), profile_id=_PROFILE_ID, workspace_id=_WORKSPACE_ID
        )


# --- batch projection ---------------------------------------------------------


def test_the_batch_maps_data_changed_and_resolves_workflow_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    changed_hint = _data_changed()
    event_hint = _workflow_hint()
    read_calls: list[Any] = []

    def _read(pool: Any, *, profile_id: Any, workspace_id: Any, workflow_event_id: Any) -> Any:
        read_calls.append(workflow_event_id)
        return PublicWorkflowEvent(
            id=workflow_event_id,
            workspace_id=_WORKSPACE_ID,
            task_id=None,
            event_type="task_started",
            actor_type="owner",
            actor_id=str(_PROFILE_ID),
            subject_type=None,
            subject_id=None,
            context={"outcome": "approved"},
            created_at=_OBSERVED,
        )

    monkeypatch.setattr(workspace_stream, "read_workflow_event_for_owner", _read)

    messages = workspace_stream.project_stream_batch(
        cast_pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        batch=[changed_hint, event_hint],
    )

    assert len(messages) == 2
    changed = messages[0]
    assert isinstance(changed, workspace_stream.WorkspaceStreamDataChanged)
    assert (changed.workspace_id, changed.resource_type, changed.resource_id) == (
        _WORKSPACE_ID,
        "task",
        changed_hint.resource_id,
    )
    event = messages[1]
    assert isinstance(event, workspace_stream.WorkspaceStreamWorkflowEvent)
    assert event.event.event_type == "task_started"
    assert event.event.context == {"outcome": "approved"}
    assert read_calls == [event_hint.workflow_event_id]


def test_the_batch_omits_unresolvable_and_foreign_hints(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _read(pool: Any, **command: Any) -> Any:
        raise NotFoundError("the requested workflow event is not available in this workspace")

    monkeypatch.setattr(workspace_stream, "read_workflow_event_for_owner", _read)

    messages = workspace_stream.project_stream_batch(
        cast_pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        batch=[
            _workflow_hint(workspace_id=_FOREIGN_WORKSPACE_ID),
            _data_changed(workspace_id=_FOREIGN_WORKSPACE_ID),
            _workflow_hint(),
        ],
    )

    # The foreign hints never resolve (dropped before any read) and the
    # unresolvable hinted event is omitted — never forwarded raw.
    assert messages == []


# --- the bounded handoff ------------------------------------------------------


def test_foreign_and_stale_deliveries_are_dropped_without_waking() -> None:
    harness = _Harness()
    subscription = harness.subscription

    subscription.on_listener_event(_delivery(_data_changed(workspace_id=_FOREIGN_WORKSPACE_ID)))
    harness.generation = 2
    subscription.on_listener_event(_delivery(_data_changed(), generation=1))
    harness.generation = 1

    terminal, batch = subscription.take_batch()
    assert terminal is None
    assert batch == []
    assert harness.wakes == 0


def test_deliveries_stage_bounded_with_one_pending_wake() -> None:
    harness = _Harness(staging_depth=8)
    subscription = harness.subscription

    for _ in range(5):
        subscription.on_listener_event(_delivery(_data_changed()))

    # Five deliveries coalesced into exactly one pending wake handoff.
    assert harness.wakes == 1
    terminal, batch = subscription.take_batch()
    assert terminal is None
    assert len(batch) == 5

    # After the buffer drains empty the flag re-arms and the next delivery
    # schedules a fresh wake.
    subscription.on_listener_event(_delivery(_data_changed()))
    assert harness.wakes == 2
    terminal, batch = subscription.take_batch()
    assert terminal is None
    assert len(batch) == 1


def test_buffer_overflow_is_terminal_for_the_affected_subscription_only() -> None:
    harness = _Harness(staging_depth=2)
    subscription = harness.subscription

    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.on_listener_event(_delivery(_data_changed()))

    assert subscription.terminal is WorkspaceStreamTermination.BUFFER_OVERFLOW
    terminal, batch = subscription.take_batch()
    assert terminal is WorkspaceStreamTermination.BUFFER_OVERFLOW
    # The two genuinely staged items are returned but the drain never emits
    # past a terminal fact; the overflow closed this subscription only.
    assert len(batch) == 2

    # Later deliveries are dropped forever; the wake stays coalesced.
    wakes_before = harness.wakes
    subscription.on_listener_event(_delivery(_data_changed()))
    assert harness.wakes == wakes_before
    assert subscription.take_batch() == (
        WorkspaceStreamTermination.BUFFER_OVERFLOW,
        [],
    )


def test_listener_loss_terminates_promptly_even_when_data_is_staged() -> None:
    harness = _Harness(staging_depth=8)
    subscription = harness.subscription

    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.on_listener_event(_delivery(_workflow_hint()))
    subscription.on_listener_event(NotificationDeliveryLost(generation=harness.generation))

    # The loss is the terminal fact; the drain sees it before the staged data
    # and the stream closes without ever emitting the staged items.
    terminal, batch = subscription.take_batch()
    assert terminal is WorkspaceStreamTermination.DELIVERY_LOST
    assert len(batch) == 2


def test_terminal_facts_and_late_deliveries_are_dropped() -> None:
    harness = _Harness()
    subscription = harness.subscription
    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.on_listener_event(NotificationDeliveryLost(generation=harness.generation))
    assert subscription.terminal is WorkspaceStreamTermination.DELIVERY_LOST
    wakes_before = harness.wakes

    # Everything after a terminal fact is dropped — further loss signals and
    # further deliveries alike (a readiness signal is by contract a no-op).
    subscription.on_listener_event(NotificationDeliveryLost(generation=harness.generation))
    subscription.on_listener_event(_delivery(_data_changed()))
    assert harness.wakes == wakes_before
    terminal, batch = subscription.take_batch()
    assert terminal is WorkspaceStreamTermination.DELIVERY_LOST
    # The late delivery was dropped; only the pre-terminal staged item is
    # returned, and the drain never emits past the terminal fact.
    assert len(batch) == 1


def test_take_batch_rearms_the_wake_and_mark_closed_drops_late_deliveries() -> None:
    harness = _Harness()
    subscription = harness.subscription

    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.take_batch()
    subscription.mark_closed()

    wakes_before = harness.wakes
    subscription.on_listener_event(_delivery(_data_changed()))
    subscription.on_listener_event(NotificationDeliveryLost(generation=harness.generation))
    assert harness.wakes == wakes_before
    assert subscription.take_batch() == (None, [])


def test_two_subscriptions_are_isolated_from_each_others_overflow() -> None:
    overflowing = _Harness(staging_depth=1)
    healthy = _Harness(staging_depth=8)

    overflowing.subscription.on_listener_event(_delivery(_data_changed()))
    overflowing.subscription.on_listener_event(_delivery(_data_changed()))
    assert overflowing.subscription.terminal is WorkspaceStreamTermination.BUFFER_OVERFLOW

    # The healthy subscription staged and woke independently: the shared
    # listener dispatcher is never blocked or delayed by the closed one.
    healthy.subscription.on_listener_event(_delivery(_workflow_hint()))
    terminal, batch = healthy.subscription.take_batch()
    assert terminal is None
    assert len(batch) == 1
    assert healthy.wakes == 1


# --- the optional telemetry pull engine (issue #422, G5c) ------------------------

_SESSION_ID_T = uuid.uuid4()
_SESSION_ID_T2 = uuid.uuid4()


class _FakeTelemetryInterest:
    """Deterministic duck-typed stand-in for the G5b2 consumer handle."""

    def __init__(self, session_id: Any, role: Any = WorkflowRole.PRODUCER) -> None:
        self.task_agent_session_id = session_id
        self.role = role
        self._scripted: list[tuple[list[Any], Any]] = []
        self._drain_error: Exception | None = None
        self._forced_status: Any = None
        self._gate: threading.Event | None = None
        self.released = 0
        self.drain_calls = 0
        self.max_concurrent_drains = 0
        self._in_drain = 0
        self._counter_lock = threading.Lock()

    def script(self, deliveries: Any, status: Any = PresentationInterestStatus.ACTIVE) -> None:
        self._scripted.append((list(deliveries), status))

    def script_error(self, error: Exception) -> None:
        self._drain_error = error

    def set_status(self, status: Any) -> None:
        """Force the lifecycle status reported by ``status()``."""
        self._forced_status = status

    def script_gate(self, gate: threading.Event) -> None:
        self._gate = gate

    def drain(self) -> Any:
        with self._counter_lock:
            self.drain_calls += 1
            self._in_drain += 1
            self.max_concurrent_drains = max(self.max_concurrent_drains, self._in_drain)
        try:
            if self._drain_error is not None:
                raise self._drain_error
            if self._gate is not None:
                assert self._gate.wait(5), "the drain gate was never released"
            if self._scripted:
                deliveries, _status = self._scripted.pop(0)
                return deliveries
            return []
        finally:
            with self._counter_lock:
                self._in_drain -= 1

    def status(self) -> Any:
        if self._forced_status is not None:
            return self._forced_status
        if self._scripted:
            return self._scripted[0][1]
        return PresentationInterestStatus.ACTIVE

    def release(self) -> None:
        self.released += 1


def _telemetry_delivery(
    text: str | None = "working on it", **overrides: Any
) -> PresentationDelivery:
    fields: dict[str, Any] = {
        "task_agent_session_id": _SESSION_ID_T,
        "kind": TelemetryEventKind.COMMENTARY,
        "freshness": TelemetryFreshness.FRESH,
        "text": text,
    }
    fields.update(overrides)
    return PresentationDelivery(**fields)


def _registered_outcome(handle: Any, session_id: Any = None, role: Any = WorkflowRole.PRODUCER):
    return TaskPresentationSessionOutcome(
        task_agent_session_id=session_id or handle.task_agent_session_id,
        role=role,
        availability=PresentationInterestAvailability.REGISTERED,
        interest=handle,
    )


def _unavailable_outcome(session_id: Any, reason: Any):
    return TaskPresentationSessionOutcome(
        task_agent_session_id=session_id,
        role=WorkflowRole.REVIEWER,
        availability=PresentationInterestAvailability.UNAVAILABLE,
        unavailable_reason=reason,
    )


class _FakeTelemetryHost:
    """Deterministic duck-typed stand-in for the G5b2 observation host."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, Any, Any]] = []
        self._acquisition: TaskPresentationInterestAcquisition | None = None
        self._error: Exception | None = None
        self._gate: threading.Event | None = None

    def script(self, acquisition: TaskPresentationInterestAcquisition) -> None:
        self._acquisition = acquisition

    def script_error(self, error: Exception) -> None:
        self._error = error

    def script_gate(self, gate: threading.Event) -> None:
        self._gate = gate

    def acquire_task_presentation_interest(
        self, *, profile_id: Any, workspace_id: Any, task_id: Any
    ) -> Any:
        self.calls.append((profile_id, workspace_id, task_id))
        if self._gate is not None:
            assert self._gate.wait(5), "the acquisition gate was never released"
        if self._error is not None:
            raise self._error
        assert self._acquisition is not None
        return self._acquisition


def _wait_until(predicate: Any, timeout: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def _make_engine(
    *,
    host: Any = ...,
    sessions: tuple[Any, ...] = (),
    error: Exception | None = None,
    gate: threading.Event | None = None,
) -> tuple[WorkspaceStreamTelemetryEngine, _FakeTelemetryHost | None]:
    """Build the engine with a deterministic fake host.

    ``host=...`` (the default) wires a scripted success acquisition with the
    given session outcomes; ``host=None`` wires a missing observation host.
    """
    fake_host: _FakeTelemetryHost | None = None
    if host is ...:
        fake_host = _FakeTelemetryHost()
        if error is not None:
            fake_host.script_error(error)
        else:
            fake_host.script(
                TaskPresentationInterestAcquisition(task_id=_TASK_ID, sessions=sessions)
            )
        if gate is not None:
            fake_host.script_gate(gate)
    engine = WorkspaceStreamTelemetryEngine(
        host=fake_host,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
    )
    return engine, fake_host


def test_the_engine_reports_the_registration_outcome_before_its_observations() -> None:
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script([_telemetry_delivery("nice progress")])
    engine, fake_host = _make_engine(
        sessions=(
            _registered_outcome(handle),
            _unavailable_outcome(
                _SESSION_ID_T2, PresentationInterestRefusalReason.SESSION_NOT_ESTABLISHED
            ),
        )
    )

    engine.start_acquisition()
    registration: Any = None

    def _consume_registration() -> bool:
        nonlocal registration
        registration, _ = engine.poll(max_frames=8)
        return registration is not None

    assert _wait_until(_consume_registration)
    assert registration is not None
    assert registration.available is True
    assert registration.task_unavailable_reason is None
    assert len(registration.sessions) == 2
    registered_outcome = registration.sessions[0]
    assert registered_outcome.task_agent_session_id == _SESSION_ID_T
    assert registered_outcome.availability == "registered"
    assert registered_outcome.unavailable_reason is None
    unavailable_outcome = registration.sessions[1]
    assert unavailable_outcome.availability == "unavailable"
    assert unavailable_outcome.unavailable_reason == "session_not_established"

    # The registration outcome is one-shot: it never repeats.
    assert engine.poll(max_frames=8)[0] is None

    # Observations arrive only after the registration outcome was consumed.
    engine.schedule_pull()
    observations: list[Any] = []

    def _consume_observations() -> bool:
        observations.extend(engine.poll(max_frames=8)[1])
        return len(observations) > 0

    assert _wait_until(_consume_observations)
    assert len(observations) == 1
    observation = observations[0]
    assert isinstance(observation, workspace_stream.WorkspaceStreamTelemetryObservation)
    assert observation.task_agent_session_id == _SESSION_ID_T
    assert observation.role is WorkflowRole.PRODUCER
    assert observation.delivery.text == "nice progress"
    engine.close()


def test_a_missing_observation_host_reports_the_unavailable_registration() -> None:
    engine, fake_host = _make_engine(host=None)

    engine.start_acquisition()
    registration, messages = engine.poll(max_frames=8)

    assert fake_host is None
    assert registration is not None
    assert registration.available is False
    assert registration.task_unavailable_reason == "host_unavailable"
    assert registration.sessions == ()
    assert messages == []
    engine.close()


def test_a_failed_acquisition_reports_the_task_scoped_unavailable_outcome() -> None:
    engine, _fake_host = _make_engine(error=NotFoundError("absent task"))

    engine.start_acquisition()
    registration: Any = None

    def _consume_registration() -> bool:
        nonlocal registration
        registration, _ = engine.poll(max_frames=8)
        return registration is not None

    assert _wait_until(_consume_registration)

    assert registration is not None
    assert registration.available is False
    assert registration.task_unavailable_reason == "task_unavailable"
    assert registration.sessions == ()
    assert engine.poll(max_frames=8)[1] == []
    engine.close()


def test_the_no_session_case_is_reported_without_fabricated_ids() -> None:
    engine, fake_host = _make_engine(sessions=())

    engine.start_acquisition()
    registration: Any = None

    def _consume_registration() -> bool:
        nonlocal registration
        registration, _ = engine.poll(max_frames=8)
        return registration is not None

    assert _wait_until(_consume_registration)

    assert registration is not None
    assert registration.available is True
    assert registration.sessions == ()
    assert engine.poll(max_frames=8)[1] == []
    # No handles: pulls are never scheduled.
    engine.schedule_pull()
    assert fake_host is not None
    # The acquisition ran exactly once, with the exact claimed scope.
    assert fake_host.calls == [(_PROFILE_ID, _WORKSPACE_ID, _TASK_ID)]
    engine.close()


def test_known_loss_discards_previously_staged_pending_observations() -> None:
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script([_telemetry_delivery("before loss")])
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)

    # Pull 1 stages the observation; the stream does NOT poll it yet, so it
    # stays pending in the staging list.
    engine.schedule_pull()
    assert _wait_until(lambda: len(engine._staged) >= 1)

    # The subsequent pull establishes the loss while the observation is
    # still pending: the pending evidence is discarded and the scoped loss
    # takes its place — never delivered behind it.
    handle.set_status(PresentationInterestStatus.KNOWN_LOSS)
    engine.schedule_pull()
    assert _wait_until(
        lambda: any(
            isinstance(m, workspace_stream.WorkspaceStreamTelemetryLoss) for m in engine._staged
        )
    )

    registration, messages = engine.poll(max_frames=8)
    assert registration is None
    assert len(messages) == 1
    loss = messages[0]
    assert isinstance(loss, workspace_stream.WorkspaceStreamTelemetryLoss)
    assert loss.task_agent_session_id == _SESSION_ID_T
    assert loss.reason == "known_loss"
    # None of the stale evidence ever reaches the wire.
    assert all(
        not isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation) for m in messages
    )
    # The retired interest delivers nothing further and is released.
    drain_calls_after_loss = handle.drain_calls
    engine.schedule_pull()
    time.sleep(0.05)
    assert handle.drain_calls == drain_calls_after_loss
    assert not engine.is_scope_live(_SESSION_ID_T)
    engine.close()
    assert _wait_until(lambda: handle.released == 1)


def test_an_invalidated_delivery_discards_the_whole_batch() -> None:
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    # The batch contains healthy-looking evidence plus the INVALIDATED marker:
    # all of it is discarded, only the scoped loss is exposed.
    handle.script(
        [
            _telemetry_delivery("buffered before loss"),
            _telemetry_delivery(None, kind=TelemetryEventKind.INVALIDATED),
        ]
    )
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    collected: list[Any] = []

    def _collect() -> None:
        registration, messages = engine.poll(max_frames=8)
        if registration is not None:
            collected.append(registration)
        collected.extend(messages)

    engine.start_acquisition()
    assert _wait_until(
        lambda: (
            _collect(),
            any(
                isinstance(m, workspace_stream.WorkspaceStreamTelemetryRegistration)
                for m in collected
            ),
        )[1]
    )
    engine.schedule_pull()
    assert _wait_until(
        lambda: (
            _collect(),
            any(isinstance(m, workspace_stream.WorkspaceStreamTelemetryLoss) for m in collected),
        )[1]
    )

    losses = [m for m in collected if isinstance(m, workspace_stream.WorkspaceStreamTelemetryLoss)]
    observations = [
        m for m in collected if isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation)
    ]
    assert observations == []
    assert len(losses) == 1
    assert losses[0].reason == "invalidated"
    engine.close()
    assert _wait_until(lambda: handle.released == 1)


def test_staging_overflow_discards_evidence_and_retires_the_interest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(workspace_stream, "TELEMETRY_STAGING_DEPTH", 2)
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script([_telemetry_delivery(f"obs {i}") for i in range(5)])
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)
    engine.schedule_pull()
    assert _wait_until(
        lambda: any(
            isinstance(m, workspace_stream.WorkspaceStreamTelemetryLoss) for m in engine._staged
        )
    )

    # The transport-side staging overflow applies the scoped invalidation
    # boundary: every pending observation of the scope — the staged ones and
    # the excess alike — is discarded, and one scoped overflow loss takes
    # their place.
    _registration, messages = engine.poll(max_frames=8)
    assert len(messages) == 1
    loss = messages[0]
    assert isinstance(loss, workspace_stream.WorkspaceStreamTelemetryLoss)
    assert loss.task_agent_session_id == _SESSION_ID_T
    assert loss.reason == "overflow"
    assert all(
        not isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation) for m in messages
    )
    # The affected interest is retired: no further drains, no reattachment.
    drain_calls_after_overflow = handle.drain_calls
    engine.schedule_pull()
    time.sleep(0.05)
    assert handle.drain_calls == drain_calls_after_overflow
    assert not engine.is_scope_live(_SESSION_ID_T)
    engine.close()
    assert _wait_until(lambda: handle.released == 1)


def test_transport_side_retirement_suppresses_pending_observations_of_the_scope() -> None:
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script([_telemetry_delivery("pending evidence")])
    other = _FakeTelemetryInterest(_SESSION_ID_T2, role=WorkflowRole.REVIEWER)
    other.script([_telemetry_delivery("other session", task_agent_session_id=_SESSION_ID_T2)])
    engine, _fake_host = _make_engine(
        sessions=(
            _registered_outcome(handle),
            _registered_outcome(other, role=WorkflowRole.REVIEWER),
        )
    )

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)
    engine.schedule_pull()
    assert _wait_until(lambda: len(engine._staged) >= 2)

    # The encoded-frame overflow boundary retires one scope from the
    # transport side: its pending observation is discarded silently (the
    # transport emits the scoped loss frame itself), the unaffected scope
    # keeps delivering.
    engine.retire_scope(_SESSION_ID_T)
    assert not engine.is_scope_live(_SESSION_ID_T)
    assert engine.is_scope_live(_SESSION_ID_T2)

    _registration, messages = engine.poll(max_frames=8)
    observations = [
        m for m in messages if isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation)
    ]
    assert len(observations) == 1
    assert observations[0].task_agent_session_id == _SESSION_ID_T2
    assert all(
        not (
            isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation)
            and m.task_agent_session_id == _SESSION_ID_T
        )
        for m in messages
    )
    engine.close()
    assert _wait_until(lambda: handle.released == 1)
    assert _wait_until(lambda: other.released == 1)


def test_a_stalled_second_drain_cannot_delay_invalidation_of_the_first_session() -> None:
    producer = _FakeTelemetryInterest(_SESSION_ID_T)
    producer.script([_telemetry_delivery("producer work")])
    reviewer = _FakeTelemetryInterest(_SESSION_ID_T2, role=WorkflowRole.REVIEWER)
    gate = threading.Event()
    engine, _fake_host = _make_engine(
        sessions=(
            _registered_outcome(producer),
            _registered_outcome(reviewer, role=WorkflowRole.REVIEWER),
        )
    )

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)

    # Pull 1 stages the Producer's observation and completes cleanly; the
    # observation stays pending (never polled by the stream).
    engine.schedule_pull()
    assert _wait_until(lambda: len(engine._staged) >= 1)
    assert _wait_until(lambda: not engine._pull_outstanding)

    # Pull 2: the Producer's drain establishes KNOWN_LOSS while the
    # Reviewer's drain stalls on its gate. The Producer's scoped
    # invalidation must be applied immediately — its pending observation is
    # discarded and the loss takes its place — while the pull is still
    # outstanding behind the stalled Reviewer drain.
    producer.set_status(PresentationInterestStatus.KNOWN_LOSS)
    reviewer.script_gate(gate)
    engine.schedule_pull()
    assert _wait_until(lambda: not engine.is_scope_live(_SESSION_ID_T))

    assert any(
        isinstance(m, workspace_stream.WorkspaceStreamTelemetryLoss)
        and m.task_agent_session_id == _SESSION_ID_T
        for m in engine._staged
    )
    assert all(
        not (
            isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation)
            and m.task_agent_session_id == _SESSION_ID_T
        )
        for m in engine._staged
    )
    # The stalled Reviewer drain never blocked the Producer's invalidation:
    # the pull is still outstanding at this point.
    with engine._lock:
        assert engine._pull_outstanding

    # The unaffected Reviewer session keeps delivering once its drain returns.
    gate.set()
    reviewer.script([_telemetry_delivery("reviewer work", task_agent_session_id=_SESSION_ID_T2)])
    engine.schedule_pull()
    assert _wait_until(
        lambda: any(
            isinstance(m, workspace_stream.WorkspaceStreamTelemetryObservation)
            and m.task_agent_session_id == _SESSION_ID_T2
            for m in engine._staged
        )
    )
    engine.close()
    assert _wait_until(lambda: producer.released == 1)
    assert _wait_until(lambda: reviewer.released == 1)


def test_late_results_of_a_transport_retired_scope_are_discarded() -> None:
    gate = threading.Event()
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script_gate(gate)
    handle.script([_telemetry_delivery("late evidence")])
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)

    # The drain is in flight when the transport retires the scope (the
    # encoded-frame overflow boundary): the release is queued behind the
    # outstanding drain on the single worker.
    engine.schedule_pull()
    assert _wait_until(lambda: handle.drain_calls == 1)
    engine.retire_scope(_SESSION_ID_T)
    assert not engine.is_scope_live(_SESSION_ID_T)

    # The drain completes and returns its late evidence: it is discarded
    # entirely — retired interest can never publish, and the stale evidence
    # never consumes staging capacity.
    gate.set()
    assert _wait_until(lambda: handle.released == 1)
    assert engine.poll(max_frames=8)[1] == []
    assert handle.drain_calls == 1
    engine.close()


def test_only_one_pull_is_outstanding_at_any_time() -> None:
    gate = threading.Event()
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script_gate(gate)
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)

    # Repeated scheduling while the first pull is blocked: nothing accumulates.
    engine.schedule_pull()
    assert _wait_until(lambda: handle.drain_calls == 1)
    engine.schedule_pull()
    engine.schedule_pull()
    time.sleep(0.05)
    assert handle.drain_calls == 1

    gate.set()
    assert _wait_until(lambda: handle.drain_calls == 1 and handle._in_drain == 0)
    # Once the slot is free, a new pull can be scheduled.
    engine.schedule_pull()
    assert _wait_until(lambda: handle.drain_calls == 2)
    # The single-slot bound was never exceeded.
    assert handle.max_concurrent_drains == 1
    engine.close()
    assert _wait_until(lambda: handle.released == 1)


def test_close_releases_handles_even_when_a_pull_is_outstanding() -> None:
    gate = threading.Event()
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    handle.script_gate(gate)
    engine, _fake_host = _make_engine(sessions=(_registered_outcome(handle),))

    engine.start_acquisition()
    assert _wait_until(lambda: engine.poll(max_frames=8)[0] is not None)
    engine.schedule_pull()
    assert _wait_until(lambda: handle.drain_calls == 1)

    # The stream ends while the drain is still running: the release is queued
    # behind it and runs off the event loop without the loop waiting.
    engine.close()
    gate.set()
    assert _wait_until(lambda: handle.released == 1)
    # No further results are staged or emitted after the close.
    assert engine.poll(max_frames=8) == (None, [])


def test_a_late_acquisition_after_close_releases_its_handles() -> None:
    gate = threading.Event()
    handle = _FakeTelemetryInterest(_SESSION_ID_T)
    acquisition = TaskPresentationInterestAcquisition(
        task_id=_TASK_ID, sessions=(_registered_outcome(handle),)
    )
    engine, fake_host = _make_engine(gate=gate)
    assert fake_host is not None
    fake_host.script(acquisition)

    engine.start_acquisition()
    # The stream ends before the acquisition completes.
    engine.close()
    gate.set()
    # The late acquisition observes the closed engine and releases every
    # handle it created.
    assert _wait_until(lambda: handle.released == 1)
    assert engine.poll(max_frames=8) == (None, [])
    engine.close()  # idempotent
