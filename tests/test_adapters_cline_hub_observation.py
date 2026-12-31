"""Adapter-level tests for the Cline detached-turn observation source
(issues #323/#348).

The source's own behavior only: the per-connection Hub attachment through
the neutral attachment inputs, the exact-session subscriptions delivering
wrapped neutral evidence envelopes, the bounded status-only consultations,
the lease-based release discipline, the neutral source-error taxonomy, and
the classification seam's carrier discipline. The classification semantics
themselves are proven by the projection tests; the host's registry, gate,
and reconnection policy by the observation-host tests.
"""

from __future__ import annotations

import logging
import threading
import time
from decimal import Decimal
from typing import Any, cast
from uuid import uuid4

import pytest

from openorc.adapters.agent_runtime.telemetry import (
    TelemetryAvailability,
    TelemetryEventKind,
    TelemetryFreshness,
)
from openorc.adapters.cline import (
    ClineHubEvent,
    ClineSessionEvent,
    Subscription,
    hub_evidence_family,
)
from openorc.adapters.cline import hub_observation as source_module
from openorc.adapters.cline.errors import (
    ClineBackendUncertainOutcomeError,
    ClineSdkOperationRejectedError,
)
from openorc.adapters.cline.hub_observation import (
    OPENORC_CLIENT_IDENTITY,
    ClineHubTurnObservationSource,
)
from openorc.domain.detached_turns import (
    DetachedTurnObservationSourceError,
    NativeTurnEvidence,
    ObservationLease,
    TurnAttribution,
    TurnEvidenceFamily,
)
from tests.fakes.cline_sdk_backend import FakeClineSdkBackend
from tests.fakes.native_cline_fixtures import native_send_result


def _native_completed_result(text: str) -> dict[str, object]:
    """The verified pinned ``AgentResult`` fixture (issue #443) with the reply
    text varied for the assertion under construction."""
    result = native_send_result()
    result["text"] = text
    return result


_CONNECTION_ID = uuid4()
_ENDPOINT = "ws://hub.example.test:9/hub"
_EXTERNAL_SESSION = "ext-session-1"
_TOKEN = "observation-attach-token"
_RESULT_TEXT = '{"kind": "implementation_result"}'
_RUN_ID = "hub-run-1"


class _Inputs:
    """The structural attachment-inputs double the composition would pass."""

    endpoint: str
    auth_token: str

    def __init__(self) -> None:
        self.endpoint = _ENDPOINT
        self.auth_token = _TOKEN


def _attach(source: ClineHubTurnObservationSource, backend: FakeClineSdkBackend) -> None:
    source.attach_connection(connection_id=_CONNECTION_ID, inputs=cast(Any, _Inputs()))
    assert source.connection_attached(_CONNECTION_ID)
    connect_calls = [call for call in backend.calls() if call.operation == "connect"]
    assert len(connect_calls) == 1
    remote = connect_calls[0].remote
    assert remote is not None
    assert remote.endpoint == _ENDPOINT
    assert remote.client_identity == OPENORC_CLIENT_IDENTITY
    assert remote.auth_token == _TOKEN


def _terminal_event(
    *,
    session_id: str | None = _EXTERNAL_SESSION,
    sequence: int | None = 41,
) -> ClineHubEvent:
    # The verified pinned AgentResult fixture (issue #443) with the reply text
    # varied: a normal native run.completed terminal result.
    return ClineHubEvent(
        session_id=session_id,
        kind="run.completed",
        sequence=sequence,
        payload={"reason": "finished", "result": _native_completed_result(_RESULT_TEXT)},
    )


def test_the_attachment_dials_the_exact_neutral_inputs_and_shares_the_connection() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)

    _attach(source, backend)

    # The source owns one attachment per connection identity.
    assert source.connection_attached(_CONNECTION_ID) is True


def test_a_failed_attachment_is_a_typed_neutral_source_error_and_disposes() -> None:
    backend = FakeClineSdkBackend()
    backend.queue_connect(ClineBackendUncertainOutcomeError("the attach outcome is unknown"))
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)

    with pytest.raises(DetachedTurnObservationSourceError) as failed:
        source.attach_connection(connection_id=_CONNECTION_ID, inputs=cast(Any, _Inputs()))

    assert failed.value.reason == DetachedTurnObservationSourceError.ATTACHMENT_FAILED
    assert source.connection_attached(_CONNECTION_ID) is False
    assert any(call.operation == "dispose" for call in backend.calls())


def test_duplicate_connection_attach_keeps_existing_observation() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    delivered: list[Any] = []
    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    with pytest.raises(DetachedTurnObservationSourceError):
        source.attach_connection(connection_id=_CONNECTION_ID, inputs=cast(Any, _Inputs()))
    backend.emit(_usage_signal_event())
    assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
    assert [c.operation for c in backend.calls()].count("connect") == 1
    assert not any(c.operation == "dispose" for c in backend.calls())


def test_a_disposed_source_refuses_a_late_attachment_as_unavailable() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    source.dispose()

    with pytest.raises(DetachedTurnObservationSourceError) as unavailable:
        source.attach_connection(connection_id=_CONNECTION_ID, inputs=cast(Any, _Inputs()))

    assert unavailable.value.reason == DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
    assert backend.calls() == ()


def test_the_observation_delivers_only_qualified_turn_evidence_envelopes() -> None:
    delivered: list[Any] = []
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)

    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    backend.emit_hub(_terminal_event())
    backend.emit_hub(
        ClineHubEvent(
            session_id=_EXTERNAL_SESSION,
            kind="run.started",
            sequence=3,
            payload={"requestId": _RUN_ID},
        )
    )
    backend.emit_hub(
        ClineHubEvent(session_id=_EXTERNAL_SESSION, kind="usage.updated", sequence=4, payload={})
    )

    assert len(delivered) == 2
    assert delivered[0].family is TurnEvidenceFamily.TURN_TERMINAL
    assert delivered[0].external_session_id == _EXTERNAL_SESSION
    carried = cast(source_module._ClineHubEventEvidence, delivered[0].native_evidence)
    assert carried.event.payload["result"]["text"] == _RESULT_TEXT
    assert delivered[1].family is TurnEvidenceFamily.TURN_START


def test_an_operational_delivery_failure_is_reported_not_swallowed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    attempts = {"count": 0}
    delivered: list[Any] = []

    def failing_then_working(evidence: Any) -> None:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise ValueError("observer delivery exploded")
        delivered.append(evidence)

    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=failing_then_working,
    )

    # A failed mandatory delivery is reported through the source's existing
    # type-only diagnostics (issue #590) — never silently swallowed — and the
    # exception stays contained at the bridge dispatch boundary, so here it
    # re-raises out of the synchronous fake listener invocation. The next
    # delivery still works, and no evidence content enters the diagnostic.
    with (
        caplog.at_level(logging.WARNING, logger="openorc.adapters.cline.hub_observation"),
        pytest.raises(ValueError),
    ):
        backend.emit_hub(_terminal_event())
    backend.emit_hub(_terminal_event())

    assert attempts["count"] == 2
    records = [r for r in caplog.records if "operational" in r.getMessage()]
    assert any("ValueError" in r.getMessage() for r in records)
    assert all(_RESULT_TEXT not in r.getMessage() for r in caplog.records)
    assert len(delivered) == 1
    assert delivered[0].family is TurnEvidenceFamily.TURN_TERMINAL


class _ForeignLease(ObservationLease):
    """A lease some other runtime integration issued."""

    __slots__ = ()


def test_the_observation_lease_releases_exactly_its_own_subscription() -> None:
    delivered: list[Any] = []
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )

    source.release_observation(lease)
    source.release_observation(lease)  # idempotent
    # A lease some other integration issued is a no-op for this source.
    source.release_observation(_ForeignLease())

    backend.emit_hub(_terminal_event())
    assert delivered == []
    subscribe_calls = [call for call in backend.calls() if call.operation == "subscribe_hub"]
    assert [call.session_id for call in subscribe_calls] == [_EXTERNAL_SESSION]


def test_a_failed_subscription_is_a_typed_neutral_source_error() -> None:
    backend = FakeClineSdkBackend()

    def failing_subscribe(session_id: str | None, listener: Any) -> Subscription:
        raise ClineBackendUncertainOutcomeError("the hub attachment is no longer available")

    backend.subscribe_hub = failing_subscribe  # type: ignore[method-assign]
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)

    with pytest.raises(DetachedTurnObservationSourceError) as failed:
        source.observe_session(
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
            deliver=lambda evidence: None,
        )

    assert failed.value.reason == DetachedTurnObservationSourceError.SUBSCRIPTION_FAILED


def test_the_status_consultation_carries_the_records_verbatim() -> None:
    records = [{"runId": _RUN_ID, "state": "failed", "error": "session not found"}]
    backend = FakeClineSdkBackend()
    backend.queue_list_runs(_EXTERNAL_SESSION, records)
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)

    evidence = source.consult_status_evidence(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    carrier = cast(source_module._ClineStatusRecordsEvidence, evidence)
    assert carrier.records == records


def test_the_classification_seam_consumes_its_own_carriers_only() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)

    attribution = source.classify_turn_start(
        source_module._ClineHubEventEvidence(
            ClineHubEvent(
                session_id=_EXTERNAL_SESSION,
                kind="run.started",
                sequence=3,
                payload={"requestId": _RUN_ID},
            )
        ),
        outstanding_turn_reference=_RUN_ID,
    )
    assert attribution is TurnAttribution.ATTRIBUTED

    with pytest.raises(ValueError, match="carrier"):
        source.classify_turn_start(
            cast(NativeTurnEvidence, object()), outstanding_turn_reference=_RUN_ID
        )
    with pytest.raises(ValueError, match="carrier"):
        source.classify_turn_terminal(
            cast(NativeTurnEvidence, object()), consumed_ordering_markers=[]
        )
    with pytest.raises(ValueError, match="carrier"):
        source.classify_turn_statuses(
            cast(NativeTurnEvidence, object()), outstanding_turn_reference=_RUN_ID
        )


def test_dropping_the_connection_clears_the_attachment_and_its_observations() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=lambda evidence: None,
    )

    source.drop_connection(_CONNECTION_ID)

    assert source.connection_attached(_CONNECTION_ID) is False
    assert any(call.operation == "dispose" for call in backend.calls())
    with pytest.raises(DetachedTurnObservationSourceError):
        source.consult_status_evidence(
            connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
        )


def test_late_callback_from_dropped_attachment_does_not_reach_operational_consumer() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    callback = backend._hub_subscriptions[0].listener
    source.drop_connection(_CONNECTION_ID)
    callback(_terminal_event())
    assert delivered == []


def test_disposal_releases_every_observation_and_attachment() -> None:
    delivered: list[Any] = []
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )

    source.dispose()
    source.dispose()  # idempotent

    backend.emit_hub(_terminal_event())
    assert delivered == []
    assert any(call.operation == "dispose" for call in backend.calls())


def test_the_family_recognition_is_exported_for_the_delivery_wrap() -> None:
    assert hub_evidence_family(_terminal_event()) is TurnEvidenceFamily.TURN_TERMINAL


# --- the exact-session activity/usage pulses (issue #341) -------------------------


def _activity_event() -> ClineSessionEvent:
    """One qualifying model-backed activity event (thinking began)."""
    return ClineSessionEvent(
        session_id=_EXTERNAL_SESSION,
        kind="agent_event",
        payload={"event": {"type": "content_start", "contentType": "reasoning"}},
    )


def _usage_signal_event() -> ClineSessionEvent:
    """One live usage signal event."""
    return ClineSessionEvent(
        session_id=_EXTERNAL_SESSION,
        kind="agent_event",
        payload={"event": {"type": "usage", "totalCost": 1.5}},
    )


def _observe_session(
    delivered: list[Any],
) -> tuple[FakeClineSdkBackend, ClineHubTurnObservationSource, ObservationLease]:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    return backend, source, lease


def test_the_observation_delivers_only_the_content_free_usage_pulse() -> None:
    delivered: list[Any] = []
    backend, _source, _lease = _observe_session(delivered)

    backend.emit(_activity_event())
    backend.emit(_usage_signal_event())
    backend.emit(
        ClineSessionEvent(session_id=_EXTERNAL_SESSION, kind="status", payload={"status": "idle"})
    )
    backend.emit(
        ClineSessionEvent(session_id=_EXTERNAL_SESSION, kind="ended", payload={"reason": "done"})
    )

    # A qualifying activity event feeds only the presentation stream; it
    # never broadens into an operational pulse (issue #444). Only the usage
    # signal delivers.
    assert [evidence.family for evidence in delivered] == [TurnEvidenceFamily.TURN_USAGE]
    for evidence in delivered:
        assert evidence.external_session_id == _EXTERNAL_SESSION
        # The pulse carrier is content-free: no kind, detail, or event
        # material crosses the boundary.
        assert repr(evidence.native_evidence) == "_ClineActivityPulseEvidence(<content-free>)"
    # The Hub stream events of the same session still route as before.
    backend.emit_hub(_terminal_event())
    assert delivered[-1].family is TurnEvidenceFamily.TURN_TERMINAL


def test_the_usage_consultation_returns_the_neutral_aggregate_reading() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    backend.queue_get_accumulated_usage(
        _EXTERNAL_SESSION, {"usage": {"totalCost": 99.0}, "aggregateUsage": {"totalCost": 26.5}}
    )

    reading = source.consult_session_usage(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    assert reading.aggregate_total_usd == Decimal("26.5")  # only the aggregate scope


def test_the_usage_consultation_without_a_usable_aggregate_is_unknown() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"usage": {"totalCost": 99.0}})

    reading = source.consult_session_usage(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    assert reading.aggregate_total_usd is None


def test_the_usage_consultation_reports_an_observed_zero_as_real_evidence() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    # The qualified free model (SDK2c, issue #413) observably reports a
    # totalCost of 0: the exact decimal zero is real evidence — never
    # unknown, never collapsed with an absent scope or substituted from the
    # root/lead-agent scope.
    backend.queue_get_accumulated_usage(
        _EXTERNAL_SESSION, {"usage": {"totalCost": 0.0}, "aggregateUsage": {"totalCost": 0}}
    )

    reading = source.consult_session_usage(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    assert reading.aggregate_total_usd == Decimal("0")


def test_the_observation_lease_releases_both_stream_subscriptions() -> None:
    delivered: list[Any] = []
    backend, source, lease = _observe_session(delivered)

    source.release_observation(lease)

    # Neither stream delivers after the release: both subscriptions were
    # released together with the lease.
    backend.emit(_activity_event())
    backend.emit_hub(_terminal_event())
    assert delivered == []


def test_presentation_shares_existing_subscriptions_and_cannot_affect_pulses() -> None:
    delivered: list[Any] = []
    backend, source, lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(_activity_event())
    backend.emit(_usage_signal_event())
    assert [event.kind for event in presentation.drain()] == [
        TelemetryEventKind.THINKING_STARTED,
        TelemetryEventKind.USAGE,
    ]
    assert [e.family for e in delivered] == [TurnEvidenceFamily.TURN_USAGE]
    assert [c.operation for c in backend.calls()].count("subscribe_hub") == 1
    assert [c.operation for c in backend.calls()].count("subscribe") == 1
    presentation.release()
    backend.emit(_usage_signal_event())
    assert presentation.drain() == ()
    assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
    source.release_observation(lease)


def test_presentation_projection_failure_does_not_change_operational_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    def fail(*args: object) -> Any:
        raise ValueError("sensitive presentation failure")

    monkeypatch.setattr(source_module, "project_live", fail)
    backend.emit(_activity_event())
    backend.emit(_usage_signal_event())
    assert [e.family for e in delivered] == [TurnEvidenceFamily.TURN_USAGE]
    assert [e.kind for e in presentation.drain()] == [TelemetryEventKind.INVALIDATED]


def test_one_native_event_is_projected_exactly_once_for_both_consumers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The consolidation (issue #446): each native session event is projected
    exactly once through the shared pinned-SDK projection, and that single
    typed pass drives BOTH the operational ``TURN_USAGE`` pulse and the
    presentation conversion — no consumer reprojects the same native event
    independently."""
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )

    real = source_module.project_session_event
    projected_events: list[ClineSessionEvent] = []

    def counting(event: ClineSessionEvent, *, expected_session_id: str) -> list[Any]:
        projected_events.append(event)
        return real(event, expected_session_id=expected_session_id)

    monkeypatch.setattr(source_module, "project_session_event", counting)

    backend.emit(_usage_signal_event())

    # ONE projection pass for the one native event — and both consumers
    # received their derived outputs from it.
    assert projected_events == [_usage_signal_event()]
    assert [e.family for e in delivered] == [TurnEvidenceFamily.TURN_USAGE]
    assert [e.kind for e in presentation.drain()] == [TelemetryEventKind.USAGE]


def test_presentation_overflow_or_source_loss_invalidates_only_presentation() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    for _ in range(70):
        backend.emit(_usage_signal_event())
    assert len(delivered) == 70
    assert [event.kind for event in presentation.drain()] == [TelemetryEventKind.INVALIDATED]
    another = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    source.drop_connection(_CONNECTION_ID)
    assert [event.kind for event in another.drain()] == [TelemetryEventKind.INVALIDATED]
    assert another.liveness().availability is TelemetryAvailability.UNKNOWN


def test_known_backend_loss_invalidates_only_presentation() -> None:
    backend = FakeClineSdkBackend()
    loss = threading.Event()
    subscribe = backend.subscribe_hub

    def marked_subscribe(session_id: str | None, listener: Any) -> Subscription:
        original = subscribe(session_id, listener)
        return Subscription(original.unsubscribe, loss_state=loss.is_set)

    backend.subscribe_hub = marked_subscribe  # type: ignore[method-assign]
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    delivered: list[Any] = []
    source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(_activity_event())
    loss.set()
    assert [event.kind for event in presentation.drain()] == [TelemetryEventKind.INVALIDATED]
    backend.emit(_usage_signal_event())
    assert [e.family for e in delivered] == [TurnEvidenceFamily.TURN_USAGE]


def test_mandatory_registration_replaces_a_dead_presentation_only_observation() -> None:
    # Presentation-loss remediation: a stale optional presentation observation
    # with a known subscription loss must never refuse the mandatory
    # registration nor implicate the whole Connection attachment. The dead
    # presentation-only lease is closed and replaced by a fresh observation
    # for the exact session; only its own presentations are invalidated.
    backend = FakeClineSdkBackend()
    loss = threading.Event()
    subscribe = backend.subscribe_hub

    def marked_subscribe(session_id: str | None, listener: Any) -> Subscription:
        original = subscribe(session_id, listener)
        return Subscription(original.unsubscribe, loss_state=loss.is_set)

    backend.subscribe_hub = marked_subscribe  # type: ignore[method-assign]
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    stale = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    loss.set()
    delivered: list[Any] = []
    lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    # The registration succeeded on a fresh subscription, without dropping
    # the connection attachment.
    assert len([call for call in backend.calls() if call.operation == "subscribe_hub"]) == 2
    assert source.connection_attached(_CONNECTION_ID)
    backend.emit(_usage_signal_event())
    assert [evidence.family for evidence in delivered] == [TurnEvidenceFamily.TURN_USAGE]
    # The stale presentation consumer is invalidated; it is never delivered on.
    assert [event.kind for event in stale.drain()] == [TelemetryEventKind.INVALIDATED]
    source.release_observation(lease)


def test_operational_release_preserves_presentation_and_reuses_subscription() -> None:
    delivered: list[Any] = []
    backend, source, old_lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    source.release_observation(old_lease)
    backend.emit(_activity_event())
    assert [event.kind for event in presentation.drain()] == [TelemetryEventKind.THINKING_STARTED]
    assert delivered == []
    new_lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    backend.emit(_usage_signal_event())
    assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
    source.release_observation(new_lease)
    presentation.release()
    assert [c.operation for c in backend.calls()].count("subscribe_hub") == 1
    assert [c.operation for c in backend.calls()].count("subscribe") == 1


def test_presentation_only_subscription_can_be_promoted_and_released() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(_activity_event())
    assert [event.kind for event in presentation.drain()] == [TelemetryEventKind.THINKING_STARTED]
    delivered: list[Any] = []
    lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    presentation.release()
    backend.emit(_usage_signal_event())
    assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
    source.release_observation(lease)
    assert [c.operation for c in backend.calls()].count("subscribe_hub") == 1
    assert [c.operation for c in backend.calls()].count("subscribe") == 1


def test_presentation_only_capacity_does_not_refuse_operational_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(source_module, "_MAX_OBSERVED_SESSIONS", 1)
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id="presentation-session"
    )
    with pytest.raises(DetachedTurnObservationSourceError):
        source.observe_presentation(connection_id=_CONNECTION_ID, external_session_id="another")
    delivered: list[Any] = []
    lease = source.observe_session(
        connection_id=_CONNECTION_ID,
        external_session_id=_EXTERNAL_SESSION,
        deliver=delivered.append,
    )
    backend.emit(_usage_signal_event())
    assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
    source.release_observation(lease)
    presentation.release()


def test_slow_presentation_setup_does_not_block_unrelated_operational_registration() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    release = threading.Event()
    original_subscribe = backend.subscribe_hub

    def gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        if session_id == "presentation-only":
            entered.set()
            assert release.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = gated_subscribe  # type: ignore[method-assign]
    interests: list[Any] = []
    worker = threading.Thread(
        target=lambda: interests.append(
            source.observe_presentation(
                connection_id=_CONNECTION_ID, external_session_id="presentation-only"
            )
        )
    )
    worker.start()
    assert entered.wait(5)
    try:
        delivered: list[Any] = []
        lease = source.observe_session(
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
            deliver=delivered.append,
        )
        backend.emit(_usage_signal_event())
        assert delivered[-1].family is TurnEvidenceFamily.TURN_USAGE
        source.release_observation(lease)
    finally:
        release.set()
        worker.join(5)
    assert not worker.is_alive()
    assert len(interests) == 1
    interests[0].release()
    assert source._session_registration_locks._entries == {}


def test_concurrent_same_session_setup_reuses_one_subscription() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    proceed = threading.Event()
    original_subscribe = backend.subscribe_hub

    def gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        entered.set()
        assert proceed.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = gated_subscribe  # type: ignore[method-assign]
    interests: list[Any] = []
    leases: list[ObservationLease] = []
    presentation = threading.Thread(
        target=lambda: interests.append(
            source.observe_presentation(
                connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
            )
        )
    )
    operational = threading.Thread(
        target=lambda: leases.append(
            source.observe_session(
                connection_id=_CONNECTION_ID,
                external_session_id=_EXTERNAL_SESSION,
                deliver=lambda _: None,
            )
        )
    )
    presentation.start()
    assert entered.wait(5)
    operational.start()
    proceed.set()
    presentation.join(5)
    operational.join(5)
    assert not presentation.is_alive() and not operational.is_alive()
    assert len(interests) == len(leases) == 1
    assert [call.operation for call in backend.calls()].count("subscribe_hub") == 1
    assert [call.operation for call in backend.calls()].count("subscribe") == 1
    interests[0].release()
    source.release_observation(leases[0])
    assert source._session_registration_locks._entries == {}


def test_mandatory_registration_has_priority_over_queued_presentation_setup() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    release_holder = threading.Event()
    second_entered = threading.Event()
    proceed_second = threading.Event()
    subscribers: list[str] = []
    original_subscribe = backend.subscribe_hub

    def priority_gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        subscribers.append(threading.current_thread().name)
        if len(subscribers) == 1:
            entered.set()
            assert release_holder.wait(5)
            raise ClineBackendUncertainOutcomeError("the optional setup failed")
        if len(subscribers) == 2:
            second_entered.set()
            assert proceed_second.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = priority_gated_subscribe  # type: ignore[method-assign]
    key = (_CONNECTION_ID, _EXTERNAL_SESSION)
    interests: list[Any] = []
    leases: list[ObservationLease] = []
    failures: list[Exception] = []

    def hold_presentation() -> None:
        try:
            interests.append(
                source.observe_presentation(
                    connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
                )
            )
        except Exception as error:  # noqa: BLE001 - recorded by the assertion below
            failures.append(error)

    holder = threading.Thread(name="holder", target=hold_presentation)
    queued = threading.Thread(
        name="queued",
        target=lambda: interests.append(
            source.observe_presentation(
                connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
            )
        ),
    )
    mandatory = threading.Thread(
        name="mandatory",
        target=lambda: leases.append(
            source.observe_session(
                connection_id=_CONNECTION_ID,
                external_session_id=_EXTERNAL_SESSION,
                deliver=lambda _: None,
            )
        ),
    )

    def wait_until(predicate: Any) -> None:
        deadline = time.monotonic() + 5
        while not predicate():
            assert time.monotonic() < deadline, "registration never queued"
            time.sleep(0.01)

    holder.start()
    assert entered.wait(5)
    queued.start()
    wait_until(lambda: source._session_registration_locks._entries.get(key, (None, 0))[1] == 2)
    mandatory.start()
    wait_until(
        lambda: (
            source._session_registration_locks._entries.get(key, (None, 0))[1] == 3
            and source._session_registration_locks._entries[key][0]._mandatory_waiting == 1
        )
    )
    try:
        release_holder.set()
        holder.join(5)
        assert not holder.is_alive()
        # The holder's optional setup was refused without installing anything.
        assert len(failures) == 1
        assert isinstance(failures[0], DetachedTurnObservationSourceError)
        # The released lock is handed to the pending mandatory registration
        # first, never to the queued optional presentation setup.
        assert second_entered.wait(5)
        assert subscribers == ["holder", "mandatory"]
        assert queued.is_alive()
        proceed_second.set()
        mandatory.join(5)
        queued.join(5)
        assert not mandatory.is_alive() and not queued.is_alive()
        # The queued optional setup reused the operational observation and so
        # never established its own subscriptions; the refused holder's gated
        # call never reached the backend at all.
        assert subscribers == ["holder", "mandatory"]
        assert [call.operation for call in backend.calls()].count("subscribe_hub") == 1
        assert [call.operation for call in backend.calls()].count("subscribe") == 1
        assert len(interests) == len(leases) == 1
    finally:
        release_holder.set()
        proceed_second.set()
        for interest in interests:
            interest.release()
        for lease in leases:
            source.release_observation(lease)
        holder.join(5)
        queued.join(5)
        mandatory.join(5)
    assert source._session_registration_locks._entries == {}


def test_drop_during_presentation_setup_never_installs_stale_observation() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    proceed = threading.Event()
    original_subscribe = backend.subscribe_hub

    def gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        entered.set()
        assert proceed.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = gated_subscribe  # type: ignore[method-assign]
    failures: list[Exception] = []

    def observe() -> None:
        try:
            source.observe_presentation(
                connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
            )
        except DetachedTurnObservationSourceError as error:
            failures.append(error)

    worker = threading.Thread(target=observe)
    worker.start()
    assert entered.wait(5)
    source.drop_connection(_CONNECTION_ID)
    proceed.set()
    worker.join(5)
    assert not worker.is_alive()
    assert len(failures) == 1
    assert not source.connection_attached(_CONNECTION_ID)
    assert source._observations == {}


def test_pending_presentation_limit_does_not_restrict_operational_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(source_module, "_MAX_PENDING_PRESENTATION_REGISTRATIONS", 1)
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    proceed = threading.Event()
    original_subscribe = backend.subscribe_hub

    def gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        if session_id == "pending":
            entered.set()
            assert proceed.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = gated_subscribe  # type: ignore[method-assign]
    interests: list[Any] = []
    worker = threading.Thread(
        target=lambda: interests.append(
            source.observe_presentation(connection_id=_CONNECTION_ID, external_session_id="pending")
        )
    )
    worker.start()
    assert entered.wait(5)
    try:
        with pytest.raises(DetachedTurnObservationSourceError):
            source.observe_presentation(connection_id=_CONNECTION_ID, external_session_id="other")
        lease = source.observe_session(
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
            deliver=lambda _: None,
        )
        source.release_observation(lease)
    finally:
        proceed.set()
        worker.join(5)
    assert not worker.is_alive()
    assert len(interests) == 1
    interests[0].release()


def test_pending_presentation_counts_toward_optional_session_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(source_module, "_MAX_OBSERVED_SESSIONS", 1)
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    entered = threading.Event()
    proceed = threading.Event()
    original_subscribe = backend.subscribe_hub

    def gated_subscribe(session_id: str | None, listener: Any) -> Subscription:
        entered.set()
        assert proceed.wait(5)
        return original_subscribe(session_id, listener)

    backend.subscribe_hub = gated_subscribe  # type: ignore[method-assign]
    interests: list[Any] = []
    worker = threading.Thread(
        target=lambda: interests.append(
            source.observe_presentation(connection_id=_CONNECTION_ID, external_session_id="pending")
        )
    )
    worker.start()
    assert entered.wait(5)
    try:
        with pytest.raises(DetachedTurnObservationSourceError):
            source.observe_presentation(connection_id=_CONNECTION_ID, external_session_id="other")
    finally:
        proceed.set()
        worker.join(5)
    assert not worker.is_alive()
    assert len(interests) == 1
    interests[0].release()


def test_stale_operational_release_cannot_remove_successor_interest() -> None:
    backend = FakeClineSdkBackend()
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    _attach(source, backend)
    first: list[Any] = []
    second: list[Any] = []
    old = source.observe_session(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION, deliver=first.append
    )
    new = source.observe_session(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION, deliver=second.append
    )
    source.release_observation(old)
    backend.emit(_usage_signal_event())
    assert first == []
    assert second[-1].family is TurnEvidenceFamily.TURN_USAGE
    source.release_observation(new)
    source.release_observation(new)
    backend.emit(_usage_signal_event())
    assert len(second) == 1


def test_heartbeat_without_proven_delivery_freshness_is_unknown() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 4, {"requestId": _RUN_ID}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 5, {"requestId": _RUN_ID, "elapsedMs": 30000}
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.LIVENESS
    assert events[0].turn_reference == _RUN_ID
    assert events[0].freshness is TelemetryFreshness.UNKNOWN
    assert presentation.liveness().availability is TelemetryAvailability.UNKNOWN
    assert [e.family for e in delivered] == [TurnEvidenceFamily.TURN_START]
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 5, {"requestId": _RUN_ID, "elapsedMs": 30000}
        )
    )
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 6, {"requestId": "other", "elapsedMs": 60000}
        )
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.completed", 7, {}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 8, {"requestId": _RUN_ID, "elapsedMs": 90000}
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.LIVENESS_INVALIDATED
    assert events[0].turn_reference == _RUN_ID
    assert events[0].freshness is TelemetryFreshness.UNKNOWN
    assert presentation.liveness().availability is TelemetryAvailability.UNKNOWN


def test_unordered_terminal_and_nonmonotonic_heartbeats_do_not_refresh() -> None:
    backend, source, _lease = _observe_session([])
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 1, {"requestId": _RUN_ID}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 2, {"requestId": _RUN_ID, "elapsedMs": 30000}
        )
    )
    assert len(presentation.drain()) == 1
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 3, {"requestId": _RUN_ID, "elapsedMs": 30000}
        )
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.completed", None, {}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 4, {"requestId": _RUN_ID, "elapsedMs": 60000}
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.LIVENESS_INVALIDATED
    assert events[0].turn_reference == _RUN_ID
    assert presentation.liveness().availability is TelemetryAvailability.UNKNOWN


def test_superseding_start_invalidates_previous_turn_liveness() -> None:
    backend, source, _lease = _observe_session([])
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 1, {"requestId": "one"}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 2, {"requestId": "one", "elapsedMs": 30000}
        )
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 3, {"requestId": "two"}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 4, {"requestId": "one", "elapsedMs": 60000}
        )
    )
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 5, {"requestId": "two", "elapsedMs": 30000}
        )
    )
    events = presentation.drain()
    assert [event.kind for event in events] == [
        TelemetryEventKind.LIVENESS,
        TelemetryEventKind.LIVENESS_INVALIDATED,
        TelemetryEventKind.LIVENESS,
    ]
    assert events[1].turn_reference == "one"
    assert events[2].turn_reference == "two"


def test_malformed_successor_start_invalidates_predecessor_attribution() -> None:
    backend, source, _lease = _observe_session([])
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 1, {"requestId": _RUN_ID}))
    backend.emit_hub(ClineHubEvent(_EXTERNAL_SESSION, "run.started", 2, {}))
    backend.emit_hub(
        ClineHubEvent(
            _EXTERNAL_SESSION, "run.heartbeat", 3, {"requestId": _RUN_ID, "elapsedMs": 30000}
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.LIVENESS_INVALIDATED
    assert events[0].turn_reference == _RUN_ID


def test_presentation_notice_and_commentary_are_safe_and_do_not_broaden_pulses() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(
        ClineSessionEvent(
            _EXTERNAL_SESSION,
            "agent_event",
            {
                "event": {
                    "type": "notice",
                    "noticeType": "recovery",
                    "reason": "api_error",
                    "message": "secret error",
                    "metadata": {"secret": "never forward"},
                }
            },
        )
    )
    backend.emit(
        ClineSessionEvent(
            _EXTERNAL_SESSION,
            "agent_event",
            {
                "event": {
                    "type": "content_end",
                    "contentType": "text",
                    "text": "progress",
                }
            },
        )
    )
    events = presentation.drain()
    assert [e.kind for e in events] == [TelemetryEventKind.NOTICE, TelemetryEventKind.COMMENTARY]
    assert events[0].notice_reason == "api_error"
    assert events[1].text == "progress"
    assert "secret" not in repr(events)
    # Notices and commentary feed only the presentation stream; they never
    # broaden into an operational pulse (issue #444).
    assert delivered == []


def test_formal_payload_and_unproven_compaction_phase_are_not_exposed() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(
        ClineSessionEvent(
            _EXTERNAL_SESSION,
            "agent_event",
            {
                "event": {
                    "type": "content_end",
                    "contentType": "text",
                    "text": '{"type":"plan_result","schema_version":1,"plan":"secret"}',
                }
            },
        )
    )
    backend.emit(
        ClineSessionEvent(
            _EXTERNAL_SESSION,
            "agent_event",
            {
                "event": {
                    "type": "notice",
                    "noticeType": "status",
                    "reason": "auto_compaction",
                    "message": "completed secret compaction contents",
                }
            },
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.NOTICE
    assert events[0].notice_reason == "auto_compaction"
    assert "secret" not in repr(events)
    assert delivered == []


def test_recoverable_runtime_error_projects_only_safe_diagnostic_fields() -> None:
    delivered: list[Any] = []
    backend, source, _lease = _observe_session(delivered)
    presentation = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.emit(
        ClineSessionEvent(
            _EXTERNAL_SESSION,
            "agent_event",
            {
                "event": {
                    "type": "error",
                    "errorClass": "rate_limit",
                    "recoverable": True,
                    "iteration": 2,
                    "error": "secret provider response",
                }
            },
        )
    )
    events = presentation.drain()
    assert len(events) == 1
    assert events[0].kind is TelemetryEventKind.RUNTIME_ERROR
    assert events[0].error_class == "rate_limit"
    assert events[0].recoverable is True
    assert "secret" not in repr(events)
    assert delivered == []


def test_an_observation_source_failure_never_links_the_normalized_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The observation-refusal path keeps its prior classification: the typed
    source error carries no cause and no context (issue #612), while the
    safe observation detail rides the seam's own warning."""
    caplog.set_level(logging.WARNING)
    backend = FakeClineSdkBackend()
    backend.queue_connect(ClineSdkOperationRejectedError("hub_connect_timeout"))
    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)

    with pytest.raises(DetachedTurnObservationSourceError) as failed:
        source.attach_connection(connection_id=_CONNECTION_ID, inputs=cast(Any, _Inputs()))

    assert failed.value.reason == DetachedTurnObservationSourceError.ATTACHMENT_FAILED
    # No normalized runtime error is reachable through the surfaced chain:
    # the workflow failure walk can never see it, so the prior registration-
    # refusal classification (external_operation_failed, effect unclassified)
    # is preserved.
    assert failed.value.__cause__ is None
    assert failed.value.__context__ is None
    # ``from None`` suppresses the implicit context; the workflow walk
    # honors the suppression marker.
    assert failed.value.__suppress_context__ is True
    # The safe detail rides the seam's own warning, separately.
    warnings = [r for r in caplog.records if "observation attachment failed" in r.getMessage()]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "runtime_stage=connect" in message
    assert "runtime_reason=connect_timeout" in message
    assert warnings[0].__dict__["openorc.runtime_failure_stage"] == "connect"
    assert warnings[0].__dict__["openorc.runtime_failure_reason"] == "connect_timeout"
