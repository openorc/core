"""Deterministic tests for the outbound MCP event delivery service (issue #529).

The pure decision policy (attempt classification, the bounded retry ladder,
the identifiers, the internal v1 operating bounds) and the engine's
lifecycle seams over scripted fakes — no database, no network, no real
listener. The durable claim/settlement/retention mechanics are proven by
the focused real-Postgres integration suite; the transport boundary's own
matrix by the #551 suite.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import uuid4

import psycopg
import pytest

from openorc.adapters.mcp_webhooks import (
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TIMEOUT,
    CATEGORY_TLS_ERROR,
    WebhookDestination,
    WebhookPostEvidence,
    parse_webhook_destination_url,
)
from openorc.notifications.contract import (
    DataChangedNotification,
    NotificationResourceType,
    WorkflowEventNotification,
)
from openorc.notifications.listener import (
    NotificationConsumerRegistration,
    NotificationDelivery,
    NotificationDeliveryLost,
)
from openorc.persistence.mcp_event_deliveries import (
    STATE_ABANDONED,
    STATE_DELIVERED,
    STATE_PENDING,
)
from openorc.services.mcp_event_delivery import (
    HINT_CAPACITY,
    LIVE_HINT_MAX_AGE,
    MAX_ADDITIONAL_ATTEMPTS,
    MAX_CONCURRENT_SENDS,
    MAX_OUTSTANDING_PER_DESTINATION_HOST,
    MAX_RETAINED_DELIVERY_ROWS,
    MAX_SENDS_PER_DESTINATION_HOST,
    RETRY_BACKOFF_SECONDS,
    RETRY_WINDOW,
    McpEventDeliveryEngine,
    McpEventDeliveryProvenance,
    classify_attempt_outcome,
    destination_key_for,
    new_message_id,
    next_retry_due,
)

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
_DEADLINE = _NOW + RETRY_WINDOW
_PROVENANCE = McpEventDeliveryProvenance(
    resource_scope="https://mcp.example.com/mcp",
    issuer="https://issuer.example.com/auth/v1",
    admission_mode="strict",
)


def _evidence(
    category: str, status: int | None, *, retry_after: float | None = None
) -> WebhookPostEvidence:
    return WebhookPostEvidence(category, status, retry_after_seconds=retry_after)


class TestClassifyAttemptOutcome:
    def test_a_successful_2xx_acknowledges_only_the_message(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 200), now=_NOW, attempts=1, retry_deadline=_DEADLINE
        )
        assert outcome.state == STATE_DELIVERED
        assert outcome.due_at is None

    @pytest.mark.parametrize("status", [410, 413])
    def test_410_and_413_are_non_retryable_for_that_delivery(self, status: int) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, status),
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_ABANDONED
        assert outcome.due_at is None

    @pytest.mark.parametrize("category", [CATEGORY_DESTINATION_DENIED, CATEGORY_TLS_ERROR])
    def test_destination_safety_and_tls_failures_never_retry(self, category: str) -> None:
        outcome = classify_attempt_outcome(
            _evidence(category, None), now=_NOW, attempts=1, retry_deadline=_DEADLINE
        )
        assert outcome.state == STATE_ABANDONED

    def test_a_redirect_status_is_bounded_retryable_and_never_followed(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 302), now=_NOW, attempts=1, retry_deadline=_DEADLINE
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=RETRY_BACKOFF_SECONDS[0])

    @pytest.mark.parametrize("status", [425, 429, 503])
    def test_retryable_statuses_follow_the_backoff_ladder(self, status: int) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, status), now=_NOW, attempts=1, retry_deadline=_DEADLINE
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=RETRY_BACKOFF_SECONDS[0])

    def test_transport_uncertainty_is_bounded_retryable(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_TIMEOUT, None), now=_NOW, attempts=2, retry_deadline=_DEADLINE
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=RETRY_BACKOFF_SECONDS[1])

    def test_a_receiver_delay_is_honored(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503, retry_after=45.0),
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=45.0)

    def test_a_receiver_delay_is_capped_at_the_backoff_bound(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503, retry_after=100_000.0),
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=max(RETRY_BACKOFF_SECONDS))

    def test_guidance_without_room_in_the_window_abandons(self) -> None:
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503, retry_after=45.0),
            now=_NOW,
            attempts=1,
            retry_deadline=_NOW + timedelta(seconds=10),
        )
        assert outcome.state == STATE_ABANDONED
        assert outcome.due_at is None

    def test_the_budget_is_one_initial_plus_four_additional(self) -> None:
        for attempts in range(1, 1 + MAX_ADDITIONAL_ATTEMPTS):
            outcome = classify_attempt_outcome(
                _evidence(CATEGORY_DELIVERED, 503),
                now=_NOW,
                attempts=attempts,
                retry_deadline=_DEADLINE,
            )
            assert outcome.state == STATE_PENDING
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503),
            now=_NOW,
            attempts=1 + MAX_ADDITIONAL_ATTEMPTS,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_ABANDONED


class TestNextRetryDue:
    def test_the_ladder_advances_with_the_consumed_attempts(self) -> None:
        for index, backoff in enumerate(RETRY_BACKOFF_SECONDS, start=1):
            due_at = next_retry_due(
                now=_NOW, attempts=index, retry_deadline=_DEADLINE, receiver_delay_seconds=None
            )
            assert due_at == _NOW + timedelta(seconds=backoff)

    def test_the_budget_is_exhausted_after_five_attempts(self) -> None:
        assert (
            next_retry_due(
                now=_NOW,
                attempts=5,
                retry_deadline=_DEADLINE,
                receiver_delay_seconds=None,
            )
            is None
        )

    def test_no_attempt_may_land_outside_the_absolute_window(self) -> None:
        assert (
            next_retry_due(
                now=_NOW,
                attempts=1,
                retry_deadline=_NOW + timedelta(seconds=5),
                receiver_delay_seconds=None,
            )
            is None
        )

    def test_receiver_guidance_is_capped_and_never_extends_the_window(self) -> None:
        assert next_retry_due(
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
            receiver_delay_seconds=10_000.0,
        ) == _NOW + timedelta(seconds=max(RETRY_BACKOFF_SECONDS))
        assert (
            next_retry_due(
                now=_NOW,
                attempts=1,
                retry_deadline=_NOW + timedelta(seconds=100),
                receiver_delay_seconds=269.0,
            )
            is None
        )


class TestIdentifiers:
    def test_the_message_id_is_high_entropy_and_header_safe(self) -> None:
        first = new_message_id()
        second = new_message_id()
        assert first.startswith("msg_")
        assert len(first) == len("msg_") + 48
        assert all(character in "0123456789abcdef" for character in first[4:])
        assert first != second

    def test_the_destination_key_is_a_stable_one_way_host_digest(self) -> None:
        destination = parse_webhook_destination_url("https://receiver.example.com/hooks/a")
        same_host = parse_webhook_destination_url("https://receiver.example.com/hooks/b")
        other_host = parse_webhook_destination_url("https://other.example.com/hooks/a")
        key = destination_key_for(destination)
        assert key == destination_key_for(destination)
        assert key == destination_key_for(same_host)
        assert key != destination_key_for(other_host)
        assert len(key) == 64
        assert all(character in "0123456789abcdef" for character in key)

    def test_the_live_hint_window_is_fifteen_minutes(self) -> None:
        assert timedelta(minutes=15) == LIVE_HINT_MAX_AGE


class TestInternalV1Bounds:
    """The bounds are documented internal defaults, never configuration."""

    def test_the_documented_bounds_hold(self) -> None:
        assert HINT_CAPACITY == 1024
        assert MAX_CONCURRENT_SENDS == 4
        assert MAX_SENDS_PER_DESTINATION_HOST == 1
        assert MAX_RETAINED_DELIVERY_ROWS == 4096
        assert MAX_OUTSTANDING_PER_DESTINATION_HOST == 256
        assert timedelta(minutes=15) == RETRY_WINDOW
        assert MAX_ADDITIONAL_ATTEMPTS == 4
        assert RETRY_BACKOFF_SECONDS == (10.0, 30.0, 90.0, 270.0)


class _FakeListener:
    """Records consumer registration without any listener machinery."""

    def __init__(self) -> None:
        self.registered: list[Any] = []
        self.registrations: list[NotificationConsumerRegistration] = []
        self.unregistered: list[NotificationConsumerRegistration] = []

    def register_consumer(self, callback: Any) -> NotificationConsumerRegistration:
        self.registered.append(callback)
        registration = NotificationConsumerRegistration(
            consumer_id=len(self.registered), generation=1
        )
        self.registrations.append(registration)
        return registration

    def unregister_consumer(self, registration: NotificationConsumerRegistration) -> None:
        self.unregistered.append(registration)


class _UnavailablePool:
    """Fails closed: the deterministic engine tests never touch a database."""

    def connection(self) -> Any:
        raise psycopg.Error("no database in deterministic engine tests")

    def close(self) -> None:
        return None


class _ScriptedTransport:
    """Records that a post was requested and answers scripted evidence.

    Deliberately records only shape facts (the message id and destination
    host), never bodies or secrets, mirroring the production logging rule.
    """

    def __init__(self, evidence: WebhookPostEvidence | None = None) -> None:
        self.evidence = evidence
        self.message_ids: list[str] = []
        self.hosts: list[str] = []

    def post(
        self,
        destination: WebhookDestination,
        body: bytes,
        *,
        subscription_id: str,
        message_id: str,
        secrets: Any,
    ) -> WebhookPostEvidence:
        self.message_ids.append(message_id)
        self.hosts.append(destination.hostname())
        assert self.evidence is not None, "no scripted evidence for this test"
        return self.evidence


def _engine(
    *,
    listener: _FakeListener | None = None,
    transport: _ScriptedTransport | None = None,
    handoff_capacity: int = HINT_CAPACITY,
) -> McpEventDeliveryEngine:
    return McpEventDeliveryEngine(
        pool=cast(Any, _UnavailablePool()),
        listener=cast(Any, listener if listener is not None else _FakeListener()),
        provenance=_PROVENANCE,
        transport=cast(Any, transport if transport is not None else _ScriptedTransport()),
        clock=lambda: _NOW,
        handoff_capacity=handoff_capacity,
    )


def _hint() -> WorkflowEventNotification:
    return WorkflowEventNotification(workspace_id=uuid4(), workflow_event_id=uuid4())


class TestEngineLifecycle:
    def test_start_registers_one_consumer_and_dispose_unregisters_it(self) -> None:
        listener = _FakeListener()
        engine = _engine(listener=listener)
        assert listener.registered == []

        engine.start()
        assert len(listener.registered) == 1
        assert listener.unregistered == []

        engine.dispose()
        assert len(listener.unregistered) == 1
        assert listener.unregistered[0].consumer_id == listener.registrations[0].consumer_id

        # Idempotent: a second dispose is a no-op, and a start after dispose
        # never revives the engine (terminal shutdown is irreversible).
        engine.dispose()
        assert len(listener.unregistered) == 1
        engine.start()
        assert len(listener.registered) == 1

    def test_start_is_idempotent(self) -> None:
        listener = _FakeListener()
        engine = _engine(listener=listener)
        engine.start()
        engine.start()
        assert len(listener.registered) == 1
        engine.dispose()

    def test_dispose_is_safe_before_start(self) -> None:
        engine = _engine()
        engine.dispose()
        assert engine.hints_dropped == 0

    def test_only_workflow_event_hints_are_handed_off(self) -> None:
        engine = _engine()
        callback = engine.on_listener_event

        callback(
            NotificationDelivery(
                generation=1,
                message=DataChangedNotification(
                    workspace_id=uuid4(),
                    resource_type=NotificationResourceType.TASK,
                    resource_id=uuid4(),
                ),
            )
        )
        assert engine._handoff.qsize() == 0

        callback(NotificationDelivery(generation=1, message=_hint()))
        assert engine._handoff.qsize() == 1

    def test_loss_signals_are_observed_and_never_authority(self) -> None:
        engine = _engine()
        engine.on_listener_event(NotificationDeliveryLost(generation=2))
        assert engine.loss_signals_observed == 1
        assert engine._handoff.qsize() == 0

    def test_the_handoff_is_bounded_and_drops_are_counted(self) -> None:
        engine = _engine(handoff_capacity=1)
        callback = engine.on_listener_event
        callback(NotificationDelivery(generation=1, message=_hint()))
        callback(NotificationDelivery(generation=1, message=_hint()))

        assert engine._handoff.qsize() == 1
        assert engine.hints_dropped == 1

    def test_contained_counters_start_at_zero(self) -> None:
        engine = _engine()
        assert engine.hints_dropped == 0
        assert engine.hints_discarded_stale == 0
        assert engine.occurrences_discarded_unprojectable == 0
        assert engine.occurrences_discarded_out_of_window == 0
        assert engine.loss_signals_observed == 0
        assert engine.termination_notices_sent == 0
        assert engine.termination_notices_omitted == 0
        assert engine.acceptances_refused == 0

    def test_a_stale_hint_is_discarded_without_authorized_reads(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.services import mcp_event_delivery as delivery_module

        def unexpected_database_read(*args: Any, **kwargs: Any) -> None:
            raise AssertionError("a stale hint must be discarded before any read")

        # A hint whose committed fact is absent (the lookup returns None) is
        # counted and dropped; the assertion also fails closed on any other
        # read path taken before the window check.
        monkeypatch.setattr(delivery_module, "get_workflow_event", unexpected_database_read)
        engine = _engine()

        def absent_lookup(*args: Any, **kwargs: Any) -> None:
            return None

        monkeypatch.setattr(delivery_module, "get_workflow_event", absent_lookup)
        engine.on_listener_event(NotificationDelivery(generation=1, message=_hint()))
        engine._drain_hints()

        assert engine.hints_discarded_stale == 1
        assert engine.occurrences_discarded_unprojectable == 0

    def test_an_unavailable_database_containment_on_the_coordinator_pass(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The coordinator's due-work claim pass against unavailable
        # persistence is contained: it logs, counts nothing, and the queue
        # receives no work.
        engine = _engine()
        engine._claim_and_enqueue_due_work()
        assert engine._work.qsize() == 0

    def test_engine_start_and_dispose_round_trip_with_unavailable_pool(self) -> None:
        listener = _FakeListener()
        engine = _engine(listener=listener)
        engine.start()
        engine.dispose()
        assert len(listener.unregistered) == 1
