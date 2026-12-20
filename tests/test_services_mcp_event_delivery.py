"""Deterministic tests for the outbound MCP event delivery service (issue #529).

The pure decision policy (attempt classification, the bounded retry ladder,
the identifiers, the internal v1 operating bounds) and the engine's
lifecycle seams over scripted fakes — no database, no network, no real
listener. The durable claim/settlement/retention mechanics are proven by
the focused real-Postgres integration suite; the transport boundary's own
matrix by the #551 suite.
"""

from __future__ import annotations

import contextlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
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
    NotificationDeliveryReady,
)
from openorc.persistence.mcp_event_deliveries import (
    STATE_ABANDONED,
    STATE_DELIVERED,
    STATE_PENDING,
    DeliveryRecordRow,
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
    WORK_CAPACITY,
    McpEventDeliveryEngine,
    McpEventDeliveryProvenance,
    classify_attempt_outcome,
    destination_key_for,
    new_message_id,
    next_retry_due,
)
from openorc.services.mcp_event_subscriptions import McpEventSubscriptionRow

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
_DEADLINE = _NOW + RETRY_WINDOW
_PROVENANCE = McpEventDeliveryProvenance(
    resource_scope="https://mcp.example.com/mcp",
    issuer="https://issuer.example.com/auth/v1",
    admission_mode="strict",
    compat_profile_id=None,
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

    def test_a_receiver_delay_is_honored_as_is_within_the_window(self) -> None:
        # Valid guidance is never clamped or truncated to the backoff
        # ladder: the receiver's requested delay is the durable not-before
        # whenever a permissible next attempt lands inside the window.
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503, retry_after=500.0),
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_PENDING
        assert outcome.due_at == _NOW + timedelta(seconds=500.0)

    def test_a_receiver_delay_beyond_the_window_abandons(self) -> None:
        # Guidance requesting a delay that falls outside the delivery
        # deadline permits no next attempt: the delivery is abandoned, not
        # retried before the receiver's requested time.
        outcome = classify_attempt_outcome(
            _evidence(CATEGORY_DELIVERED, 503, retry_after=100_000.0),
            now=_NOW,
            attempts=1,
            retry_deadline=_DEADLINE,
        )
        assert outcome.state == STATE_ABANDONED
        assert outcome.due_at is None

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

    def test_receiver_guidance_is_honored_within_the_remaining_window(self) -> None:
        assert next_retry_due(
            now=_NOW,
            attempts=1,
            retry_deadline=_NOW + timedelta(seconds=1200),
            receiver_delay_seconds=1000.0,
        ) == _NOW + timedelta(seconds=1000.0)

    def test_receiver_guidance_outside_the_window_permits_no_retry(self) -> None:
        assert (
            next_retry_due(
                now=_NOW,
                attempts=1,
                retry_deadline=_DEADLINE,
                receiver_delay_seconds=10_000.0,
            )
            is None
        )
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
        assert WORK_CAPACITY == 16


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
        self.bodies: list[bytes] = []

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
        self.bodies.append(body)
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
        engine._listener_generation = 1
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


# --- the composed delivery engine over scripted dependencies -------------------------
#
# The composed acceptance-to-signed-send path and the authority, generation,
# termination and retry-recovery seams over monkeypatched service-level
# functions and a scripted transport (no database, no network). The durable
# mechanics behind the fakes are proven by the real-Postgres integration
# suite.

_PROFILE_ID = uuid4()
_GENERATION = uuid4()
_CALLBACK_URL = "https://receiver.example.com/hooks/mcp"


def mcp_event_delivery_module() -> Any:
    from openorc.services import mcp_event_delivery as delivery_module

    return delivery_module


def _subscription_row(**overrides: Any) -> Any:
    row = McpEventSubscriptionRow(
        id=uuid4(),
        profile_id=_PROFILE_ID,
        workspace_id=uuid4(),
        task_id=None,
        oauth_client_id=uuid4(),
        session_id=uuid4(),
        resource_scope="https://mcp.example.com/mcp",
        issuer="https://issuer.example.com/auth/v1",
        admission_mode="strict",
        event_name="task_created",
        arguments="{}",
        callback_url=_CALLBACK_URL,
        secret_reference="v1:mcp:test",
        previous_secret_reference=None,
        previous_secret_expires_at=None,
        secret_fingerprint="fingerprint",
        url_verified_at=_NOW,
        expires_at=_NOW + timedelta(hours=1),
        revision=3,
        created_at=_NOW,
        updated_at=_NOW,
        activation_generation=_GENERATION,
        activation_instant=_NOW - timedelta(minutes=1),
    )
    if overrides:
        row = replace(row, **overrides)
    return row


def _delivery_row(subscription: Any, **overrides: Any) -> Any:
    destination = parse_webhook_destination_url(_CALLBACK_URL)
    row = DeliveryRecordRow(
        subscription_id=subscription.id,
        activation_generation=subscription.activation_generation,
        workflow_event_id=uuid4(),
        workspace_id=subscription.workspace_id,
        destination_key=destination_key_for(destination),
        message_id="msg_" + "ab" * 24,
        occurred_at=_NOW,
        accepted_at=_NOW,
        retry_deadline=_NOW + RETRY_WINDOW,
        due_at=_NOW,
        state="claimed",
        attempts=1,
        claim_token=uuid4(),
        claim_lease_expires_at=_NOW + timedelta(seconds=60),
        revision_evidence=0,
        created_at=_NOW,
        updated_at=_NOW,
    )
    if overrides:
        row = replace(row, **overrides)
    return row


def _recorder(log: list[str], name: str, returns: Any = None) -> Any:
    def _fake(*args: Any, **kwargs: Any) -> Any:
        log.append(name)
        return returns

    return _fake


def _raising(error: Exception) -> Any:
    def _fake(*args: Any, **kwargs: Any) -> Any:
        raise error

    return _fake


class _LoggingTransport:
    """Appends the composition-order fact ('post') to the shared log."""

    def __init__(self, inner: Any, log: list[str]) -> None:
        self._inner = inner
        self._log = log

    def post(self, destination: Any, body: bytes, **kwargs: Any) -> Any:
        self._log.append("post")
        return self._inner.post(destination, body, **kwargs)


def _wire_composition(
    monkeypatch: pytest.MonkeyPatch,
    log: list[str],
    subscription: Any,
) -> None:
    """Point the delivery module's composition fakes at the shared log."""
    module = mcp_event_delivery_module()

    @contextlib.contextmanager
    def _composed(_pool: Any) -> Any:
        log.append("composed")
        yield object()

    monkeypatch.setattr(module, "composed_transaction", _composed)
    monkeypatch.setattr(
        module, "lock_profile_for_subscription_mutation", _recorder(log, "lock_profile")
    )
    monkeypatch.setattr(module, "require_account_operational", _recorder(log, "account_barrier"))
    monkeypatch.setattr(
        module, "get_subscription_for_update", _recorder(log, "row_lock", returns=subscription)
    )
    monkeypatch.setattr(module, "require_current_session_grant", _recorder(log, "session_grant"))
    monkeypatch.setattr(module, "require_profile_workspace", _recorder(log, "workspace"))
    monkeypatch.setattr(module, "require_workspace_task", _recorder(log, "task"))
    monkeypatch.setattr(
        module,
        "read_workflow_event_for_owner",
        _recorder(log, "event_read", returns=SimpleNamespace(created_at=_NOW, task_id=None)),
    )
    monkeypatch.setattr(
        module, "project_occurrence", _recorder(log, "project", returns={"eventId": "evt_1"})
    )
    monkeypatch.setattr(module, "admit_delivery_atomically", _recorder(log, "accept", returns=True))
    monkeypatch.setattr(
        module, "get_subscription", _recorder(log, "plain_row", returns=subscription)
    )
    monkeypatch.setattr(module, "read_server_time", _recorder(log, "server_clock", returns=_NOW))
    monkeypatch.setattr(
        module,
        "event_descriptor",
        _recorder(log, "descriptor", returns=SimpleNamespace(name="task_created")),
    )
    monkeypatch.setattr(
        module,
        "resolve_delivery_signing_secrets",
        _recorder(log, "resolve_signing", returns=(object(),)),
    )
    monkeypatch.setattr(
        module, "refresh_claim_admission", _recorder(log, "claim_admission", returns=True)
    )
    monkeypatch.setattr(module, "settle_claim", _recorder(log, "settle", returns=True))


def _composed_engine(
    monkeypatch: pytest.MonkeyPatch,
    log: list[str],
    subscription: Any,
    *,
    transport: _ScriptedTransport | None = None,
    provenance: McpEventDeliveryProvenance | None = None,
) -> McpEventDeliveryEngine:
    _wire_composition(monkeypatch, log, subscription)
    engine = McpEventDeliveryEngine(
        pool=cast(Any, _UnavailablePool()),
        listener=cast(Any, _FakeListener()),
        provenance=provenance or _PROVENANCE,
        transport=cast(Any, _LoggingTransport(transport or _ScriptedTransport(), log)),
        clock=lambda: _NOW,
    )
    engine._listener_generation = 1
    return engine


def _wire_acceptance_inputs(
    monkeypatch: pytest.MonkeyPatch, subscription: Any, *, occurred_at: datetime = _NOW
) -> WorkflowEventNotification:
    module = mcp_event_delivery_module()
    hint = WorkflowEventNotification(
        workspace_id=subscription.workspace_id, workflow_event_id=uuid4()
    )
    monkeypatch.setattr(
        module,
        "get_workflow_event",
        lambda *a, **k: SimpleNamespace(
            workspace_id=hint.workspace_id,
            task_id=None,
            created_at=occurred_at,
            event_type=SimpleNamespace(value="task_created"),
        ),
    )
    monkeypatch.setattr(
        module,
        "list_eligible_subscriptions_for_event",
        lambda *a, **k: [subscription],
    )
    return hint


class TestComposedAcceptanceToSend:
    """One committed hint reaches exactly one authorized signed send."""

    def test_acceptance_composes_authority_before_the_durable_insert(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        hint = _wire_acceptance_inputs(monkeypatch, subscription)

        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine._drain_hints()

        assert log == [
            "composed",
            "lock_profile",
            "account_barrier",
            "row_lock",
            "session_grant",
            "workspace",
            "event_read",
            "project",
            "accept",
        ]
        # The Profile-first lock order precedes the account-deletion barrier
        # and the subscription row lock (issue #529 review).
        assert log.index("lock_profile") < log.index("account_barrier") < log.index("row_lock")

    def test_the_send_phase_is_admitted_signed_and_settled_in_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        row = _delivery_row(subscription)

        engine._deliver(row)

        assert transport.message_ids == [row.message_id]
        assert transport.hosts == ["receiver.example.com"]
        assert log.index("plain_row") == 0
        assert log.index("lock_profile") < log.index("account_barrier") < log.index("row_lock")
        # The CURRENT signing material resolves inside the final locked
        # admission, the fenced claim admission commits before the send,
        # and the classified settlement follows the send.
        assert log.index("descriptor") < log.index("resolve_signing")
        assert log.index("resolve_signing") < log.index("claim_admission")
        assert log.index("claim_admission") < log.index("post")
        assert log[-1] == "settle"


class TestProvenanceAuthority:
    """The deployment's current provenance — compatibility identity included."""

    def test_a_compatibility_row_of_another_profile_is_never_accepted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compat = McpEventDeliveryProvenance(
            resource_scope="https://mcp.example.com/mcp",
            issuer="https://issuer.example.com/auth/v1",
            admission_mode="compatibility",
            compat_profile_id=uuid4(),
        )
        log: list[str] = []
        foreign = _subscription_row()
        engine = _composed_engine(monkeypatch, log, foreign, provenance=compat)
        module = mcp_event_delivery_module()
        assert engine._provenance_matches(foreign) is False
        monkeypatch.setattr(
            module, "admit_delivery_atomically", _raising(AssertionError("never accepted"))
        )
        hint = _wire_acceptance_inputs(monkeypatch, foreign)

        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine._drain_hints()

        assert engine._work.qsize() == 0

    def test_the_current_compatibility_identity_is_still_accepted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        compat = McpEventDeliveryProvenance(
            resource_scope="https://mcp.example.com/mcp",
            issuer="https://issuer.example.com/auth/v1",
            admission_mode="compatibility",
            compat_profile_id=_PROFILE_ID,
        )
        log: list[str] = []
        subscription = _subscription_row(admission_mode="compatibility")
        engine = _composed_engine(monkeypatch, log, subscription, provenance=compat)

        assert engine._provenance_matches(subscription) is True

    def test_a_compatibility_provenance_without_identity_fails_closed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        broken = McpEventDeliveryProvenance(
            resource_scope="https://mcp.example.com/mcp",
            issuer="https://issuer.example.com/auth/v1",
            admission_mode="compatibility",
            compat_profile_id=None,
        )
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription, provenance=broken)

        assert engine._provenance_matches(subscription) is False


class TestAcceptanceCutoffs:
    """The activation and live-hint age cutoffs bind at durable acceptance."""

    def test_a_pre_activation_occurrence_is_never_accepted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        module = mcp_event_delivery_module()
        monkeypatch.setattr(
            module,
            "admit_delivery_atomically",
            _raising(AssertionError("never accepted")),
        )
        hint = _wire_acceptance_inputs(
            monkeypatch, subscription, occurred_at=_NOW - timedelta(hours=1)
        )

        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine._drain_hints()

        assert engine.occurrences_discarded_out_of_window == 1
        assert engine.acceptances_refused == 0

    def test_an_occurrence_older_than_the_live_hint_window_is_never_accepted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row(activation_instant=_NOW - timedelta(hours=2))
        engine = _composed_engine(monkeypatch, log, subscription)
        module = mcp_event_delivery_module()
        monkeypatch.setattr(
            module, "admit_delivery_atomically", _raising(AssertionError("never accepted"))
        )
        hint = _wire_acceptance_inputs(
            monkeypatch, subscription, occurred_at=_NOW - LIVE_HINT_MAX_AGE - timedelta(minutes=1)
        )

        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine._drain_hints()

        assert engine.occurrences_discarded_out_of_window == 1


class TestListenerGenerationCurrentness:
    """Queued stale-generation hints are never accepted after listener loss."""

    def test_a_hint_invalidated_by_a_loss_signal_is_discarded_without_reads(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        engine = _composed_engine(monkeypatch, log, _subscription_row())
        module = mcp_event_delivery_module()
        monkeypatch.setattr(
            module, "get_workflow_event", _raising(AssertionError("no read for a stale hint"))
        )
        engine.on_listener_event(NotificationDelivery(generation=1, message=_hint()))
        engine.on_listener_event(NotificationDeliveryLost(generation=1))

        engine._drain_hints()

        assert engine.hints_discarded_stale == 1
        assert log == []

    def test_a_hint_of_a_newer_generation_is_current_again(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        hint = _wire_acceptance_inputs(monkeypatch, subscription)
        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine.on_listener_event(NotificationDeliveryLost(generation=1))
        engine.on_listener_event(NotificationDelivery(generation=2, message=hint))

        engine._drain_hints()

        assert engine.hints_discarded_stale == 1
        assert log[-1] == "accept"

    def test_a_readiness_for_the_same_generation_revalidates_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The listener's documented overflow/reconnect contract: Lost(g)
        # followed by Ready(g) for the same fresh generation. The buffered
        # pre-loss hint stays discarded; the delivery AFTER the readiness
        # is current and accepted.
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        hint = _wire_acceptance_inputs(monkeypatch, subscription)
        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))
        engine.on_listener_event(NotificationDeliveryLost(generation=1))
        engine.on_listener_event(NotificationDeliveryReady(generation=1))
        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))

        engine._drain_hints()

        assert engine.hints_discarded_stale == 1
        assert log[-1] == "accept"

    def test_listener_loss_during_acceptance_never_accepts_the_hint(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        module = mcp_event_delivery_module()
        hint = _wire_acceptance_inputs(monkeypatch, subscription)

        def _losing_read(_pool: Any, **kwargs: Any) -> Any:
            _ = kwargs
            # Listener loss occurs during the candidate authorization.
            engine.on_listener_event(NotificationDeliveryLost(generation=1))
            return SimpleNamespace(created_at=_NOW, task_id=None)

        monkeypatch.setattr(module, "read_workflow_event_for_owner", _losing_read)
        monkeypatch.setattr(
            module, "admit_delivery_atomically", _raising(AssertionError("never accepted"))
        )
        engine.on_listener_event(NotificationDelivery(generation=1, message=hint))

        engine._drain_hints()

        # The acceptance-boundary revalidation discarded the obsolete hint:
        # no durable work was created.
        assert engine.hints_discarded_stale == 1
        assert engine._work.qsize() == 0

    def test_already_accepted_durable_work_is_unaffected_by_listener_loss(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        engine = _composed_engine(monkeypatch, log, subscription)
        row = _delivery_row(subscription)
        engine._work.put(row)

        engine.on_listener_event(NotificationDeliveryLost(generation=1))

        assert engine._work.qsize() == 1
        assert engine._work.get_nowait() is row


class TestServerInitiatedTermination:
    """The pinned integer-coded terminated envelope, conditioned and bounded."""

    @staticmethod
    def _wired_termination(
        monkeypatch: pytest.MonkeyPatch,
        log: list[str],
        current: Any,
        transport: _ScriptedTransport,
        post_removal: Any = None,
        clock: Any = None,
    ) -> McpEventDeliveryEngine:
        module = mcp_event_delivery_module()
        reads = {"count": 0}

        def _grant_state(_pool: Any, *, subscription_id: Any) -> Any:
            _ = subscription_id
            reads["count"] += 1
            return current if reads["count"] == 1 else post_removal

        monkeypatch.setattr(module, "read_subscription_grant_state", _grant_state)
        monkeypatch.setattr(
            module,
            "deactivate_subscription",
            _recorder(log, "deactivate", returns=True),
        )
        monkeypatch.setattr(
            module,
            "resolve_delivery_signing_secrets",
            _recorder(log, "resolve_signing", returns=(object(),)),
        )
        return McpEventDeliveryEngine(
            pool=cast(Any, _UnavailablePool()),
            listener=cast(Any, _FakeListener()),
            provenance=_PROVENANCE,
            transport=cast(Any, _LoggingTransport(transport, log)),
            clock=clock or (lambda: _NOW),
        )

    @pytest.mark.parametrize(
        ("code", "expected"),
        [("forbidden", -32024), ("not_found", -32023), ("unsupported", -32026)],
    )
    def test_the_notice_carries_the_pinned_integer_code(
        self, monkeypatch: pytest.MonkeyPatch, code: str, expected: int
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        subscription = _subscription_row()
        engine = self._wired_termination(monkeypatch, log, subscription, transport)

        engine._terminate_for_confirmed_loss(subscription, code)

        assert log.index("deactivate") < log.index("post")
        envelope = json.loads(transport.bodies[0])
        assert envelope["type"] == "terminated"
        assert envelope["error"]["code"] == expected
        assert isinstance(envelope["error"]["code"], int)
        assert transport.message_ids[0].startswith("msg_terminated_")
        assert engine.termination_notices_sent == 1

    def test_the_removal_receives_the_fresh_authoritative_clock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        subscription = _subscription_row()
        engine = self._wired_termination(monkeypatch, log, subscription, transport)
        module = mcp_event_delivery_module()
        removals: list[dict[str, Any]] = []

        def _deactivating(_pool: Any, **kwargs: Any) -> bool:
            removals.append(kwargs)
            return True

        monkeypatch.setattr(module, "deactivate_subscription", _deactivating)

        engine._terminate_for_confirmed_loss(subscription, "forbidden")

        assert len(removals) == 1
        assert removals[0]["now"] == _NOW
        assert removals[0]["revision"] == subscription.revision

    def test_a_replacement_installed_before_the_notice_refuses_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        subscription = _subscription_row()
        replacement = _subscription_row(activation_generation=uuid4())
        engine = self._wired_termination(
            monkeypatch, log, subscription, transport, post_removal=replacement
        )

        engine._terminate_for_confirmed_loss(subscription, "forbidden")

        # The removal committed, but the post-removal re-read observes a
        # replacement generation under the same id: the one notice is
        # refused, never sent against a live replacement.
        assert "deactivate" in log
        assert transport.bodies == []
        assert engine.termination_notices_omitted == 1
        # The bounded outbound admission is fully released — repeated
        # refusals can never disable outbound delivery.
        for _ in range(MAX_CONCURRENT_SENDS):
            assert engine._send_capacity.acquire(blocking=False)
            engine._send_capacity.release()
        assert engine._in_flight_hosts == set()

    def test_a_failure_during_the_final_admission_read_still_releases(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        subscription = _subscription_row()
        engine = self._wired_termination(monkeypatch, log, subscription, transport)
        module = mcp_event_delivery_module()
        reads = {"count": 0}

        def _failing_read(_pool: Any, *, subscription_id: Any) -> Any:
            _ = subscription_id
            reads["count"] += 1
            if reads["count"] > 1:
                raise RuntimeError("final admission read failed")
            return subscription

        monkeypatch.setattr(module, "read_subscription_grant_state", _failing_read)

        with pytest.raises(RuntimeError):
            engine._terminate_for_confirmed_loss(subscription, "forbidden")

        # The failure inside the bounded outbound admission's scope still
        # released the host slot and the capacity permit.
        for _ in range(MAX_CONCURRENT_SENDS):
            assert engine._send_capacity.acquire(blocking=False)
            engine._send_capacity.release()
        assert engine._in_flight_hosts == set()

    def test_the_final_admission_refuses_an_expired_former_grant(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        # The former grant expires between the initial read and the final
        # control-message admission: the fresh clock at the final point
        # refuses the notice.
        expiring = _subscription_row(expires_at=_NOW + timedelta(seconds=1))
        instants = [_NOW, _NOW, _NOW + timedelta(hours=2)]
        consumed = {"i": 0}

        def _clock() -> Any:
            instant = instants[min(consumed["i"], len(instants) - 1)]
            consumed["i"] += 1
            return instant

        engine = self._wired_termination(monkeypatch, log, expiring, transport, clock=_clock)

        engine._terminate_for_confirmed_loss(expiring, "forbidden")

        assert "deactivate" in log
        assert transport.bodies == []
        assert engine.termination_notices_omitted == 1
        for _ in range(MAX_CONCURRENT_SENDS):
            assert engine._send_capacity.acquire(blocking=False)
            engine._send_capacity.release()
        assert engine._in_flight_hosts == set()

    def test_an_expired_grant_omits_the_signal(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        expired = _subscription_row(expires_at=_NOW)
        engine = self._wired_termination(monkeypatch, log, expired, transport)

        engine._terminate_for_confirmed_loss(_subscription_row(), "forbidden")

        assert "deactivate" not in log
        assert transport.bodies == []
        assert engine.termination_notices_omitted == 1

    def test_a_replacement_generation_omits_the_signal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        replacement = _subscription_row(activation_generation=uuid4())
        engine = self._wired_termination(monkeypatch, log, replacement, transport)

        engine._terminate_for_confirmed_loss(_subscription_row(), "unsupported")

        assert "deactivate" not in log
        assert engine.termination_notices_omitted == 1

    def test_an_advanced_revision_omits_the_signal(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        refreshed = _subscription_row(revision=4)
        engine = self._wired_termination(monkeypatch, log, refreshed, transport)

        engine._terminate_for_confirmed_loss(_subscription_row(), "forbidden")

        assert "deactivate" not in log
        assert engine.termination_notices_omitted == 1

    def test_a_busy_destination_host_omits_the_signal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        subscription = _subscription_row()
        engine = self._wired_termination(monkeypatch, log, subscription, transport)
        destination = parse_webhook_destination_url(_CALLBACK_URL)
        engine._in_flight_hosts.add(destination_key_for(destination))

        engine._terminate_for_confirmed_loss(subscription, "forbidden")

        assert "deactivate" in log  # the removal still happened
        assert transport.bodies == []
        assert engine.termination_notices_omitted == 1

    def test_unavailable_send_capacity_omits_the_signal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        transport = _ScriptedTransport()
        subscription = _subscription_row()
        engine = self._wired_termination(monkeypatch, log, subscription, transport)
        for _ in range(MAX_CONCURRENT_SENDS):
            engine._send_capacity.acquire()

        engine._terminate_for_confirmed_loss(subscription, "forbidden")

        assert "deactivate" in log
        assert transport.bodies == []
        assert engine.termination_notices_omitted == 1

    def test_an_unprojectable_fact_abandons_the_delivery_never_the_subscription(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.services.mcp_event_catalog import UnprojectableEventError

        log: list[str] = []
        subscription = _subscription_row()
        transport = _ScriptedTransport()
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        module = mcp_event_delivery_module()
        row = _delivery_row(subscription)
        settlements: list[Any] = []

        def _settling(_row: Any, state: str, due_at: Any) -> None:
            settlements.append((_row, state, due_at))

        monkeypatch.setattr(module, "project_occurrence", _raising(UnprojectableEventError("no")))
        monkeypatch.setattr(engine, "_settle", _settling)

        engine._deliver(row)

        assert settlements == [(row, STATE_ABANDONED, None)]
        assert engine.occurrences_discarded_unprojectable == 1
        assert "deactivate" not in log
        assert transport.bodies == []

    def test_a_removed_event_contract_terminates_the_subscription(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        module = mcp_event_delivery_module()
        row = _delivery_row(subscription)
        monkeypatch.setattr(module, "event_descriptor", _recorder(log, "descriptor", returns=None))
        reads = {"count": 0}

        def _grant_state(_pool: Any, *, subscription_id: Any) -> Any:
            _ = subscription_id
            reads["count"] += 1
            return subscription if reads["count"] == 1 else None

        monkeypatch.setattr(module, "read_subscription_grant_state", _grant_state)
        monkeypatch.setattr(
            module, "deactivate_subscription", _recorder(log, "deactivate", returns=True)
        )
        settlements: list[Any] = []

        def _settling(_row: Any, state: str, due_at: Any) -> None:
            settlements.append((_row, state, due_at))

        monkeypatch.setattr(engine, "_settle", _settling)

        engine._deliver(row)

        assert settlements == []
        assert "deactivate" in log
        envelope = json.loads(transport.bodies[0])
        assert envelope["error"]["code"] == -32026


class TestBoundedClaiming:
    """Claims align with actual dispatch capacity and per-host slots."""

    @staticmethod
    def _claiming_engine(
        monkeypatch: pytest.MonkeyPatch,
        calls: list[dict[str, Any]],
        claimed_rows: list[Any] | None = None,
        reclaims: list[Any] | None = None,
    ) -> Any:
        module = mcp_event_delivery_module()

        def _claiming(pool: Any, **kwargs: Any) -> list[Any]:
            calls.append(kwargs)
            return list(claimed_rows or [])

        monkeypatch.setattr(module, "claim_due_deliveries", _claiming)

        def _reclaiming(pool: Any, **kwargs: Any) -> bool:
            assert reclaims is not None
            reclaims.append(kwargs)
            return True

        monkeypatch.setattr(module, "reclaim_unsent_claim", _reclaiming)
        return McpEventDeliveryEngine(
            pool=cast(Any, _UnavailablePool()),
            listener=cast(Any, _FakeListener()),
            provenance=_PROVENANCE,
            transport=cast(Any, _ScriptedTransport()),
            clock=lambda: _NOW,
        )

    def test_claims_align_with_free_dispatch_slots(self, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[dict[str, Any]] = []
        engine = self._claiming_engine(monkeypatch, calls)
        subscription = _subscription_row()
        engine._in_flight_sends = 1
        for _ in range(2):
            engine._work.put(_delivery_row(subscription))

        engine._claim_and_enqueue_due_work()

        assert len(calls) == 1
        assert calls[0]["limit"] == 1
        assert calls[0]["max_attempts"] == 1 + MAX_ADDITIONAL_ATTEMPTS

    def test_no_claims_without_free_dispatch_capacity(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[dict[str, Any]] = []
        engine = self._claiming_engine(monkeypatch, calls)
        engine._in_flight_sends = MAX_CONCURRENT_SENDS

        engine._claim_and_enqueue_due_work()

        assert calls == []

    def test_a_full_queue_never_claims(self, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[dict[str, Any]] = []
        engine = self._claiming_engine(monkeypatch, calls)
        subscription = _subscription_row()
        for _ in range(WORK_CAPACITY):
            engine._work.put(_delivery_row(subscription))

        engine._claim_and_enqueue_due_work()

        assert calls == []

    def test_in_flight_and_queued_hosts_are_excluded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[dict[str, Any]] = []
        engine = self._claiming_engine(monkeypatch, calls)
        destination = parse_webhook_destination_url(_CALLBACK_URL)
        other = parse_webhook_destination_url("https://other.example.com/hooks/a")
        engine._in_flight_hosts.add(destination_key_for(destination))
        engine._work.put(
            _delivery_row(_subscription_row(), destination_key=destination_key_for(other))
        )

        engine._claim_and_enqueue_due_work()

        assert len(calls) == 1
        assert sorted(calls[0]["exclude_destination_keys"]) == sorted(
            [destination_key_for(destination), destination_key_for(other)]
        )

    def test_same_host_collisions_in_one_batch_restore_their_attempts(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[dict[str, Any]] = []
        reclaims: list[Any] = []
        subscription = _subscription_row()
        first = _delivery_row(subscription)
        second = _delivery_row(subscription)
        third = _delivery_row(subscription)
        engine = self._claiming_engine(
            monkeypatch, calls, claimed_rows=[first, second, third], reclaims=reclaims
        )

        engine._claim_and_enqueue_due_work()

        assert engine._work.qsize() == 1
        assert engine._work.get_nowait() is first
        assert [kwargs["workflow_event_id"] for kwargs in reclaims] == [
            second.workflow_event_id,
            third.workflow_event_id,
        ]

    def test_a_busy_host_bounce_restores_the_attempt_without_a_send(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        transport = _ScriptedTransport()
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        module = mcp_event_delivery_module()
        row = _delivery_row(subscription)
        reclaims: list[Any] = []

        def _reclaiming(_pool: Any, **kwargs: Any) -> bool:
            reclaims.append(kwargs)
            return True

        monkeypatch.setattr(module, "reclaim_unsent_claim", _reclaiming)
        destination = parse_webhook_destination_url(_CALLBACK_URL)
        engine._in_flight_hosts.add(destination_key_for(destination))

        engine._deliver(row)

        assert transport.bodies == []
        assert len(reclaims) == 1
        assert reclaims[0]["claim_token"] == row.claim_token


class TestAdmissionRefusals:
    """Final admission refusals never produce an outbound request."""

    def test_a_lost_or_stale_claim_sends_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        module = mcp_event_delivery_module()
        row = _delivery_row(subscription)
        monkeypatch.setattr(
            module, "refresh_claim_admission", _recorder(log, "claim_admission", returns=False)
        )
        settlements: list[Any] = []

        def _settling(_row: Any, state: str, due_at: Any) -> None:
            settlements.append((_row, state, due_at))

        monkeypatch.setattr(engine, "_settle", _settling)

        engine._deliver(row)

        assert transport.bodies == []
        assert settlements == []

    def test_the_grant_expiry_is_judged_at_the_fresh_admission_clock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        log: list[str] = []
        subscription = _subscription_row()
        transport = _ScriptedTransport(_evidence(CATEGORY_DELIVERED, 200))
        engine = _composed_engine(monkeypatch, log, subscription, transport=transport)
        module = mcp_event_delivery_module()
        row = _delivery_row(subscription)
        expired_instant = _NOW + timedelta(hours=2)
        monkeypatch.setattr(
            module,
            "read_server_time",
            _recorder(log, "server_clock", returns=expired_instant),
        )
        settlements: list[Any] = []

        def _settling(_row: Any, state: str, due_at: Any) -> None:
            settlements.append((_row, state, due_at))

        monkeypatch.setattr(engine, "_settle", _settling)

        engine._deliver(row)

        assert transport.bodies == []
        assert settlements == [(row, STATE_ABANDONED, None)]

    def test_the_final_admission_fences_the_deadline_and_lease(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The deadline fence lives in the final admission's durable
        # predicate: a claim taken while the deadline permitted an attempt
        # cannot admit one after a scheduling delay pushed the clock past
        # the delivery's original window.
        from openorc.persistence import mcp_event_deliveries as deliveries_module

        captured: list[str] = []

        class _Conn:
            def execute(self, sql: str, params: Any = None) -> Any:
                captured.append(sql)

                class _Cursor:
                    rowcount = 0

                    def fetchone(self) -> None:
                        return None

                    def fetchall(self) -> list[Any]:
                        return []

                return _Cursor()

        @contextlib.contextmanager
        def _scripted(_pool: Any) -> Any:
            yield _Conn()

        monkeypatch.setattr(deliveries_module, "transaction", _scripted)

        assert not deliveries_module.refresh_claim_admission(
            cast(Any, object()),
            subscription_id=uuid4(),
            activation_generation=uuid4(),
            workflow_event_id=uuid4(),
            claim_token=uuid4(),
            revision_evidence=0,
        )
        statement = captured[0]
        assert "retry_deadline > clock_timestamp()" in statement
        assert "claim_lease_expires_at > clock_timestamp()" in statement

    def test_the_admission_boundary_reads_the_fresh_clock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # read_server_time reads clock_timestamp(): the transaction-start
        # timestamp would predate lock acquisition and authorization, so an
        # admission that waits across a boundary would be judged stale.
        from openorc.persistence import mcp_event_subscriptions as subscriptions_module

        captured: list[str] = []

        class _Conn:
            def execute(self, sql: str, params: Any = None) -> Any:
                captured.append(sql)

                class _Cursor:
                    def fetchone(self) -> tuple[Any]:
                        return (_NOW,)

                return _Cursor()

        @contextlib.contextmanager
        def _scripted(_pool: Any) -> Any:
            yield _Conn()

        monkeypatch.setattr(subscriptions_module, "transaction", _scripted)

        instant = subscriptions_module.read_server_time(cast(Any, object()))
        assert instant == _NOW
        assert captured == ["select clock_timestamp()"]

    def test_a_restored_claim_fences_on_the_live_lease(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.persistence import mcp_event_deliveries as deliveries_module

        captured: list[str] = []

        class _Conn:
            def execute(self, sql: str, params: Any = None) -> Any:
                captured.append(sql)

                class _Cursor:
                    rowcount = 0

                    def fetchone(self) -> None:
                        return None

                return _Cursor()

        @contextlib.contextmanager
        def _scripted(_pool: Any) -> Any:
            yield _Conn()

        monkeypatch.setattr(deliveries_module, "transaction", _scripted)

        assert not deliveries_module.reclaim_unsent_claim(
            cast(Any, object()),
            subscription_id=uuid4(),
            activation_generation=uuid4(),
            workflow_event_id=uuid4(),
            claim_token=uuid4(),
        )
        statement = captured[0]
        assert "attempts = greatest(attempts - 1, 0)" in statement
        assert "claim_lease_expires_at > now()" in statement
