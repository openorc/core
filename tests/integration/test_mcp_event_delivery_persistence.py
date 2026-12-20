"""Integration-marked persistence tests for MCP event deliveries (issue #529).

These tests run against the explicitly supplied, already-migrated
non-production database and prove the durable delivery bookkeeping end to
end: exactly-one-occurrence-per-generation acceptance (a duplicate hint
creates nothing and resets nothing), the activation generation on create,
same-generation refresh and expired-key reactivation, mutually exclusive
SKIP LOCKED claims with fenced settlements, lease recovery without
replenishing the consumed attempt budget, bounded retention cleanup, and
the ownership cascade on subscription deletion. They reuse the C5b
subscription suite's fixtures and are excluded from the ordinary
deterministic baseline by the repository pytest configuration.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied already-migrated non-production URL> \
      .venv/bin/python -m pytest -m integration \
      tests/integration/test_mcp_event_delivery_persistence.py

Competing-claim semantics are proven within the shared test transaction
(two pool adapters over one connection): the claim predicate's mutual
exclusion and the fencing token semantics are what this boundary owns —
Postgres's own SKIP LOCKED blocking is not re-proven here.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, LiteralString, cast
from uuid import UUID, uuid4

import pytest
from psycopg import Connection

from openorc.persistence.mcp_event_deliveries import (
    STATE_DELIVERED,
    STATE_PENDING,
    accept_delivery,
    claim_due_deliveries,
    cleanup_retained_deliveries,
    get_delivery_record,
    recover_expired_claims,
    settle_claim,
)
from openorc.persistence.mcp_event_subscriptions import McpEventSubscriptionRow
from openorc.persistence.pool import DatabasePool
from openorc.services.mcp_event_delivery import (
    LIVE_HINT_MAX_AGE,
    destination_key_for,
    new_message_id,
)
from tests.integration.test_mcp_event_subscription_persistence import (
    _CALLBACK_URL,
    _NOW,
    _insert_profile,
    _insert_workspace,
    _install_auth_fixture,
    _row,
    _seeded_principal,
    _SingleConnectionPool,
    _subscribe,
)

pytestmark = pytest.mark.integration


def _accept(
    pool: DatabasePool,
    subscription: McpEventSubscriptionRow,
    workflow_event_id: UUID,
    *,
    now: datetime = _NOW,
) -> bool:
    """Accept one delivery for the subscription row at the given instant."""
    from openorc.adapters.mcp_webhooks import parse_webhook_destination_url

    destination = parse_webhook_destination_url(_CALLBACK_URL)
    return accept_delivery(
        pool,
        subscription_id=subscription.id,
        activation_generation=subscription.activation_generation,
        workflow_event_id=workflow_event_id,
        workspace_id=subscription.workspace_id,
        destination_key=destination_key_for(destination),
        message_id=new_message_id(),
        occurred_at=now,
        accepted_at=now,
        retry_deadline=now + LIVE_HINT_MAX_AGE,
        due_at=now,
    )


def _deliveries(conn: Connection[Any], where: LiteralString, params: tuple[object, ...]) -> int:
    row = conn.execute(
        "select count(*) from openorc.mcp_event_deliveries where " + cast(LiteralString, where),
        params,
    ).fetchone()
    assert row is not None
    return int(row[0])


class TestAcceptanceUniqueness:
    def test_a_duplicate_hint_never_creates_a_second_delivery(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        event_id = uuid4()

        first = _accept(pool, subscription, event_id)
        second = _accept(pool, subscription, event_id)

        assert first is True
        assert second is False
        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 1

        # Even a settled (delivered) row in the window keeps the key: a
        # duplicate hint can never recreate the delivery or reset identity.
        record = get_delivery_record(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=event_id,
        )
        assert record is not None
        settled_message_id = record.message_id
        assert settle_claim(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=event_id,
            claim_token=record.claim_token,  # type: ignore[arg-type]
            state=STATE_DELIVERED,
            due_at=None,
        )
        assert _accept(pool, subscription, event_id) is False
        after = get_delivery_record(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=event_id,
        )
        assert after is not None
        assert after.message_id == settled_message_id
        assert after.state == STATE_DELIVERED

    def test_a_new_generation_never_attaches_to_old_bookkeeping(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        grant = _subscribe(pool, conn, principal=principal, arguments=arguments, ttl=60_000)
        before = _row(pool, UUID(grant.subscription_id))
        event_id = uuid4()
        _accept(pool, before, event_id, now=_NOW)

        # The expired key's reactivation moves the row to a fresh generation.
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            now=_NOW + timedelta(minutes=2),
        )
        after = _row(pool, UUID(grant.subscription_id))

        assert after.activation_generation != before.activation_generation
        assert after.activation_instant == _NOW + timedelta(minutes=2)
        stale = get_delivery_record(
            pool,
            subscription_id=after.id,
            activation_generation=after.activation_generation,
            workflow_event_id=event_id,
        )
        assert stale is None
        live = get_delivery_record(
            pool,
            subscription_id=after.id,
            activation_generation=before.activation_generation,
            workflow_event_id=event_id,
        )
        assert live is not None


class TestActivationGenerationLifecycle:
    def test_create_refresh_and_reactivation_manage_the_generation(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}

        grant = _subscribe(pool, conn, principal=principal, arguments=arguments, ttl=60_000)
        created = _row(pool, UUID(grant.subscription_id))
        assert created.activation_instant == _NOW
        assert created.revision == 0

        # A still-live key's refresh keeps the generation and instant.
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            now=_NOW + timedelta(seconds=30),
        )
        refreshed = _row(pool, UUID(grant.subscription_id))
        assert refreshed.activation_generation == created.activation_generation
        assert refreshed.activation_instant == _NOW
        assert refreshed.revision == 1

        # The expired key's reactivation rotates both.
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            now=_NOW + timedelta(minutes=2),
        )
        reactivated = _row(pool, UUID(grant.subscription_id))
        assert reactivated.activation_generation != created.activation_generation
        assert reactivated.activation_instant == _NOW + timedelta(minutes=2)
        assert reactivated.revision == 2


class TestClaimFencingAndRecovery:
    def _claimed(
        self,
        conn: Connection[Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> tuple[DatabasePool, McpEventSubscriptionRow, UUID]:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        event_id = uuid4()
        _accept(pool, subscription, event_id)
        return pool, subscription, event_id

    def test_competing_claims_are_mutually_exclusive_and_fenced(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, _subscription, event_id = self._claimed(conn, monkeypatch)

        first = claim_due_deliveries(
            pool, now=_NOW, lease_expires_at=_NOW + timedelta(seconds=60), limit=8
        )
        # A second (competing) claimant over the same committed facts gets
        # nothing: the first claim owns the row until it settles.
        second = claim_due_deliveries(
            pool, now=_NOW, lease_expires_at=_NOW + timedelta(seconds=60), limit=8
        )
        assert len(first) == 1
        assert second == []
        claimed = first[0]
        assert claimed.attempts == 1
        assert claimed.claim_token is not None

        # A losing fencing token settles nothing.
        assert (
            settle_claim(
                pool,
                subscription_id=claimed.subscription_id,
                activation_generation=claimed.activation_generation,
                workflow_event_id=claimed.workflow_event_id,
                claim_token=uuid4(),
                state=STATE_DELIVERED,
                due_at=None,
            )
            is False
        )
        assert (
            settle_claim(
                pool,
                subscription_id=claimed.subscription_id,
                activation_generation=claimed.activation_generation,
                workflow_event_id=claimed.workflow_event_id,
                claim_token=claimed.claim_token,  # type: ignore[arg-type]
                state=STATE_DELIVERED,
                due_at=None,
            )
            is True
        )
        settled = get_delivery_record(
            pool,
            subscription_id=claimed.subscription_id,
            activation_generation=claimed.activation_generation,
            workflow_event_id=event_id,
        )
        assert settled is not None
        assert settled.state == STATE_DELIVERED
        assert settled.attempts == 1
        assert settled.claim_token is None

    def test_lease_recovery_never_replenishes_the_attempt_budget(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, _subscription, event_id = self._claimed(conn, monkeypatch)
        claimed = claim_due_deliveries(
            pool, now=_NOW, lease_expires_at=_NOW + timedelta(seconds=60), limit=8
        )[0]
        message_id = claimed.message_id

        # Recovery before the lease expires recovers nothing.
        assert recover_expired_claims(pool, now=_NOW, limit=8) == 0

        recovered = recover_expired_claims(pool, now=_NOW + timedelta(seconds=61), limit=8)
        assert recovered == 1
        record = get_delivery_record(
            pool,
            subscription_id=claimed.subscription_id,
            activation_generation=claimed.activation_generation,
            workflow_event_id=event_id,
        )
        assert record is not None
        assert record.state == STATE_PENDING
        assert record.attempts == 1  # the consumed budget is preserved
        assert record.message_id == message_id
        assert record.claim_token is None

        # A re-claim consumes the next attempt; it never restores the old one.
        reclaimed = claim_due_deliveries(
            pool,
            now=_NOW + timedelta(seconds=61),
            lease_expires_at=_NOW + timedelta(seconds=121),
            limit=8,
        )
        assert len(reclaimed) == 1
        assert reclaimed[0].attempts == 2


class TestRetentionAndOwnershipCleanup:
    def test_retention_cleanup_is_bounded_and_cutoff_respecting(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))

        old_event, fresh_event = uuid4(), uuid4()
        _accept(pool, subscription, old_event, now=_NOW - timedelta(hours=2))
        _accept(pool, subscription, fresh_event, now=_NOW)
        for event_id, _accepted in (
            (old_event, _NOW - timedelta(hours=2)),
            (fresh_event, _NOW),
        ):
            record = get_delivery_record(
                pool,
                subscription_id=subscription.id,
                activation_generation=subscription.activation_generation,
                workflow_event_id=event_id,
            )
            assert record is not None
            assert settle_claim(
                pool,
                subscription_id=record.subscription_id,
                activation_generation=record.activation_generation,
                workflow_event_id=record.workflow_event_id,
                claim_token=record.claim_token,  # type: ignore[arg-type]
                state=STATE_DELIVERED,
                due_at=None,
            )

        cutoffs = _NOW - LIVE_HINT_MAX_AGE
        removed = cleanup_retained_deliveries(
            pool,
            retry_cutoff=_NOW,
            accepted_cutoff=cutoffs,
            limit=128,
        )
        assert removed == 1
        assert (
            _deliveries(
                conn,
                "subscription_id = %s and workflow_event_id = %s",
                (subscription.id, old_event),
            )
            == 0
        )
        assert (
            _deliveries(
                conn,
                "subscription_id = %s and workflow_event_id = %s",
                (subscription.id, fresh_event),
            )
            == 1
        )

    def test_subscription_deletion_cascades_its_delivery_rows(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.persistence.mcp_event_subscriptions import delete_subscription

        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        _accept(pool, subscription, uuid4())
        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 1

        assert delete_subscription(pool, subscription_id=subscription.id) is True

        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 0
