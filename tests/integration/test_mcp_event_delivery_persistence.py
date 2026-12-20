"""Integration-marked persistence tests for MCP event deliveries (issue #529).

These tests run against the explicitly supplied, already-migrated
non-production database and prove the durable delivery bookkeeping end to
end: exactly-one-occurrence-per-generation acceptance (a duplicate hint
creates nothing and resets nothing), the activation generation on create,
same-generation refresh and authoritative-clock reactivation (including the
reclamation of superseded-generation bookkeeping), mutually exclusive
SKIP LOCKED claims with fenced settlements that respect the lease, the
absolute retry deadline and the consumed attempt budget, lease recovery
without replenishing the consumed budget, terminalization of inadmissible
work, the concurrency-safe composed admission bounds, bounded retention
cleanup, and the ownership cascade on subscription deletion. They reuse the
C5b subscription suite's fixtures and are excluded from the ordinary
deterministic baseline by the repository pytest configuration.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied already-migrated non-production URL> \
      .venv/bin/python -m pytest -m integration \
      tests/integration/test_mcp_event_delivery_persistence.py

Competing-claim and admission-bounds semantics are proven within the shared
test transaction (two pool adapters over one connection): the claim
predicate's mutual exclusion, the fencing/lease/deadline/budget semantics
and the advisory-keyed bound enforcement are what this boundary owns —
Postgres's own cross-connection SKIP LOCKED blocking is not re-proven here.
Every fixture instant is derived from the authoritative Postgres clock of
the test's own transaction (``now()`` is transaction-stable), so all lease,
deadline and budget comparisons are deterministic.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, LiteralString, cast
from uuid import UUID, uuid4

import pytest
from psycopg import Connection

from openorc.persistence.mcp_event_deliveries import (
    STATE_ABANDONED,
    STATE_DELIVERED,
    STATE_PENDING,
    DeliveryRecordRow,
    abandon_inadmissible_deliveries,
    accept_delivery,
    admit_delivery_atomically,
    claim_due_deliveries,
    cleanup_retained_deliveries,
    get_delivery_record,
    reclaim_unsent_claim,
    recover_expired_claims,
    refresh_claim_admission,
    settle_claim,
)
from openorc.persistence.mcp_event_subscriptions import McpEventSubscriptionRow
from openorc.persistence.pool import DatabasePool
from openorc.services.mcp_event_delivery import (
    LIVE_HINT_MAX_AGE,
    MAX_ADDITIONAL_ATTEMPTS,
    destination_key_for,
    new_message_id,
)
from openorc.services.mcp_event_subscriptions import deactivate_subscription
from tests.integration.test_mcp_event_subscription_persistence import (
    _CALLBACK_URL,
    _insert_profile,
    _insert_workspace,
    _install_auth_fixture,
    _row,
    _seeded_principal,
    _SingleConnectionPool,
    _subscribe,
)

pytestmark = pytest.mark.integration

_MAX_ATTEMPTS = 1 + MAX_ADDITIONAL_ATTEMPTS
# clock_timestamp() advances during the test's execution; the authoritative-
# clock instant assertions tolerate only that execution distance.
_CLOCK_SLACK = timedelta(seconds=5)


def _db_now(conn: Connection[Any]) -> Any:
    """The authoritative Postgres clock of this test's transaction."""
    row = conn.execute("select now()").fetchone()
    assert row is not None
    return row[0]


def _insert_committed_event(
    conn: Connection[Any], workspace_id: UUID, *, occurred_at: Any = None
) -> UUID:
    """Insert one committed WorkflowEvent the delivery keys may reference."""
    event_id = uuid4()
    conn.execute(
        "insert into openorc.workflow_events "
        "(id, workspace_id, event_type, actor_type, created_at) "
        "values (%s, %s, 'task_created', 'openorc', coalesce(%s, now()))",
        (event_id, workspace_id, occurred_at),
    )
    return event_id


def _accept(
    pool: DatabasePool,
    subscription: McpEventSubscriptionRow,
    workflow_event_id: UUID,
    *,
    now: Any,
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


def _settled_delivered(
    pool: DatabasePool,
    subscription: McpEventSubscriptionRow,
    event_id: UUID,
    *,
    now: Any,
) -> DeliveryRecordRow:
    """Claim and settle one accepted delivery ``delivered`` (owned claim)."""
    claimed = claim_due_deliveries(
        pool,
        now=now,
        lease_expires_at=now + timedelta(seconds=60),
        limit=8,
        max_attempts=_MAX_ATTEMPTS,
    )
    assert len(claimed) == 1
    record = claimed[0]
    assert settle_claim(
        pool,
        subscription_id=record.subscription_id,
        activation_generation=record.activation_generation,
        workflow_event_id=record.workflow_event_id,
        claim_token=record.claim_token,  # type: ignore[arg-type]
        state=STATE_DELIVERED,
        due_at=None,
    )
    settled = get_delivery_record(
        pool,
        subscription_id=subscription.id,
        activation_generation=subscription.activation_generation,
        workflow_event_id=event_id,
    )
    assert settled is not None
    return settled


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
        now = _db_now(conn)
        event_id = _insert_committed_event(conn, workspace_id, occurred_at=now)

        first = _accept(pool, subscription, event_id, now=now)
        second = _accept(pool, subscription, event_id, now=now)

        assert first is True
        assert second is False
        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 1

        # Even a settled (delivered) row in the window keeps the key: a
        # duplicate hint can never recreate the delivery or reset identity.
        settled = _settled_delivered(pool, subscription, event_id, now=now)
        settled_message_id = settled.message_id
        assert _accept(pool, subscription, event_id, now=now) is False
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
        now = _db_now(conn)
        event_id = _insert_committed_event(conn, workspace_id, occurred_at=now)
        _accept(pool, before, event_id, now=now)

        # The expired key's reactivation moves the row to a fresh generation.
        conn.execute(
            "update openorc.mcp_event_subscriptions set expires_at = now() - interval '1 second' "
            "where id = %s",
            (before.id,),
        )
        _subscribe(pool, conn, principal=principal, arguments=arguments)
        after = _row(pool, before.id)

        assert after.activation_generation != before.activation_generation
        # The fresh authoritative mutation time (clock_timestamp at the
        # authoritative mutation — at or after the transaction clock read,
        # and never the request's scripted timestamp).
        assert _db_now(conn) <= after.activation_instant < _db_now(conn) + _CLOCK_SLACK
        stale = get_delivery_record(
            pool,
            subscription_id=after.id,
            activation_generation=after.activation_generation,
            workflow_event_id=event_id,
        )
        assert stale is None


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
        assert created.revision == 0

        # A still-live key's refresh keeps the generation and instant.
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
        )
        refreshed = _row(pool, created.id)
        assert refreshed.activation_generation == created.activation_generation
        assert refreshed.activation_instant == created.activation_instant
        assert refreshed.revision == 1

        # The authoritative clock's expiry rotates both at the reactivation.
        conn.execute(
            "update openorc.mcp_event_subscriptions set expires_at = now() - interval '1 second' "
            "where id = %s",
            (created.id,),
        )
        _subscribe(pool, conn, principal=principal, arguments=arguments)
        reactivated = _row(pool, created.id)
        assert reactivated.activation_generation != created.activation_generation
        # The fresh authoritative mutation time (clock_timestamp at the
        # authoritative mutation — at or after the transaction clock read,
        # and never the request's scripted timestamp).
        assert _db_now(conn) <= reactivated.activation_instant < _db_now(conn) + _CLOCK_SLACK
        assert reactivated.revision == 2


class TestClaimFencingAndRecovery:
    def _claimed(
        self,
        conn: Connection[Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> tuple[DatabasePool, McpEventSubscriptionRow, UUID, Any]:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        now = _db_now(conn)
        event_id = _insert_committed_event(conn, workspace_id, occurred_at=now)
        _accept(pool, subscription, event_id, now=now)
        return pool, subscription, event_id, now

    def test_competing_claims_are_mutually_exclusive_and_fenced(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, _subscription, event_id, now = self._claimed(conn, monkeypatch)

        first = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        # A second (competing) claimant over the same committed facts gets
        # nothing: the first claim owns the row until it settles.
        second = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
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

    def test_a_settlement_is_rejected_once_the_lease_has_passed(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, _subscription, _event_id, now = self._claimed(conn, monkeypatch)

        # A claim whose finite lease is already past (the fencing predicate's
        # subject) can settle nothing: the expired lease may have been
        # reclaimed by another claimant.
        expired_lease = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now - timedelta(seconds=1),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert len(expired_lease) == 1
        assert (
            settle_claim(
                pool,
                subscription_id=expired_lease[0].subscription_id,
                activation_generation=expired_lease[0].activation_generation,
                workflow_event_id=expired_lease[0].workflow_event_id,
                claim_token=expired_lease[0].claim_token,  # type: ignore[arg-type]
                state=STATE_DELIVERED,
                due_at=None,
            )
            is False
        )

    def test_the_absolute_deadline_and_budget_bound_claims(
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
        now = _db_now(conn)

        # A row whose absolute retry deadline has passed is never claimed.
        past_deadline_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        from openorc.adapters.mcp_webhooks import parse_webhook_destination_url

        destination = parse_webhook_destination_url(_CALLBACK_URL)
        assert accept_delivery(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=past_deadline_event,
            workspace_id=subscription.workspace_id,
            destination_key=destination_key_for(destination),
            message_id=new_message_id(),
            occurred_at=now,
            accepted_at=now,
            retry_deadline=now,
            due_at=now,
        )
        fresh_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        _accept(pool, subscription, fresh_event, now=now)

        claimed = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert [row.workflow_event_id for row in claimed] == [fresh_event]

        # An exhausted budget is never claimed again and is terminalized.
        # Each cycle advances past the current claim's finite lease.
        for index in range(1, _MAX_ATTEMPTS):
            lease_offset = 60 * index
            recovered = recover_expired_claims(
                pool,
                now=now + timedelta(seconds=lease_offset + 1),
                limit=8,
                max_attempts=_MAX_ATTEMPTS,
            )
            assert recovered == 1
            reclaims = claim_due_deliveries(
                pool,
                now=now + timedelta(seconds=lease_offset + 1),
                lease_expires_at=now + timedelta(seconds=lease_offset + 60),
                limit=8,
                max_attempts=_MAX_ATTEMPTS,
            )
            assert len(reclaims) == 1
            assert reclaims[0].attempts == index + 1
        exhausted = get_delivery_record(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=fresh_event,
        )
        assert exhausted is not None
        assert exhausted.attempts == _MAX_ATTEMPTS

        conn.execute(
            "update openorc.mcp_event_deliveries "
            "set claim_lease_expires_at = now() - interval '1 second' "
            "where subscription_id = %s and workflow_event_id = %s",
            (subscription.id, fresh_event),
        )
        assert (
            claim_due_deliveries(
                pool,
                now=now,
                lease_expires_at=now + timedelta(seconds=60),
                limit=8,
                max_attempts=_MAX_ATTEMPTS,
            )
            == []
        )

    def test_lease_recovery_never_replenishes_the_attempt_budget(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, _subscription, event_id, now = self._claimed(conn, monkeypatch)
        claimed = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )[0]
        message_id = claimed.message_id

        # Recovery before the lease expires recovers nothing.
        assert recover_expired_claims(pool, now=now, limit=8, max_attempts=_MAX_ATTEMPTS) == 0

        recovered = recover_expired_claims(
            pool, now=now + timedelta(seconds=61), limit=8, max_attempts=_MAX_ATTEMPTS
        )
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
            now=now + timedelta(seconds=61),
            lease_expires_at=now + timedelta(seconds=121),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert len(reclaimed) == 1
        assert reclaimed[0].attempts == 2


class TestInadmissibleWork:
    def test_expired_exhausted_and_superseded_work_is_terminalized(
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
        now = _db_now(conn)

        from openorc.adapters.mcp_webhooks import parse_webhook_destination_url

        destination = parse_webhook_destination_url(_CALLBACK_URL)
        key = destination_key_for(destination)

        # A pending row past its absolute retry deadline.
        expired_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        assert accept_delivery(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=expired_event,
            workspace_id=subscription.workspace_id,
            destination_key=key,
            message_id=new_message_id(),
            occurred_at=now,
            accepted_at=now,
            retry_deadline=now,
            due_at=now,
        )

        # A pending row beyond its consumed attempt budget.
        exhausted_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        assert accept_delivery(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=exhausted_event,
            workspace_id=subscription.workspace_id,
            destination_key=key,
            message_id=new_message_id(),
            occurred_at=now,
            accepted_at=now,
            retry_deadline=now + LIVE_HINT_MAX_AGE,
            due_at=now,
        )
        conn.execute(
            "update openorc.mcp_event_deliveries set attempts = %s "
            "where subscription_id = %s and workflow_event_id = %s",
            (_MAX_ATTEMPTS, subscription.id, exhausted_event),
        )

        # A pending row of a superseded generation.
        stale_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        assert accept_delivery(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=stale_event,
            workspace_id=subscription.workspace_id,
            destination_key=key,
            message_id=new_message_id(),
            occurred_at=now,
            accepted_at=now,
            retry_deadline=now + LIVE_HINT_MAX_AGE,
            due_at=now,
        )
        conn.execute(
            "update openorc.mcp_event_subscriptions set activation_generation = gen_random_uuid() "
            "where id = %s",
            (subscription.id,),
        )

        assert (
            abandon_inadmissible_deliveries(pool, now=now, limit=128, max_attempts=_MAX_ATTEMPTS)
            == 3
        )
        for event_id in (expired_event, exhausted_event, stale_event):
            row = conn.execute(
                "select state from openorc.mcp_event_deliveries where workflow_event_id = %s",
                (event_id,),
            ).fetchone()
            assert row is not None and row[0] == STATE_ABANDONED


class TestAdmissionBounds:
    """The composed admission enforces the shared bounds under its keys."""

    def _wired(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> tuple[Any, Any, Any]:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        return pool, subscription, workspace_id

    def test_the_retained_bound_refuses_pressure(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, subscription, workspace_id = self._wired(conn, monkeypatch)
        from openorc.adapters.mcp_webhooks import parse_webhook_destination_url

        destination = parse_webhook_destination_url(_CALLBACK_URL)
        now = _db_now(conn)

        def _admit(event_id: UUID) -> bool:
            return admit_delivery_atomically(
                pool,
                subscription_id=subscription.id,
                activation_generation=subscription.activation_generation,
                workflow_event_id=event_id,
                workspace_id=subscription.workspace_id,
                destination_key=destination_key_for(destination),
                message_id=new_message_id(),
                occurred_at=now,
                accepted_at=now,
                retry_deadline=now + LIVE_HINT_MAX_AGE,
                due_at=now,
                max_retained_rows=2,
                max_outstanding_per_destination=256,
            )

        first = _insert_committed_event(conn, workspace_id, occurred_at=now)
        second = _insert_committed_event(conn, workspace_id, occurred_at=now)
        third = _insert_committed_event(conn, workspace_id, occurred_at=now)
        assert _admit(first) is True
        assert _admit(second) is True
        assert _admit(third) is False
        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 2

    def test_the_per_destination_bound_refuses_pressure(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, subscription, workspace_id = self._wired(conn, monkeypatch)
        from openorc.adapters.mcp_webhooks import parse_webhook_destination_url

        destination = parse_webhook_destination_url(_CALLBACK_URL)
        now = _db_now(conn)

        def _admit(event_id: UUID) -> bool:
            return admit_delivery_atomically(
                pool,
                subscription_id=subscription.id,
                activation_generation=subscription.activation_generation,
                workflow_event_id=event_id,
                workspace_id=subscription.workspace_id,
                destination_key=destination_key_for(destination),
                message_id=new_message_id(),
                occurred_at=now,
                accepted_at=now,
                retry_deadline=now + LIVE_HINT_MAX_AGE,
                due_at=now,
                max_retained_rows=4096,
                max_outstanding_per_destination=1,
            )

        first = _insert_committed_event(conn, workspace_id, occurred_at=now)
        second = _insert_committed_event(conn, workspace_id, occurred_at=now)
        assert _admit(first) is True
        assert _admit(second) is False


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
        now = _db_now(conn)

        old_event = _insert_committed_event(
            conn, workspace_id, occurred_at=now - timedelta(hours=2)
        )
        fresh_event = _insert_committed_event(conn, workspace_id, occurred_at=now)
        _accept(pool, subscription, old_event, now=now - timedelta(hours=2))
        _accept(pool, subscription, fresh_event, now=now)
        # The old occurrence's absolute deadline is long past, so the
        # maintenance pass terminalizes it (never claimed again); the fresh
        # row is claimed and settled under an owned claim.
        assert (
            abandon_inadmissible_deliveries(pool, now=now, limit=128, max_attempts=_MAX_ATTEMPTS)
            == 1
        )
        _settled_delivered(pool, subscription, fresh_event, now=now)

        cutoffs = now - LIVE_HINT_MAX_AGE
        removed = cleanup_retained_deliveries(
            pool,
            retry_cutoff=now,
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
        now = _db_now(conn)
        event_id = _insert_committed_event(conn, workspace_id, occurred_at=now)
        _accept(pool, subscription, event_id, now=now)
        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 1

        assert delete_subscription(pool, subscription_id=subscription.id) is True

        assert _deliveries(conn, "subscription_id = %s", (subscription.id,)) == 0


class TestFinalAdmissionAndContention:
    def _live_subscription(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> tuple[DatabasePool, McpEventSubscriptionRow, UUID, Any, Any]:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        grant = _subscribe(
            pool, conn, principal=principal, arguments={"workspace_id": str(workspace_id)}
        )
        subscription = _row(pool, UUID(grant.subscription_id))
        now = _db_now(conn)
        event_id = _insert_committed_event(conn, workspace_id, occurred_at=now)
        return pool, subscription, event_id, now, workspace_id

    def test_the_final_admission_fences_token_lease_and_deadline(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, subscription, event_id, now, _workspace_id = self._live_subscription(
            conn, monkeypatch
        )
        _accept(pool, subscription, event_id, now=now)
        claimed = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert len(claimed) == 1
        claimed_row = claimed[0]

        # The still-owned claim admits within its window.
        assert refresh_claim_admission(
            pool,
            subscription_id=claimed_row.subscription_id,
            activation_generation=claimed_row.activation_generation,
            workflow_event_id=claimed_row.workflow_event_id,
            claim_token=claimed_row.claim_token,  # type: ignore[arg-type]
            revision_evidence=0,
        )
        # A losing fencing token admits nothing.
        assert not refresh_claim_admission(
            pool,
            subscription_id=claimed_row.subscription_id,
            activation_generation=claimed_row.activation_generation,
            workflow_event_id=claimed_row.workflow_event_id,
            claim_token=uuid4(),
            revision_evidence=0,
        )

        # A valid earlier claim whose original window the authoritative
        # clock has since passed (simulated here against the frozen
        # transaction clock) can never admit a request outside it.
        conn.execute(
            "update openorc.mcp_event_deliveries "
            "set retry_deadline = now() - interval '1 second', "
            "due_at = now() - interval '1 second' "
            "where subscription_id = %s and workflow_event_id = %s",
            (subscription.id, event_id),
        )
        assert not refresh_claim_admission(
            pool,
            subscription_id=claimed_row.subscription_id,
            activation_generation=claimed_row.activation_generation,
            workflow_event_id=claimed_row.workflow_event_id,
            claim_token=claimed_row.claim_token,  # type: ignore[arg-type]
            revision_evidence=0,
        )

    def test_a_locally_collided_claim_restores_its_attempt(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, subscription, event_id, now, _workspace_id = self._live_subscription(
            conn, monkeypatch
        )
        _accept(pool, subscription, event_id, now=now)
        claimed = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert len(claimed) == 1
        claimed_row = claimed[0]
        assert claimed_row.attempts == 1

        # The local admission collision restored the consumed attempt: the
        # durable budget is untouched by ordinary local contention.
        assert reclaim_unsent_claim(
            pool,
            subscription_id=claimed_row.subscription_id,
            activation_generation=claimed_row.activation_generation,
            workflow_event_id=claimed_row.workflow_event_id,
            claim_token=claimed_row.claim_token,  # type: ignore[arg-type]
        )
        restored = get_delivery_record(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            workflow_event_id=event_id,
        )
        assert restored is not None
        assert restored.state == STATE_PENDING
        assert restored.attempts == 0
        assert restored.claim_token is None

        # The restored claim re-claims normally under a fresh token.
        reclaimed = claim_due_deliveries(
            pool,
            now=now,
            lease_expires_at=now + timedelta(seconds=60),
            limit=8,
            max_attempts=_MAX_ATTEMPTS,
        )
        assert len(reclaimed) == 1
        assert reclaimed[0].attempts == 1
        assert reclaimed[0].claim_token != claimed_row.claim_token

    def test_deactivation_refuses_an_expired_grant(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        pool, subscription, _event_id, now, _workspace_id = self._live_subscription(
            conn, monkeypatch
        )
        conn.execute(
            "update openorc.mcp_event_subscriptions set expires_at = now() - interval '1 second' "
            "where id = %s",
            (subscription.id,),
        )

        # TTL expiry is never a termination: the conditioned removal
        # refuses an expired grant under its own row lock.
        assert not deactivate_subscription(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            revision=subscription.revision,
            now=now,
        )
        assert _deliveries(conn, "1=1", ()) == 0

        # The conditioned removal proceeds for the still-live grant.
        conn.execute(
            "update openorc.mcp_event_subscriptions set expires_at = now() + interval '1 hour' "
            "where id = %s",
            (subscription.id,),
        )
        assert deactivate_subscription(
            pool,
            subscription_id=subscription.id,
            activation_generation=subscription.activation_generation,
            revision=subscription.revision,
            now=now,
        )
