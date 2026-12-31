"""Integration-marked persistence tests for MCP Events webhook subscriptions
(issue #544).

These tests run against the explicitly supplied, already-migrated
non-production database and prove the durable grant-bound subscription
lifecycle end to end: atomic subscription/Vault-secret creation, idempotent
same-key refresh without secret multiplication, rotation retaining only the
current secret and the immediate predecessor (successive rotations never
orphan a Vault secret), unsubscribe and expiry reclamation with their secret
cleanup, the per-Profile live-subscription quota (including expired-key
reactivation), the verification-evidence isolation across sessions and
clients, the authoritative re-proofs inside the commit transaction (a grant
revoked during the challenge installs nothing), the aggregate-deletion
cleanup integration, and the C6 matching seam including Workspace-wide
filters covering Task occurrences. They are excluded from the ordinary
deterministic baseline by the repository pytest configuration.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied already-migrated non-production URL> \
      .venv/bin/python -m pytest -m integration \
      tests/integration/test_mcp_event_subscription_persistence.py

The #551 verification network boundary is replaced by recording/failing
verifier fakes at the service's own seam — this suite owns the durable
lifecycle, not the address/signature matrix (which #551's focused suite
owns). The real Supabase Auth session lookup runs against the established
test-only schema fixture (the integration role cannot install DDL on the
Supabase-owned namespace) — it is never mocked away on the paths under
test. Per-test transaction rollback keeps every scenario isolated,
including the Vault rows.
"""

from __future__ import annotations

import base64
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, LiteralString, cast

import pytest
from psycopg import Connection
from psycopg import sql as psycopg_sql

from openorc.adapters.mcp_webhooks import WebhookDestination, parse_webhook_destination_url
from openorc.persistence.pool import DatabasePool
from openorc.services import mcp_event_subscriptions as subscriptions
from openorc.services.errors import ExternalOperationUncertainError
from openorc.services.mcp_event_subscriptions import (
    SECRET_ROTATION_OVERLAP,
    SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE,
    CallbackEndpointVerificationError,
    McpEventPrincipal,
    SubscriptionForbiddenError,
    SubscriptionKeyNotFoundError,
    SubscriptionQuotaExceededError,
    bounded_subscription_cleanup_pass,
    cleanup_task_subscription_secrets,
    cleanup_workspace_subscription_secrets,
    list_eligible_subscriptions_for_event,
    subscribe_mcp_event_webhook,
    unsubscribe_mcp_event_webhook,
)

pytestmark = pytest.mark.integration

_TEST_SCHEMA = "openorc_test_mcp_events_auth"
_SCHEMA_FIXTURE_SQL = """
create schema if not exists {schema};
create table if not exists {schema}.oauth_clients (
    id uuid primary key,
    deleted_at timestamptz
);
create table if not exists {schema}.sessions (
    id uuid primary key,
    user_id uuid not null references auth.users (id) on delete cascade,
    created_at timestamptz,
    updated_at timestamptz,
    not_after timestamptz,
    oauth_client_id uuid references {schema}.oauth_clients (id) on delete cascade
);
"""

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
# Two authoritative-clock reads inside one test never drift materially; the
# clock-relative assertions tolerate the read distance only.
_CLOCK_SLACK = timedelta(seconds=5)
_RESOURCE_SCOPE = "https://mcp.example.com/mcp"
_ISSUER = "https://issuer.example.com/auth/v1"
_CALLBACK_URL = "https://receiver.example.com/hooks/mcp"


class _SingleConnectionPool:
    """Minimal DatabasePool adapter sharing the test connection and transaction."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[Any]:
            with self._connection.transaction():
                yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("integration subscription tests never close pools")


def _install_auth_fixture(conn: Connection[Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """Install the test-only auth schema fixture and point the lookup at it."""
    from openorc.persistence import auth_sessions as auth_sessions_module

    conn.execute(
        psycopg_sql.SQL(_SCHEMA_FIXTURE_SQL).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA))
    )
    monkeypatch.setattr(auth_sessions_module, "AUTH_SCHEMA", _TEST_SCHEMA)


def _insert_live_grant(
    conn: Connection[Any], *, user_id: uuid.UUID
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """Insert one live OAuth client + session for the user and return the
    exact (client, session) identity the principal must carry — the same
    identifiers the real lookup correlates."""
    oauth_client_id = uuid.uuid4()
    session_id = uuid.uuid4()
    conn.execute(
        psycopg_sql.SQL("insert into {schema}.oauth_clients (id) values (%s)").format(
            schema=psycopg_sql.Identifier(_TEST_SCHEMA)
        ),
        (oauth_client_id,),
    )
    conn.execute(
        psycopg_sql.SQL(
            "insert into {schema}.sessions (id, user_id, oauth_client_id) values (%s, %s, %s)"
        ).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA)),
        (session_id, user_id, oauth_client_id),
    )
    return oauth_client_id, session_id, session_id


def _principal(
    *,
    profile_id: uuid.UUID,
    oauth_client_id: uuid.UUID,
    session_id: uuid.UUID,
) -> McpEventPrincipal:
    return McpEventPrincipal(
        profile_id=profile_id,
        oauth_client_id=oauth_client_id,
        session_id=session_id,
        resource_scope=_RESOURCE_SCOPE,
        issuer=_ISSUER,
        admission_mode="strict",
    )


def _recording_verifier(calls: list[str]) -> subscriptions.ChallengeVerifier:
    def verify(
        destination: WebhookDestination,
        secrets: Any,
        subscription_id: str,
    ) -> None:
        calls.append(subscription_id)

    return verify


def _subscribe(
    pool: DatabasePool,
    conn: Connection[Any],
    *,
    principal: McpEventPrincipal,
    event_name: str = "task_created",
    arguments: object | None = None,
    secret: str | None = None,
    now: datetime = _NOW,
    verifier_calls: list[str] | None = None,
    ttl: int | None = None,
) -> subscriptions.SubscriptionGrant:
    if arguments is None:
        arguments = {"workspace_id": str(principal.profile_id)}
    if secret is None:
        secret = "whsec_" + base64.b64encode(bytes(range(24))).decode()
    verifier = _recording_verifier(verifier_calls if verifier_calls is not None else [])
    return subscribe_mcp_event_webhook(
        pool,
        principal=principal,
        event_name=event_name,
        arguments=arguments,
        destination=parse_webhook_destination_url(_CALLBACK_URL),
        signing_secret=secret,
        ttl_suggestion_ms=ttl,
        now=now,
        verify_callback=verifier,
    )


def _insert_profile(conn: Connection[Any]) -> uuid.UUID:
    profile_id = uuid.uuid4()
    conn.execute("insert into auth.users (id) values (%s)", (profile_id,))
    conn.execute("insert into openorc.profiles (id) values (%s)", (profile_id,))
    return profile_id


def _insert_workspace(conn: Connection[Any], owner_profile_id: uuid.UUID) -> uuid.UUID:
    workspace_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workspaces (id, owner_profile_id, name) values (%s, %s, %s)",
        (workspace_id, owner_profile_id, "workspace"),
    )
    return workspace_id


def _insert_task(conn: Connection[Any], *, workspace_id: uuid.UUID) -> uuid.UUID:
    project_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.projects (id, workspace_id, name) values (%s, %s, 'project')",
        (project_id, workspace_id),
    )
    repository_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.repositories (id, project_id, workspace_id, "
        "github_repository_id, name) values (%s, %s, %s, %s, 'repository')",
        (repository_id, project_id, workspace_id, 77_100_001),
    )
    task_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks "
        "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
        "source_requirements_fingerprint) "
        "values (%s, %s, %s, %s, %s, 'planning', %s)",
        (task_id, workspace_id, repository_id, 7702, 42, "a" * 64),
    )
    return task_id


def _row_count(conn: Connection[Any], where: LiteralString, params: tuple[Any, ...]) -> int:
    row = conn.execute(
        "select count(*) from openorc.mcp_event_subscriptions where " + cast(LiteralString, where),
        params,
    ).fetchone()
    assert row is not None
    return int(row[0])


def _secret_exists(pool: DatabasePool, reference: str) -> bool:
    from openorc.persistence.mcp_event_secrets import (
        parse_webhook_secret_reference,
        webhook_signing_secret_exists,
    )

    return webhook_signing_secret_exists(pool, secret_id=parse_webhook_secret_reference(reference))


def _db_now(conn: Connection[Any]) -> datetime:
    """The authoritative Postgres clock instant the fixtures decide against."""
    row = conn.execute("select now()").fetchone()
    assert row is not None
    return row[0]


def _row(pool: DatabasePool, subscription_id: uuid.UUID) -> subscriptions.McpEventSubscriptionRow:
    from openorc.persistence.mcp_event_subscriptions import get_subscription

    row = get_subscription(pool, subscription_id=subscription_id)
    assert row is not None
    return row


def _seeded_principal(conn: Connection[Any], *, profile_id: uuid.UUID) -> McpEventPrincipal:
    """Seed one live grant and return its exact principal."""
    oauth_client_id, session_id, _ = _insert_live_grant(conn, user_id=profile_id)
    return _principal(profile_id=profile_id, oauth_client_id=oauth_client_id, session_id=session_id)


class TestAuthorizedSubscriptionLifecycle:
    def test_an_authorized_subscribe_creates_the_durable_row_and_its_vault_secret(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        verifier_calls: list[str] = []

        grant = _subscribe(
            pool,
            conn,
            principal=_seeded_principal(conn, profile_id=profile_id),
            arguments={"workspace_id": str(workspace_id)},
            verifier_calls=verifier_calls,
        )

        assert grant.subscription_id
        granted = grant.refresh_before - _db_now(conn)
        assert timedelta(hours=24) - _CLOCK_SLACK < granted < timedelta(hours=24) + _CLOCK_SLACK
        assert len(verifier_calls) == 1  # the not-yet-verified pair proves intent
        # A fresh registration reports its actual service outcome (issue #614).
        assert grant.renewed is False
        row = _row(pool, uuid.UUID(grant.subscription_id))
        assert row.profile_id == profile_id
        assert row.workspace_id == workspace_id
        assert row.task_id is None
        assert row.event_name == "task_created"
        assert row.callback_url == _CALLBACK_URL
        assert row.resource_scope == _RESOURCE_SCOPE
        assert row.issuer == _ISSUER
        assert row.admission_mode == "strict"
        assert row.revision == 0
        assert _secret_exists(pool, row.secret_reference)

    def test_a_same_key_same_secret_refresh_never_multiplies_secrets(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        verifier_calls: list[str] = []
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        first = _subscribe(
            pool, conn, principal=principal, arguments=arguments, verifier_calls=verifier_calls
        )
        second = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            now=_NOW + timedelta(minutes=1),
            verifier_calls=verifier_calls,
        )

        assert second.subscription_id == first.subscription_id
        granted = second.refresh_before - _db_now(conn)
        assert timedelta(hours=24) - _CLOCK_SLACK < granted < timedelta(hours=24) + _CLOCK_SLACK
        assert len(verifier_calls) == 1  # bounded evidence reused, no second challenge
        # A same-key refresh reports its actual service outcome (issue #614).
        assert first.renewed is False
        assert second.renewed is True
        row = _row(pool, uuid.UUID(first.subscription_id))
        assert row.revision == 1
        assert row.previous_secret_reference is None
        assert _secret_exists(pool, row.secret_reference)

    def test_a_changed_secret_rotates_with_the_bounded_previous_grace(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        first = _subscribe(pool, conn, principal=principal, arguments=arguments)
        old_reference = _row(pool, uuid.UUID(first.subscription_id)).secret_reference

        second = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            secret="whsec_" + base64.b64encode(bytes(range(1, 25))).decode(),
            now=_NOW + timedelta(minutes=1),
        )

        assert second.subscription_id == first.subscription_id
        row = _row(pool, uuid.UUID(first.subscription_id))
        assert row.secret_reference != old_reference
        assert row.previous_secret_reference == old_reference
        assert row.previous_secret_expires_at is not None
        grace = row.previous_secret_expires_at - _db_now(conn)
        assert (
            SECRET_ROTATION_OVERLAP - _CLOCK_SLACK < grace < SECRET_ROTATION_OVERLAP + _CLOCK_SLACK
        )
        assert _secret_exists(pool, row.secret_reference)
        assert _secret_exists(pool, old_reference)

        # After the bounded overlap the cleanup pass prunes the prior
        # reference and deletes its secret, never the current one.
        reclaimed = bounded_subscription_cleanup_pass(
            pool,
            now=_db_now(conn) + SECRET_ROTATION_OVERLAP + timedelta(seconds=1),
        )
        assert reclaimed >= 1
        pruned = _row(pool, uuid.UUID(first.subscription_id))
        assert pruned.previous_secret_reference is None
        assert not _secret_exists(pool, old_reference)
        assert _secret_exists(pool, pruned.secret_reference)

    def test_successive_rotations_never_orphan_a_displaced_secret(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A -> B -> C within the grace window: A's Vault secret is deleted
        atomically when B displaces it as the previous reference; only the
        current secret and the immediate predecessor are ever retained."""
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}

        first = _subscribe(pool, conn, principal=principal, arguments=arguments)
        reference_a = _row(pool, uuid.UUID(first.subscription_id)).secret_reference
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            secret="whsec_" + base64.b64encode(bytes(range(1, 25))).decode(),
            now=_NOW + timedelta(minutes=1),
        )
        after_b = _row(pool, uuid.UUID(first.subscription_id))
        reference_b = after_b.secret_reference
        assert after_b.previous_secret_reference == reference_a

        third = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            secret="whsec_" + base64.b64encode(bytes(range(2, 26))).decode(),
            now=_NOW + timedelta(minutes=2),
        )
        assert third.subscription_id == first.subscription_id
        after_c = _row(pool, uuid.UUID(first.subscription_id))
        assert after_c.secret_reference not in (reference_a,)
        assert after_c.previous_secret_reference == reference_b
        # A's secret was deleted in the B -> C rotation composition; B is
        # still within its grace and C is current.
        assert not _secret_exists(pool, reference_a)
        assert _secret_exists(pool, reference_b)
        assert _secret_exists(pool, after_c.secret_reference)

    def test_unsubscribe_removes_the_row_and_both_secret_references(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        grant = _subscribe(pool, conn, principal=principal, arguments=arguments)
        current_reference = _row(pool, uuid.UUID(grant.subscription_id)).secret_reference
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            secret="whsec_" + base64.b64encode(bytes(range(1, 25))).decode(),
            now=_NOW + timedelta(minutes=1),
        )
        rotated = _row(pool, uuid.UUID(grant.subscription_id))
        previous_reference = rotated.previous_secret_reference
        assert previous_reference is not None

        unsubscribe_mcp_event_webhook(
            pool,
            principal=principal,
            event_name="task_created",
            arguments=arguments,
            callback_url=_CALLBACK_URL,
            now=_NOW + timedelta(minutes=2),
        )

        assert _row_count(conn, "id = %s", (uuid.UUID(grant.subscription_id),)) == 0
        assert not _secret_exists(pool, current_reference)
        assert not _secret_exists(pool, previous_reference)


class TestAuthorizationAndBounds:
    def test_a_confirmed_lost_session_is_forbidden_before_any_effect(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        # No session row at all: the confirmed-absent lookup.
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        verifier_calls: list[str] = []
        with pytest.raises(SubscriptionForbiddenError):
            _subscribe(
                pool,
                conn,
                principal=_principal(
                    profile_id=profile_id,
                    oauth_client_id=uuid.uuid4(),
                    session_id=uuid.uuid4(),
                ),
                arguments={"workspace_id": str(workspace_id)},
                verifier_calls=verifier_calls,
            )
        assert verifier_calls == []
        assert _row_count(conn, "profile_id = %s", (profile_id,)) == 0

    def test_a_grant_revoked_during_the_challenge_installs_nothing(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The authoritative re-proofs run inside the commit transaction: a
        session revoked while the challenge is in flight can never install a
        subscription or its Vault secret."""
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        oauth_client_id, session_id, _ = _insert_live_grant(conn, user_id=profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))

        def revoking_verifier(
            destination: WebhookDestination, secrets: Any, subscription_id: str
        ) -> None:
            # The signed challenge "succeeds" while the grant is revoked
            # out from under it (the session row disappears).
            conn.execute(
                psycopg_sql.SQL("delete from {schema}.sessions where id = %s").format(
                    schema=psycopg_sql.Identifier(_TEST_SCHEMA)
                ),
                (session_id,),
            )

        with pytest.raises(SubscriptionForbiddenError):
            subscribe_mcp_event_webhook(
                pool,
                principal=_principal(
                    profile_id=profile_id,
                    oauth_client_id=oauth_client_id,
                    session_id=session_id,
                ),
                event_name="task_created",
                arguments={"workspace_id": str(workspace_id)},
                destination=parse_webhook_destination_url(_CALLBACK_URL),
                signing_secret="whsec_" + base64.b64encode(bytes(range(24))).decode(),
                ttl_suggestion_ms=None,
                now=_NOW,
                verify_callback=revoking_verifier,
            )
        assert _row_count(conn, "profile_id = %s", (profile_id,)) == 0

    def test_a_subscription_removed_during_the_challenge_is_never_recreated(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stale-refresh currentness contract: a refresh whose pre-check
        observed the key finds it gone under the final lock (an explicit
        unsubscription won the race during the challenge) — the stale
        refresh recreates nothing and retains the uniform not-found
        outcome, while a first-time creation stays idempotent."""
        from openorc.persistence.mcp_event_subscriptions import delete_subscription

        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        grant = _subscribe(pool, conn, principal=principal, arguments=arguments)
        subscription_id = uuid.UUID(grant.subscription_id)

        def removing_verifier(
            destination: WebhookDestination, secrets: Any, verifier_subscription_id: str
        ) -> None:
            # The endpoint "verifies" while an explicit unsubscription of
            # the same key commits concurrently.
            delete_subscription(pool, subscription_id=subscription_id)

        # The refresh happens past the bounded verification-evidence window,
        # so the challenge phase definitely runs and the removal lands in
        # the pre-check -> final-lock window.
        with pytest.raises(SubscriptionKeyNotFoundError):
            subscribe_mcp_event_webhook(
                pool,
                principal=principal,
                event_name="task_created",
                arguments=arguments,
                destination=parse_webhook_destination_url(_CALLBACK_URL),
                signing_secret="whsec_" + base64.b64encode(bytes(range(24))).decode(),
                ttl_suggestion_ms=None,
                now=_NOW + SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE + timedelta(hours=1),
                verify_callback=removing_verifier,
            )
        assert _row_count(conn, "id = %s", (subscription_id,)) == 0

    def test_an_unavailable_session_authority_is_never_a_revoked_grant(
        self,
        conn: Connection[Any],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        principal = _seeded_principal(conn, profile_id=profile_id)

        import psycopg

        def unavailable(*args: Any, **kwargs: Any) -> None:
            raise psycopg.Error("the authority is down")

        # The service imports the lookup by name; patch its own binding.
        monkeypatch.setattr(subscriptions, "lookup_live_oauth_session", unavailable)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        with pytest.raises(ExternalOperationUncertainError):
            _subscribe(
                pool,
                conn,
                principal=principal,
                arguments={"workspace_id": str(workspace_id)},
            )

    def test_the_per_profile_live_subscription_quota_bounds_new_keys(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        for index in range(subscriptions.MAX_SUBSCRIPTIONS_PER_PROFILE):
            conn.execute(
                "insert into openorc.mcp_event_subscriptions (id, profile_id, workspace_id, "
                "oauth_client_id, session_id, resource_scope, issuer, admission_mode, "
                "event_name, arguments, callback_url, secret_reference, "
                "secret_fingerprint, url_verified_at, expires_at) "
                "values (%s, %s, %s, %s, %s, %s, %s, 'strict', 'task_created', %s::jsonb, %s, "
                "'openorc:mcp-webhook-subscription:v1:vault:00000000-0000-0000-0000-000000000001', "
                "'fp', now(), now() + interval '1 hour')",
                (
                    uuid.uuid4(),
                    profile_id,
                    workspace_id,
                    principal.oauth_client_id,
                    principal.session_id,
                    _RESOURCE_SCOPE,
                    _ISSUER,
                    '{"workspace_id":"00000000-0000-0000-0000-000000000009"}',
                    f"https://filler-{index}.example.com/hooks",
                ),
            )
        with pytest.raises(SubscriptionQuotaExceededError) as excinfo:
            _subscribe(
                pool,
                conn,
                principal=principal,
                arguments={"workspace_id": str(workspace_id)},
            )
        assert excinfo.value.max_subscriptions == subscriptions.MAX_SUBSCRIPTIONS_PER_PROFILE

    def test_reactivating_an_expired_key_consumes_a_new_live_slot(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        expiring = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments=arguments,
            ttl=60_000,
        )
        # Fill the whole quota with other live keys: the expired row no
        # longer counts as live, so the reactivation decision sees exactly
        # MAX live rows and must deny the new slot.
        for index in range(subscriptions.MAX_SUBSCRIPTIONS_PER_PROFILE):
            conn.execute(
                "insert into openorc.mcp_event_subscriptions (id, profile_id, workspace_id, "
                "oauth_client_id, session_id, resource_scope, issuer, admission_mode, "
                "event_name, arguments, callback_url, secret_reference, "
                "secret_fingerprint, url_verified_at, expires_at) "
                "values (%s, %s, %s, %s, %s, %s, %s, 'strict', 'task_created', %s::jsonb, %s, "
                "'openorc:mcp-webhook-subscription:v1:vault:00000000-0000-0000-0000-000000000001', "
                "'fp', now(), now() + interval '1 hour')",
                (
                    uuid.uuid4(),
                    profile_id,
                    workspace_id,
                    principal.oauth_client_id,
                    principal.session_id,
                    _RESOURCE_SCOPE,
                    _ISSUER,
                    '{"workspace_id":"00000000-0000-0000-0000-000000000009"}',
                    f"https://filler-{index}.example.com/hooks",
                ),
            )
        # The expired key's refresh is a reactivation: the key's grant is
        # expired against the authoritative clock, so the refresh consumes
        # a new live slot and is denied at the full quota.
        conn.execute(
            "update openorc.mcp_event_subscriptions set expires_at = now() - interval '1 second' "
            "where id = %s",
            (uuid.UUID(expiring.subscription_id),),
        )
        with pytest.raises(SubscriptionQuotaExceededError):
            _subscribe(
                pool,
                conn,
                principal=principal,
                arguments=arguments,
                now=_NOW + timedelta(minutes=2),
            )
        assert _row_count(conn, "id = %s", (uuid.UUID(expiring.subscription_id),)) == 1

    def test_a_failed_challenge_yields_no_active_new_subscription(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))

        def failing_verifier(
            destination: WebhookDestination, secrets: Any, subscription_id: str
        ) -> None:
            raise CallbackEndpointVerificationError(
                "the callback endpoint did not verify the subscription challenge",
                reason="challenge_failed",
            )

        with pytest.raises(CallbackEndpointVerificationError):
            subscribe_mcp_event_webhook(
                pool,
                principal=_seeded_principal(conn, profile_id=profile_id),
                event_name="task_created",
                arguments={"workspace_id": str(workspace_id)},
                destination=parse_webhook_destination_url(_CALLBACK_URL),
                signing_secret="whsec_" + base64.b64encode(bytes(range(24))).decode(),
                ttl_suggestion_ms=None,
                now=_NOW,
                verify_callback=failing_verifier,
            )
        assert _row_count(conn, "profile_id = %s", (profile_id,)) == 0

    def test_verification_evidence_never_crosses_sessions_or_clients(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Bounded verification evidence is scoped to the complete
        grant-bound principal: a different OAuth session or client of the
        same Profile re-proves the endpoint with its own challenge."""
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        first = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        verifier_calls: list[str] = []
        _subscribe(
            pool,
            conn,
            principal=first,
            arguments=arguments,
            verifier_calls=verifier_calls,
        )
        assert len(verifier_calls) == 1

        # A different session of the same client: no evidence reuse.
        second_session = uuid.uuid4()
        conn.execute(
            psycopg_sql.SQL(
                "insert into {schema}.sessions (id, user_id, oauth_client_id) values (%s, %s, %s)"
            ).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA)),
            (second_session, profile_id, first.oauth_client_id),
        )
        _subscribe(
            pool,
            conn,
            principal=_principal(
                profile_id=profile_id,
                oauth_client_id=first.oauth_client_id,
                session_id=second_session,
            ),
            arguments=arguments,
            verifier_calls=verifier_calls,
        )
        assert len(verifier_calls) == 2

        # A different client of the same Profile: no evidence reuse either.
        other_client, other_client_session, _ = _insert_live_grant(conn, user_id=profile_id)
        _subscribe(
            pool,
            conn,
            principal=_principal(
                profile_id=profile_id,
                oauth_client_id=other_client,
                session_id=other_client_session,
            ),
            arguments=arguments,
            verifier_calls=verifier_calls,
        )
        assert len(verifier_calls) == 3

    def test_a_foreign_session_cannot_manage_another_session_subscription(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        owner = _seeded_principal(conn, profile_id=profile_id)
        arguments = {"workspace_id": str(workspace_id)}
        grant = _subscribe(
            pool, conn, principal=owner, arguments=arguments, event_name="task_cancelled"
        )

        other_session = uuid.uuid4()
        conn.execute(
            psycopg_sql.SQL(
                "insert into {schema}.sessions (id, user_id, oauth_client_id) values (%s, %s, %s)"
            ).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA)),
            (other_session, profile_id, owner.oauth_client_id),
        )
        with pytest.raises(SubscriptionKeyNotFoundError):
            unsubscribe_mcp_event_webhook(
                pool,
                principal=_principal(
                    profile_id=profile_id,
                    oauth_client_id=owner.oauth_client_id,
                    session_id=other_session,
                ),
                event_name="task_cancelled",
                arguments=arguments,
                callback_url=_CALLBACK_URL,
                now=_NOW + timedelta(minutes=1),
            )
        assert _row_count(conn, "id = %s", (uuid.UUID(grant.subscription_id),)) == 1


class TestExpiryReclaimAndMatching:
    def test_expired_rows_are_reclaimed_with_their_secrets(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        live = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
        )
        expiring = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
            event_name="task_cancelled",
            ttl=60_000,
        )
        expiring_reference = _row(pool, uuid.UUID(expiring.subscription_id)).secret_reference

        reclaimed = bounded_subscription_cleanup_pass(pool, now=_db_now(conn) + timedelta(hours=1))
        assert reclaimed >= 1
        assert _row_count(conn, "id = %s", (uuid.UUID(expiring.subscription_id),)) == 0
        assert not _secret_exists(pool, expiring_reference)
        assert _row_count(conn, "id = %s", (uuid.UUID(live.subscription_id),)) == 1
        assert _secret_exists(pool, _row(pool, uuid.UUID(live.subscription_id)).secret_reference)

    def test_the_matching_seam_selects_exactly_the_eligible_subscriptions(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        task_id = _insert_task(conn, workspace_id=workspace_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        # The Workspace-wide filter covers every Task occurrence of the
        # Workspace; the exact-Task filter covers only that Task.
        workspace_wide = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
            event_name="task_cancelled",
        )
        exact_task = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id), "task_id": str(task_id)},
            event_name="task_cancelled",
        )
        _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
            event_name="task_completed",
        )

        task_event_matches = list_eligible_subscriptions_for_event(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            event_name="task_cancelled",
            now=_NOW + timedelta(minutes=5),
        )
        assert {row.id for row in task_event_matches} == {
            uuid.UUID(workspace_wide.subscription_id),
            uuid.UUID(exact_task.subscription_id),
        }

        # A Workspace-level occurrence (no Task) matches only Workspace-wide
        # rows of its event name — never a Task-filtered subscription.
        other_workspace_wide = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
            event_name="workspace_configuration_changed",
        )
        workspace_event_matches = list_eligible_subscriptions_for_event(
            pool,
            workspace_id=workspace_id,
            task_id=None,
            event_name="workspace_configuration_changed",
            now=_NOW + timedelta(minutes=5),
        )
        assert {row.id for row in workspace_event_matches} == {
            uuid.UUID(other_workspace_wide.subscription_id),
        }


class TestAggregateDeletionCleanup:
    def test_workspace_deletion_cleans_up_subscription_secrets_before_the_cascade(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.persistence.deletion import delete_workspace

        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        sibling_id = _insert_workspace(conn, profile_id)
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        doomed = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
        )
        doomed_reference = _row(pool, uuid.UUID(doomed.subscription_id)).secret_reference
        sibling = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(sibling_id)},
            event_name="task_cancelled",
        )
        sibling_reference = _row(pool, uuid.UUID(sibling.subscription_id)).secret_reference

        cleaned = cleanup_workspace_subscription_secrets(pool, workspace_id=workspace_id)
        assert cleaned == 1
        deleted = delete_workspace(pool, workspace_id)
        assert deleted is not None

        assert _row_count(conn, "workspace_id = %s", (workspace_id,)) == 0
        assert not _secret_exists(pool, doomed_reference)
        # The sibling Workspace is untouched.
        assert _row_count(conn, "workspace_id = %s", (sibling_id,)) == 1
        assert _secret_exists(pool, sibling_reference)

    def test_purging_an_archived_task_cleans_up_its_exact_task_subscriptions(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from openorc.persistence.deletion import purge_archived_task

        _install_auth_fixture(conn, monkeypatch)
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        task_id = _insert_task(conn, workspace_id=workspace_id)
        conn.execute(
            "update openorc.tasks set archived_at = now(), status = 'completed' where id = %s",
            (task_id,),
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        principal = _seeded_principal(conn, profile_id=profile_id)
        exact = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id), "task_id": str(task_id)},
            event_name="task_completed",
        )
        exact_reference = _row(pool, uuid.UUID(exact.subscription_id)).secret_reference
        workspace_wide = _subscribe(
            pool,
            conn,
            principal=principal,
            arguments={"workspace_id": str(workspace_id)},
            event_name="task_cancelled",
        )

        cleaned = cleanup_task_subscription_secrets(pool, task_id=task_id)
        assert cleaned == 1
        purged = purge_archived_task(pool, task_id)
        assert purged is not None

        assert _row_count(conn, "task_id = %s", (task_id,)) == 0
        assert not _secret_exists(pool, exact_reference)
        # The Workspace-level subscription is unaffected by one Task's removal.
        assert _row_count(conn, "id = %s", (uuid.UUID(workspace_wide.subscription_id),)) == 1
