"""Integration-marked tests for the Supabase Auth session lookup (issue #525).

Run against the explicitly supplied non-production database's REAL Supabase
Auth schema (``auth.sessions`` / ``auth.oauth_clients``), proving the actual
data-access query the MCP admission boundary consults per admission: the
exact session/user/OAuth-client correlation, the authoritative ``not_after``
bound, and the confirmed-absent outcome for signed-out, browser, mismatched,
and deleted-client shapes. Inserts roll back with the test transaction; no
Supabase-owned row is ever mutated.

Skips cleanly when ``OPENORC_TEST_DATABASE_URL`` is absent.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from psycopg import Connection

from openorc.persistence.auth_sessions import (
    SupabaseOAuthSessionLookup,
    lookup_live_oauth_session,
)
from openorc.persistence.pool import DatabasePool

# Every test in this module requires the explicitly supplied non-production
# branch database (see tests/integration/conftest.py).
pytestmark = pytest.mark.integration


class _SingleConnectionPool:
    """Minimal DatabasePool adapter sharing the test connection and transaction."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Any:
            with self._connection.transaction():
                yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("the test fixture owns the connection lifetime")


_CLIENT_ID = "11111111-1111-1111-1111-111111111111"


def _insert_oauth_client(
    conn: Connection[Any],
    *,
    deleted: bool = False,
) -> uuid.UUID:
    internal_id = uuid.uuid4()
    conn.execute(
        "insert into auth.oauth_clients "
        "(id, client_id, client_secret_hash, registration_type, redirect_uris, "
        " grant_types, deleted_at) "
        "values (%s, %s, %s, 'dynamic', %s, %s, %s)",
        (
            internal_id,
            _CLIENT_ID,
            "test-only-hash",
            "https://client.example.com/callback",
            "authorization_code,refresh_token",
            datetime.now(UTC) if deleted else None,
        ),
    )
    return internal_id


def _insert_oauth_session(
    conn: Connection[Any],
    *,
    user_id: uuid.UUID,
    oauth_client_internal_id: uuid.UUID | None,
    not_after: datetime | None = None,
) -> uuid.UUID:
    session_id = uuid.uuid4()
    conn.execute(
        "insert into auth.sessions (id, user_id, created_at, updated_at, "
        " not_after, oauth_client_id) values (%s, %s, now(), now(), %s, %s)",
        (session_id, user_id, not_after, oauth_client_internal_id),
    )
    return session_id


def _lookup(
    conn: Connection[Any],
    *,
    session_id: uuid.UUID,
    user_id: uuid.UUID,
    oauth_client_id: str = _CLIENT_ID,
) -> SupabaseOAuthSessionLookup:
    return lookup_live_oauth_session(
        cast(DatabasePool, _SingleConnectionPool(conn)),
        session_id=session_id,
        user_id=user_id,
        oauth_client_id=oauth_client_id,
    )


def test_a_live_oauth_session_is_a_positive_observation(conn: Connection[Any]) -> None:
    user_id = uuid.uuid4()
    client_internal_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(
        conn, user_id=user_id, oauth_client_internal_id=client_internal_id
    )

    assert _lookup(conn, session_id=session_id, user_id=user_id) is SupabaseOAuthSessionLookup.LIVE


def test_a_signed_out_session_is_confirmed_absent(conn: Connection[Any]) -> None:
    # Sign-out removes the session row entirely: the lookup answers with the
    # same confirmed-absent outcome for a revoked and a never-existent grant.
    user_id = uuid.uuid4()
    client_internal_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(
        conn, user_id=user_id, oauth_client_internal_id=client_internal_id
    )
    conn.execute("delete from auth.sessions where id = %s", (session_id,))

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id) is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_session_past_its_not_after_bound_is_not_live(conn: Connection[Any]) -> None:
    # Sessions are not proactively removed when a configured time-box or
    # inactivity limit is reached: the authoritative not_after column — not
    # the row's presence — decides liveness.
    user_id = uuid.uuid4()
    client_internal_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(
        conn,
        user_id=user_id,
        oauth_client_internal_id=client_internal_id,
        not_after=datetime.now(UTC) - timedelta(seconds=1),
    )

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id) is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_session_for_a_mismatched_user_or_client_is_not_live(
    conn: Connection[Any],
) -> None:
    user_id = uuid.uuid4()
    client_internal_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(
        conn, user_id=user_id, oauth_client_internal_id=client_internal_id
    )

    assert (
        _lookup(conn, session_id=session_id, user_id=uuid.uuid4())
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )
    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id="other-client")
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_browser_session_never_satisfies_an_oauth_client_admission(
    conn: Connection[Any],
) -> None:
    # A browser session carries no OAuth client at all; correlating it with
    # any OAuth client identifier is the confirmed-absent outcome.
    user_id = uuid.uuid4()
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_internal_id=None)

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id) is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_deleted_client_breaks_the_session_admission(conn: Connection[Any]) -> None:
    user_id = uuid.uuid4()
    client_internal_id = _insert_oauth_client(conn, deleted=True)
    session_id = _insert_oauth_session(
        conn, user_id=user_id, oauth_client_internal_id=client_internal_id
    )

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id) is SupabaseOAuthSessionLookup.NOT_LIVE
    )
