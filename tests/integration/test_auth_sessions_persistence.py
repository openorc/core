"""Integration-marked tests for the Supabase Auth session lookup (issue #525).

Run against the explicitly supplied non-production database and exercise the
corrected data-access query — the exact session/user/OAuth-client-UUID
correlation plus the authoritative ``not_after`` bound and the
confirmed-absent outcome for signed-out, browser, mismatched, and
deleted-client shapes.

The persistence integration job's Postgres-only test database does not
carry Supabase-owned OAuth/session tables, so each test installs a
narrowly scoped, transaction-internal schema fixture faithful to the
supported Supabase Auth schema (the exact ``auth.sessions`` /
``auth.oauth_clients`` column shapes from the pinned upstream, including
the valid ``auth.users`` records the foreign key references). The DDL and
inserts roll back with the test transaction: no Supabase-owned table is
permanently created or mutated, no production migration is introduced, and
nothing is skipped.

Skips cleanly when ``OPENORC_TEST_DATABASE_URL`` is absent.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from psycopg import Connection
from psycopg import sql as psycopg_sql

from openorc.persistence.auth_sessions import (
    SupabaseOAuthSessionLookup,
    lookup_live_oauth_session,
)
from openorc.persistence.pool import DatabasePool

# Every test in this module requires the explicitly supplied non-production
# branch database (see tests/integration/conftest.py).
pytestmark = pytest.mark.integration


# The Supabase-owned table shapes the lookup query correlates against, from
# the supported upstream auth schema: the session's user references the
# existing ``auth.users`` table, the session carries the authoritative
# ``not_after`` bound, and the session's OAuth client is the client table's
# primary UUID (the public client identifier). The fixture installs the
# shapes in a test-only schema (the integration role cannot install DDL on
# the Supabase-owned namespace) and points the lookup's schema seam at it;
# everything — schema, tables and rows — rolls back with the test
# transaction, never durably changing the database.
_TEST_SCHEMA = "openorc_test_mcp_auth"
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


def _install_schema_fixture(conn: Connection[Any], monkeypatch: pytest.MonkeyPatch) -> None:
    """Install the test-only schema fixture and point the lookup's seam at it."""
    from openorc.persistence import auth_sessions as auth_sessions_module

    conn.execute(
        psycopg_sql.SQL(_SCHEMA_FIXTURE_SQL).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA))
    )
    monkeypatch.setattr(auth_sessions_module, "AUTH_SCHEMA", _TEST_SCHEMA)


def _insert_session_user(conn: Connection[Any]) -> uuid.UUID:
    """Insert the valid referenced ``auth.users`` record and return its id."""
    user_id = uuid.uuid4()
    conn.execute("insert into auth.users (id) values (%s)", (user_id,))
    return user_id


def _insert_oauth_client(
    conn: Connection[Any],
    *,
    deleted: bool = False,
) -> uuid.UUID:
    client_id = uuid.uuid4()
    conn.execute(
        psycopg_sql.SQL(
            "insert into {schema}.oauth_clients (id, deleted_at) values (%s, %s)"
        ).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA)),
        (client_id, datetime.now(UTC) if deleted else None),
    )
    return client_id


def _insert_oauth_session(
    conn: Connection[Any],
    *,
    user_id: uuid.UUID,
    oauth_client_id: uuid.UUID | None,
    not_after: datetime | None = None,
) -> uuid.UUID:
    session_id = uuid.uuid4()
    conn.execute(
        psycopg_sql.SQL(
            "insert into {schema}.sessions (id, user_id, created_at, updated_at, "
            " not_after, oauth_client_id) values (%s, %s, now(), now(), %s, %s)"
        ).format(schema=psycopg_sql.Identifier(_TEST_SCHEMA)),
        (session_id, user_id, not_after, oauth_client_id),
    )
    return session_id


def _lookup(
    conn: Connection[Any],
    *,
    session_id: uuid.UUID,
    user_id: uuid.UUID,
    oauth_client_id: uuid.UUID,
) -> SupabaseOAuthSessionLookup:
    return lookup_live_oauth_session(
        cast(DatabasePool, _SingleConnectionPool(conn)),
        session_id=session_id,
        user_id=user_id,
        oauth_client_id=oauth_client_id,
    )


def test_a_live_oauth_session_is_a_positive_observation(
    conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_id=client_id)

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.LIVE
    )


def test_a_signed_out_session_is_confirmed_absent(
    conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Sign-out removes the session row entirely: the lookup answers with the
    # same confirmed-absent outcome for a revoked and a never-existent grant.
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_id=client_id)
    conn.execute(
        psycopg_sql.SQL("delete from {schema}.sessions where id = %s").format(
            schema=psycopg_sql.Identifier(_TEST_SCHEMA)
        ),
        (session_id,),
    )

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_session_past_its_not_after_bound_is_not_live(
    conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Sessions are not proactively removed when a configured time-box or
    # inactivity limit is reached: the authoritative not_after column — not
    # the row's presence — decides liveness.
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(
        conn,
        user_id=user_id,
        oauth_client_id=client_id,
        not_after=datetime.now(UTC) - timedelta(seconds=1),
    )

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_session_for_a_mismatched_user_or_client_is_not_live(
    conn: Connection[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_id=client_id)

    assert (
        _lookup(conn, session_id=session_id, user_id=uuid.uuid4(), oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )
    assert (
        _lookup(
            conn,
            session_id=session_id,
            user_id=user_id,
            oauth_client_id=uuid.uuid4(),
        )
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_browser_session_never_satisfies_an_oauth_client_admission(
    conn: Connection[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A browser session carries no OAuth client at all; correlating it with
    # any OAuth client identifier is the confirmed-absent outcome.
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn)
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_id=None)

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )


def test_a_deleted_client_breaks_the_session_admission(
    conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_schema_fixture(conn, monkeypatch)
    user_id = _insert_session_user(conn)
    client_id = _insert_oauth_client(conn, deleted=True)
    session_id = _insert_oauth_session(conn, user_id=user_id, oauth_client_id=client_id)

    assert (
        _lookup(conn, session_id=session_id, user_id=user_id, oauth_client_id=client_id)
        is SupabaseOAuthSessionLookup.NOT_LIVE
    )
