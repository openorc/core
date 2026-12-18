"""Read-only lookup of the Supabase Auth OAuth session (issue #525).

The narrow data-access boundary for the MCP resource-server admission's
current grant/session validity check. Supabase Auth remains the authority
for revocation: a signed access token whose JWT has not expired is admitted
only when the exact OAuth session it names is still live in Supabase's own
``auth`` schema at admission time.

The query reads Supabase-owned tables and never mutates them, never caches
positive revocation authority, and never creates a parallel grant store. It
correlates the token's verified claims against the documented Auth schema:

- ``auth.sessions.id`` is the access token's ``session_id`` claim;
- ``auth.sessions.user_id`` is the verified subject;
- ``auth.sessions.oauth_client_id`` is the OAuth client the session was
  opened for. Supabase Auth uses the client table's primary UUID ``id`` as
  the public client identifier (upstream removed the separate text column),
  so the token's signed ``client_id`` claim correlates directly with that
  UUID — browser sessions carry no OAuth client at all, so they can never
  satisfy an OAuth-client admission;
- ``auth.sessions.not_after`` is the session's authoritative not-after bound
  when present (sessions are not proactively removed when a configured
  time-box or inactivity limit is reached, so the presence of a row alone
  does not prove a live session).

Sign-out removes the session row entirely, so a removed/revoked grant and a
never-existent one are the same confirmed-absent outcome here; distinguishing
them would require Supabase-owned history that does not exist. A soft-deleted
client (`auth.oauth_clients.deleted_at` set) breaks the session admission
upstream of the join.

The outcome classification is the boundary: a live session is a positive
observation, and confirmed absence is a definitive end state the caller
rejects on. The lookup itself raises only ordinary driver errors —
translating an infrastructure failure into the typed unavailable vocabulary
(without misrepresenting the credential as revoked) is the service layer's
concern, not a persistence one.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Final
from uuid import UUID

from psycopg import sql

from openorc.persistence.pool import DatabasePool
from openorc.persistence.transactions import transaction

__all__ = ["SupabaseOAuthSessionLookup", "lookup_live_oauth_session"]


# The Supabase-owned schema the lookup reads. A module constant read at
# query-composition time (never caller-supplied): the narrowly scoped
# integration fixture points the IDENTICAL corrected query at its own test
# schema, because the integration role cannot install fixture DDL on the
# Supabase-owned namespace (issue #525).
AUTH_SCHEMA: Final[str] = "auth"


def _lookup_query() -> sql.Composed:
    """Compose the parameterized lookup query.

    Identifier composition uses ``psycopg.sql`` exclusively (never string
    interpolation); the value parameters remain bound placeholders.
    """
    schema = sql.Identifier(AUTH_SCHEMA)
    return sql.SQL(
        "select 1 from {0}.sessions as s "
        "join {0}.oauth_clients as c on c.id = s.oauth_client_id "
        "where s.id = %s and s.user_id = %s and c.id = %s "
        "and c.deleted_at is null "
        "and (s.not_after is null or s.not_after > clock_timestamp()) "
        "limit 1"
    ).format(schema)


class SupabaseOAuthSessionLookup(StrEnum):
    """The outcome of one current-session lookup (issue #525)."""

    LIVE = "live"
    NOT_LIVE = "not_live"


def lookup_live_oauth_session(
    pool: DatabasePool,
    *,
    session_id: UUID,
    user_id: UUID,
    oauth_client_id: UUID,
) -> SupabaseOAuthSessionLookup:
    """Look up the current Supabase Auth OAuth session for one verified token.

    ``oauth_client_id`` is the signed ``client_id`` claim, which Supabase
    Auth binds to the OAuth client's primary UUID identity. Returns
    :attr:`SupabaseOAuthSessionLookup.LIVE` only when the exact named
    session exists, belongs to the exact verified user and OAuth client, and
    has not passed its authoritative ``not_after`` bound. Every other shape —
    signed out, revoked, superseded, expired, mismatched user or client, or a
    browser session presented as an OAuth credential — is the same
    confirmed-absent outcome: not live, and therefore not admitted.
    """
    with transaction(pool) as conn:
        row = conn.execute(
            _lookup_query(),
            (session_id, user_id, oauth_client_id),
        ).fetchone()
    if row is None:
        return SupabaseOAuthSessionLookup.NOT_LIVE
    return SupabaseOAuthSessionLookup.LIVE
