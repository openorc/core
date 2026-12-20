"""Durable MCP Events webhook subscription storage (issue #544).

The one persistence boundary for the grant-bound webhook subscription rows
backing the official MCP Events extension (SEP-3415 Beta, pinned snapshot
``537c03d0815f422ce2b347651185164d53abbd32``). Postgres is the canonical
subscription truth: activation, renewal, expiry, verification evidence and
revision/currentness live here so the serving process stays stateless and
the later delivery leaf (issue #529) can recheck every fact immediately
before a send.

The subscription identity is the deterministic opaque id derived from an
unambiguous canonical serialization of the immutable compound key (the
grant-bound principal, the exact accepted callback URL, the event name, and
the canonical JSON arguments) — the primary key is therefore the idempotent
upsert key itself. The id is a routing handle only: it carries no client
authority, and every authorization decision re-proves the key members
against the caller's verified admission.

Concurrency discipline: mutating compositions take the exact row under
``SELECT ... FOR UPDATE`` inside the caller's composed transaction, so a
losing racing operation can never revive a revoked or deleted grant, leak a
secret, or alter another caller's key. No database transaction is ever held
across network I/O — the verification challenge runs outside any
transaction, and the final commit re-proves the scoped key.

Secret material never appears here: rows carry only opaque purpose-specific
Vault references (:mod:`openorc.persistence.mcp_event_secrets`) plus a
non-secret SHA-256 fingerprint used to detect a same-value refresh.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final
from uuid import UUID

from openorc.persistence.pool import DatabasePool
from openorc.persistence.time import normalize_utc
from openorc.persistence.transactions import transaction

__all__ = [
    "ADMISSION_MODE_COMPATIBILITY",
    "ADMISSION_MODE_STRICT",
    "McpEventSubscriptionRow",
    "compute_subscription_id",
    "count_live_subscriptions",
    "delete_subscription",
    "delete_subscriptions",
    "get_subscription",
    "get_subscription_for_update",
    "insert_subscription",
    "list_eligible_for_event",
    "list_expired_for_update",
    "list_for_profile",
    "list_for_task",
    "list_for_workspace",
    "list_live_subscriptions_page",
    "list_prunable_previous_secrets",
    "newest_verification_evidence",
    "read_server_time",
    "update_subscription_grant",
]

# The durable admission-policy provenance values (issue #525's two modes).
ADMISSION_MODE_STRICT: Final[str] = "strict"
ADMISSION_MODE_COMPATIBILITY: Final[str] = "compatibility"

_COLUMNS: Final[str] = (
    "id, profile_id, workspace_id, task_id, oauth_client_id, session_id, "
    "resource_scope, issuer, admission_mode, event_name, arguments, callback_url, "
    "secret_reference, previous_secret_reference, previous_secret_expires_at, "
    "secret_fingerprint, url_verified_at, expires_at, revision, created_at, updated_at, "
    "activation_generation, activation_instant"
)

# The canonical key-member separator: a byte no key member can contain (the
# members are a canonical UUID rendering, a canonical URL string, a catalog
# name, and a canonical JSON document).
_KEY_SEPARATOR: Final[str] = "\x1f"


@dataclass(frozen=True, slots=True)
class McpEventSubscriptionRow:
    """One durable webhook subscription row (non-secret projection).

    ``arguments`` is the canonical validated filter; ``secret_reference`` and
    ``previous_secret_reference`` are opaque Vault references, never secret
    material. ``expires_at`` is the server-clock expiry of the granted finite
    TTL, and ``revision`` advances on every committed mutation.
    """

    id: UUID
    profile_id: UUID
    workspace_id: UUID
    task_id: UUID | None
    oauth_client_id: UUID
    session_id: UUID
    resource_scope: str
    issuer: str
    admission_mode: str
    event_name: str
    arguments: str
    callback_url: str
    secret_reference: str
    previous_secret_reference: str | None
    previous_secret_expires_at: datetime | None
    secret_fingerprint: str
    url_verified_at: datetime
    expires_at: datetime
    revision: int
    created_at: datetime
    updated_at: datetime
    # Internal delivery plumbing (issue #529): never part of the compound
    # key, never protocol-visible.
    activation_generation: UUID
    activation_instant: datetime


def compute_subscription_id(
    *,
    profile_id: UUID,
    oauth_client_id: UUID,
    session_id: UUID,
    resource_scope: str,
    issuer: str,
    admission_mode: str,
    callback_url: str,
    event_name: str,
    arguments_json: str,
) -> UUID:
    """Derive the deterministic opaque subscription id from the exact key.

    The truncated SHA-256 digest of the canonical key serialization rendered
    as a UUID: stable across restarts, unique per key member combination, and
    reversible by no one (the serialization is public knowledge but the id
    grants nothing). Every member is already canonical when this is called.
    """
    serialization = _KEY_SEPARATOR.join(
        (
            str(profile_id),
            str(oauth_client_id),
            str(session_id),
            resource_scope,
            issuer,
            admission_mode,
            callback_url,
            event_name,
            arguments_json,
        )
    ).encode("utf-8")
    digest = hashlib.sha256(serialization).digest()
    return UUID(bytes=digest[:16])


def canonical_arguments_json(arguments: Mapping[str, object]) -> str:
    """Return the canonical JSON serialization of validated arguments.

    Sorted keys, compact separators, already-canonical values: the exact
    serialization the subscription key derivation and the durable arguments
    column both use, so equivalent spellings address one subscription.
    """
    return json.dumps(dict(arguments), sort_keys=True, separators=(",", ":"))


def _subscription_from_row(row: Sequence[Any]) -> McpEventSubscriptionRow:
    """Map one durable row; the jsonb arguments re-canonicalize on read."""
    return McpEventSubscriptionRow(
        id=row[0],
        profile_id=row[1],
        workspace_id=row[2],
        task_id=row[3],
        oauth_client_id=row[4],
        session_id=row[5],
        resource_scope=row[6],
        issuer=row[7],
        admission_mode=row[8],
        event_name=row[9],
        arguments=canonical_arguments_json(row[10]),
        callback_url=row[11],
        secret_reference=row[12],
        previous_secret_reference=row[13],
        previous_secret_expires_at=row[14],
        secret_fingerprint=row[15],
        url_verified_at=row[16],
        expires_at=row[17],
        revision=row[18],
        created_at=row[19],
        updated_at=row[20],
        activation_generation=row[21],
        activation_instant=row[22],
    )


def get_subscription(
    pool: DatabasePool, *, subscription_id: UUID
) -> McpEventSubscriptionRow | None:
    """Read one subscription row by exact id, or None when absent."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions where id = %s",
            (subscription_id,),
        ).fetchone()
    return None if row is None else _subscription_from_row(row)


def read_server_time(pool: DatabasePool) -> datetime:
    """The authoritative Postgres clock instant for one durable mutation.

    Called inside the caller's composed transaction, this is the fresh
    authoritative mutation time the expiry/reactivation decisions are
    evaluated against — never a request's earlier timestamp.
    ``clock_timestamp()`` is deliberately read instead of ``now()``: the
    transaction-start timestamp predates lock acquisition and subsequent
    authorization checks, so an admission that waits across a boundary
    would otherwise be judged against a stale instant."""
    with transaction(pool) as conn:
        row = conn.execute("select clock_timestamp()").fetchone()
    assert row is not None, "select clock_timestamp() always returns one row"
    return normalize_utc(row[0])


def get_subscription_for_update(
    pool: DatabasePool, *, subscription_id: UUID
) -> McpEventSubscriptionRow | None:
    """Read one subscription row under its row lock inside the caller's
    transaction scope (a savepoint when composed), serializing concurrent
    refresh, rotation and unsubscribe on the exact key."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions where id = %s for update",
            (subscription_id,),
        ).fetchone()
    return None if row is None else _subscription_from_row(row)


def lock_profile_for_subscription_mutation(pool: DatabasePool, *, profile_id: UUID) -> None:
    """Lock the Profile root inside the caller's composed transaction.

    Serializes the per-Profile live-subscription quota across concurrent
    subscribe compositions: a concurrent child INSERT takes a conflicting
    ``FOR KEY SHARE`` lock during its foreign-key check, so the quota count
    the composition re-proves under this lock is exact."""
    with transaction(pool) as conn:
        conn.execute(
            "select id from openorc.profiles where id = %s for update",
            (profile_id,),
        )


def count_live_subscriptions(
    pool: DatabasePool, *, profile_id: UUID, now: datetime, exclude_id: UUID | None = None
) -> int:
    """Count the Profile's live (unexpired) subscriptions — the quota basis.

    ``exclude_id`` removes one row from the count: an expired key's
    reactivation counts as a new live slot, so its own expired row (which
    no longer counts) must not mask the decision."""
    with transaction(pool) as conn:
        row = conn.execute(
            "select count(*) from openorc.mcp_event_subscriptions "
            "where profile_id = %s and expires_at > %s "
            "and (%s::uuid is null or id <> %s::uuid)",
            (profile_id, now, exclude_id, exclude_id),
        ).fetchone()
    assert row is not None, "count(*) always returns one row"
    return int(row[0])


def newest_verification_evidence(
    pool: DatabasePool,
    *,
    principal: tuple[UUID, UUID, UUID, str, str, str],
    callback_url: str,
    verified_after: datetime,
) -> datetime | None:
    """Return the newest successful verification instant for the exact
    (grant-bound principal, callback URL) pair within the caller's evidence
    window, or None. The principal members are (Profile, OAuth client,
    OAuth session, resource scope, issuer, admission mode): evidence is
    bounded successful verification of that same pair — never reused across
    principals, sessions, clients, issuers, resources, policies or
    different URLs."""
    profile_id, oauth_client_id, session_id, resource_scope, issuer, admission_mode = principal
    with transaction(pool) as conn:
        row = conn.execute(
            "select max(url_verified_at) from openorc.mcp_event_subscriptions "
            "where profile_id = %s and oauth_client_id = %s and session_id = %s "
            "and resource_scope = %s and issuer = %s and admission_mode = %s "
            "and callback_url = %s and url_verified_at > %s",
            (
                profile_id,
                oauth_client_id,
                session_id,
                resource_scope,
                issuer,
                admission_mode,
                callback_url,
                verified_after,
            ),
        ).fetchone()
    return None if row is None else row[0]


def insert_subscription(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID | None,
    oauth_client_id: UUID,
    session_id: UUID,
    resource_scope: str,
    issuer: str,
    admission_mode: str,
    event_name: str,
    arguments_json: str,
    callback_url: str,
    secret_reference: str,
    secret_fingerprint: str,
    url_verified_at: datetime,
    expires_at: datetime,
    activation_instant: datetime,
) -> McpEventSubscriptionRow:
    """Insert one fresh subscription row; the key id is the upsert identity.

    Called inside the caller's composed transaction so the referenced Vault
    secret creation and the row install commit atomically. A fresh row
    receives a fresh internal activation generation (the column default) and
    the caller's activation instant — the conservative start-from-now cutoff
    for its delivery hints (issue #529)."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"insert into openorc.mcp_event_subscriptions ({_COLUMNS}) values ("
            "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, null, null, "
            "%s, %s, %s, 0, now(), now(), gen_random_uuid(), %s) returning " + _COLUMNS,
            (
                subscription_id,
                profile_id,
                workspace_id,
                task_id,
                oauth_client_id,
                session_id,
                resource_scope,
                issuer,
                admission_mode,
                event_name,
                arguments_json,
                callback_url,
                secret_reference,
                secret_fingerprint,
                url_verified_at,
                expires_at,
                activation_instant,
            ),
        ).fetchone()
    assert row is not None, "the inserted subscription row is returned"
    return _subscription_from_row(row)


def update_subscription_grant(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    expires_at: datetime,
    secret_reference: str,
    previous_secret_reference: str | None,
    previous_secret_expires_at: datetime | None,
    secret_fingerprint: str,
    url_verified_at: datetime,
    new_activation_generation: UUID | None = None,
    new_activation_instant: datetime | None = None,
) -> McpEventSubscriptionRow:
    """Apply one refresh/rotation grant to the locked row; advance revision.

    Called inside the caller's composed transaction with the row lock held,
    so the losing racing operation cannot alter another caller's key. The
    secret references and the bounded previous-reference overlap move
    together with the new expiry.

    A refresh of a still-live key retains its activation generation; when
    the caller passes a fresh generation and activation instant (the expired
    key's reactivation path, decided from current server time at the
    authoritative mutation), the row moves to that generation atomically —
    old delivery bookkeeping can never attach to the reactivated key
    (issue #529)."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"update openorc.mcp_event_subscriptions set expires_at = %s, "
            "secret_reference = %s, previous_secret_reference = %s, "
            "previous_secret_expires_at = %s, secret_fingerprint = %s, "
            "url_verified_at = %s, "
            "activation_generation = coalesce(%s::uuid, activation_generation), "
            "activation_instant = coalesce(%s::timestamptz, activation_instant), "
            "revision = revision + 1, updated_at = now() "
            f"where id = %s returning {_COLUMNS}",
            (
                expires_at,
                secret_reference,
                previous_secret_reference,
                previous_secret_expires_at,
                secret_fingerprint,
                url_verified_at,
                new_activation_generation,
                new_activation_instant,
                subscription_id,
            ),
        ).fetchone()
    assert row is not None, "the locked subscription row is updated"
    return _subscription_from_row(row)


def delete_subscription(pool: DatabasePool, *, subscription_id: UUID) -> bool:
    """Delete one subscription row by exact id; return whether it existed."""
    with transaction(pool) as conn:
        row = conn.execute(
            "delete from openorc.mcp_event_subscriptions where id = %s returning id",
            (subscription_id,),
        ).fetchone()
    return row is not None


def delete_subscriptions(pool: DatabasePool, *, subscription_ids: list[UUID]) -> int:
    """Delete the exact subscription rows; return how many were removed.

    The aggregate-deletion lifecycle's row removal after the referenced
    Vault secrets have been deleted."""
    if not subscription_ids:
        return 0
    with transaction(pool) as conn:
        cursor = conn.execute(
            "delete from openorc.mcp_event_subscriptions where id = any(%s)",
            (subscription_ids,),
        )
    return cursor.rowcount


def list_eligible_for_event(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID | None,
    event_name: str,
    now: datetime,
) -> list[McpEventSubscriptionRow]:
    """List the live subscriptions matching one exact committed event.

    The C6 handoff's candidate query: an active (unexpired) subscription of
    the exact event name and Workspace matches when it filters the whole
    Workspace (``task_id`` null) or the exact committed Task — a
    Workspace-wide filter covers every Task occurrence in the Workspace. A
    Workspace-level occurrence (no Task) only matches Workspace-wide rows.
    Exact ownership/currentness is re-proved by the caller before any send;
    this query never trusts the filter schema alone."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions "
            "where workspace_id = %s and event_name = %s and expires_at > %s "
            "and (task_id is null or (%s::uuid is not null and task_id = %s::uuid))",
            (workspace_id, event_name, now, task_id, task_id),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def list_expired_for_update(
    pool: DatabasePool, *, now: datetime, limit: int
) -> list[McpEventSubscriptionRow]:
    """Lock one bounded batch of expired subscription rows for reclaim.

    Called inside the caller's composed transaction; the caller deletes the
    referenced Vault secrets and then the rows."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions "
            "where expires_at <= %s order by expires_at limit %s for update",
            (now, limit),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def list_for_profile(pool: DatabasePool, *, profile_id: UUID) -> list[McpEventSubscriptionRow]:
    """Lock every subscription row of one Profile for aggregate cleanup."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions "
            "where profile_id = %s for update",
            (profile_id,),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def list_for_workspace(pool: DatabasePool, *, workspace_id: UUID) -> list[McpEventSubscriptionRow]:
    """Lock every subscription row scoped to one Workspace for cleanup."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions "
            "where workspace_id = %s for update",
            (workspace_id,),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def list_for_task(pool: DatabasePool, *, task_id: UUID) -> list[McpEventSubscriptionRow]:
    """Lock every subscription row filtered to one exact Task for cleanup."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions where task_id = %s for update",
            (task_id,),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def list_prunable_previous_secrets(
    pool: DatabasePool, *, now: datetime, limit: int
) -> list[tuple[UUID, str]]:
    """Lock one bounded batch of rows whose previous signing reference's
    bounded overlap has expired; return (subscription id, reference) pairs
    for the caller's prune composition."""
    with transaction(pool) as conn:
        rows = conn.execute(
            "select id, previous_secret_reference from openorc.mcp_event_subscriptions "
            "where previous_secret_reference is not null and previous_secret_expires_at <= %s "
            "order by previous_secret_expires_at limit %s for update",
            (now, limit),
        ).fetchall()
    return [(row[0], row[1]) for row in rows]


def list_live_subscriptions_page(
    pool: DatabasePool,
    *,
    now: datetime,
    after_created_at: datetime,
    after_id: UUID,
    limit: int,
) -> list[McpEventSubscriptionRow]:
    """Read one fair, bounded page of live (unexpired) subscriptions.

    The C6 maintenance revalidation pass's pagination seam: rows strictly
    after the (created_at, id) cursor key, ordered by the same key, so every
    pass resumes exactly where the last one stopped — no permanently
    starved later rows across passes. Locking is deliberately absent: the
    revalidation pass only observes; any authoritative mutation re-locks the
    exact row inside its own composition."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_subscriptions "
            "where expires_at > %s and (created_at, id) > (%s, %s) "
            "order by created_at, id limit %s",
            (now, after_created_at, after_id, limit),
        ).fetchall()
    return [_subscription_from_row(row) for row in rows]


def clear_previous_secret(pool: DatabasePool, *, subscription_id: UUID) -> None:
    """Clear one row's expired previous signing reference in place."""
    with transaction(pool) as conn:
        conn.execute(
            "update openorc.mcp_event_subscriptions set previous_secret_reference = null, "
            "previous_secret_expires_at = null, revision = revision + 1, updated_at = now() "
            "where id = %s",
            (subscription_id,),
        )
