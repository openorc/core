"""Durable MCP Events webhook delivery bookkeeping (issue #529).

The transport-owned persistence boundary for the delivery leaf: accepted
occurrences, durable attempt counting, atomic claims with fencing tokens and
finite leases, fenced classified outcome settlement, stale-claim recovery,
inadmissible-work terminalization and bounded retention. Postgres owns every
durable delivery fact; the serving process owns none.

The logical identity is exactly one occurrence per subscription generation —
the primary key ``(subscription_id, activation_generation, workflow_event_id)``
doubles as the idempotent acceptance key, including settled rows within the
bounded retention horizon, so a duplicate live hint can never create a second
delivery or reset attempt counts, identity, or deadlines.

Rows carry only bookkeeping facts. No payloads, audit context, signing
material, tokens, or raw response data is ever stored, and the per-host
grouping key is a one-way digest over the normalized destination host — never
a callback URL.

Concurrency discipline: claims are taken with ``FOR UPDATE SKIP LOCKED`` over
a fresh fencing token and a finite lease so competing dispatchers across
processes can never start a new request on another claimant's attempt; every
settlement is fenced on the claim token and the still-live lease; stale
leases are recovered without replenishing the consumed attempt budget;
expired, exhausted and superseded-generation work is terminalized, never
redispatched; the shared durable admission bounds are enforced under
transaction-scoped advisory keys inside the acceptance transaction; and the
subscription foreign key cascades, so subscription removal discards queued
work immediately.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final
from uuid import UUID

from openorc.persistence.pool import DatabasePool
from openorc.persistence.transactions import transaction

__all__ = [
    "STATE_ABANDONED",
    "STATE_CLAIMED",
    "STATE_DELIVERED",
    "STATE_PENDING",
    "DeliveryRecordRow",
    "abandon_inadmissible_deliveries",
    "accept_delivery",
    "admit_delivery_atomically",
    "claim_due_deliveries",
    "delete_superseded_generation_deliveries",
    "cleanup_retained_deliveries",
    "count_outstanding_for_destination",
    "count_retained_deliveries",
    "destination_admission_key",
    "get_delivery_record",
    "reclaim_unsent_claim",
    "recover_expired_claims",
    "retained_admission_key",
    "settle_claim",
]

STATE_PENDING: Final[str] = "pending"
STATE_CLAIMED: Final[str] = "claimed"
STATE_DELIVERED: Final[str] = "delivered"
STATE_ABANDONED: Final[str] = "abandoned"

_COLUMNS: Final[str] = (
    "subscription_id, activation_generation, workflow_event_id, workspace_id, "
    "destination_key, message_id, occurred_at, accepted_at, retry_deadline, due_at, "
    "state, attempts, claim_token, claim_lease_expires_at, revision_evidence, "
    "created_at, updated_at"
)

# The advisory admission keyspace of the composed durable acceptance
# (issue #529): both shared bounds are (classid, objid) pairs in this single
# xact-lock keyspace. The shared retained-table key (objid 0) always precedes
# the destination key, so every competing admission follows the same order and
# no deadlock is possible among the admission keys themselves.
_ADMIT_KEYSPACE: Final[int] = 529_000_000


def retained_admission_key() -> tuple[int, int]:
    """The shared transaction-scoped advisory key of the retained bound."""
    return (_ADMIT_KEYSPACE, 0)


def destination_admission_key(destination_key: str) -> tuple[int, int]:
    """The transaction-scoped advisory key of one destination host's bound.

    A one-way digest over the grouping key (which is itself a one-way digest
    over the normalized destination host) — never the destination itself."""
    digest = hashlib.sha256(destination_key.encode("utf-8")).digest()
    return (_ADMIT_KEYSPACE, int.from_bytes(digest[:4], "big") & 0x7FFFFFFF)


@dataclass(frozen=True, slots=True)
class DeliveryRecordRow:
    """One durable delivery bookkeeping row (the non-secret projection)."""

    subscription_id: UUID
    activation_generation: UUID
    workflow_event_id: UUID
    workspace_id: UUID
    destination_key: str
    message_id: str
    occurred_at: datetime
    accepted_at: datetime
    retry_deadline: datetime
    due_at: datetime
    state: str
    attempts: int
    claim_token: UUID | None
    claim_lease_expires_at: datetime | None
    revision_evidence: int
    created_at: datetime
    updated_at: datetime


def _row_from(row: Sequence[Any]) -> DeliveryRecordRow:
    return DeliveryRecordRow(
        subscription_id=row[0],
        activation_generation=row[1],
        workflow_event_id=row[2],
        workspace_id=row[3],
        destination_key=row[4],
        message_id=row[5],
        occurred_at=row[6],
        accepted_at=row[7],
        retry_deadline=row[8],
        due_at=row[9],
        state=row[10],
        attempts=row[11],
        claim_token=row[12],
        claim_lease_expires_at=row[13],
        revision_evidence=row[14],
        created_at=row[15],
        updated_at=row[16],
    )


def count_retained_deliveries(pool: DatabasePool) -> int:
    """Count every retained delivery row — the total bookkeeping bound."""
    with transaction(pool) as conn:
        row = conn.execute("select count(*) from openorc.mcp_event_deliveries").fetchone()
    assert row is not None, "count(*) always returns one row"
    return int(row[0])


def count_outstanding_for_destination(pool: DatabasePool, *, destination_key: str) -> int:
    """Count one grouping key's outstanding (accepted or in-flight) rows.

    The per-destination-host admission bound, enforced across competing
    serving processes through the shared table. The key is the one-way
    destination digest — never a URL. Prefer
    :func:`admit_delivery_atomically` for the concurrency-safe composed
    admission that enforces these bounds under advisory keys."""
    with transaction(pool) as conn:
        row = conn.execute(
            "select count(*) from openorc.mcp_event_deliveries "
            "where destination_key = %s and state in ('pending', 'claimed')",
            (destination_key,),
        ).fetchone()
    assert row is not None, "count(*) always returns one row"
    return int(row[0])


def accept_delivery(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
    workspace_id: UUID,
    destination_key: str,
    message_id: str,
    occurred_at: datetime,
    accepted_at: datetime,
    retry_deadline: datetime,
    due_at: datetime,
) -> bool:
    """Atomically insert-or-ignore one delivery acceptance.

    Returns whether this call created the row. A losing duplicate hint
    creates nothing and resets nothing: the durable acceptance is the
    authority for attempt counts, identity and deadlines. The concurrency-
    safe composed admission that also enforces the shared bounds is
    :func:`admit_delivery_atomically`; this function is the bare
    insert-or-ignore primitive used where the bounds are not in play."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "insert into openorc.mcp_event_deliveries ("
            "subscription_id, activation_generation, workflow_event_id, workspace_id, "
            "destination_key, message_id, occurred_at, accepted_at, retry_deadline, "
            "due_at, state, attempts) values ("
            "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', 0) "
            "on conflict (subscription_id, activation_generation, workflow_event_id) "
            "do nothing returning subscription_id",
            (
                subscription_id,
                activation_generation,
                workflow_event_id,
                workspace_id,
                destination_key,
                message_id,
                occurred_at,
                accepted_at,
                retry_deadline,
                due_at,
            ),
        )
        return cursor.fetchone() is not None


def admit_delivery_atomically(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
    workspace_id: UUID,
    destination_key: str,
    message_id: str,
    occurred_at: datetime,
    accepted_at: datetime,
    retry_deadline: datetime,
    due_at: datetime,
    max_retained_rows: int,
    max_outstanding_per_destination: int,
) -> bool:
    """Concurrency-safely enforce both admission bounds, then accept.

    The bounds are enforced across competing serving processes through
    transaction-scoped advisory locks taken INSIDE the caller's composed
    acceptance transaction: the shared retained-table key
    (:func:`retained_admission_key`) serializes the table count, the
    destination-host key (:func:`destination_admission_key`) serializes the
    per-host count — so concurrent acceptances of different subscriptions
    can never both pass a count-then-insert race and exceed a shared limit.
    The keys are taken last, after the caller's profile/row locks, so every
    composition follows the same order; the shared key always precedes the
    destination key, so no deadlock is possible among them.

    On success the acceptance inserts under the exact composite key with the
    same insert-or-ignore semantics as :func:`accept_delivery`: a losing
    duplicate hint creates nothing and resets nothing. Returns False on
    pressure refusal — the table never grows past either shared bound and
    no in-window dedupe record is ever evicted."""
    with transaction(pool) as conn:
        conn.execute("select pg_advisory_xact_lock(%s, %s)", retained_admission_key())
        retained = conn.execute("select count(*) from openorc.mcp_event_deliveries").fetchone()
        assert retained is not None, "count(*) always returns one row"
        if int(retained[0]) >= max_retained_rows:
            return False
        conn.execute(
            "select pg_advisory_xact_lock(%s, %s)",
            destination_admission_key(destination_key),
        )
        outstanding = conn.execute(
            "select count(*) from openorc.mcp_event_deliveries "
            "where destination_key = %s and state in ('pending', 'claimed')",
            (destination_key,),
        ).fetchone()
        assert outstanding is not None, "count(*) always returns one row"
        if int(outstanding[0]) >= max_outstanding_per_destination:
            return False
        cursor = conn.execute(
            "insert into openorc.mcp_event_deliveries ("
            "subscription_id, activation_generation, workflow_event_id, workspace_id, "
            "destination_key, message_id, occurred_at, accepted_at, retry_deadline, "
            "due_at, state, attempts) values ("
            "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', 0) "
            "on conflict (subscription_id, activation_generation, workflow_event_id) "
            "do nothing returning subscription_id",
            (
                subscription_id,
                activation_generation,
                workflow_event_id,
                workspace_id,
                destination_key,
                message_id,
                occurred_at,
                accepted_at,
                retry_deadline,
                due_at,
            ),
        )
        return cursor.fetchone() is not None


def claim_due_deliveries(
    pool: DatabasePool,
    *,
    now: datetime,
    lease_expires_at: datetime,
    limit: int,
    max_attempts: int,
    exclude_destination_keys: Sequence[str] = (),
) -> list[DeliveryRecordRow]:
    """Atomically claim one bounded batch of due deliveries.

    Competing dispatchers serialize through ``FOR UPDATE SKIP LOCKED``: each
    claimed row durably consumes one attempt (``attempts + 1``) before any
    effect, receives a fresh fencing token and a finite lease, and is taken
    only while its absolute retry deadline and attempt budget still permit a
    next attempt, its subscription row is still live under the exact accepted
    generation, and its destination host is not excluded by this claimant.
    Rows whose deadline passed, whose budget is exhausted, whose subscription
    generation no longer matches (or whose grant expired) are never claimed —
    the aggregate maintenance or a later pass owns them."""
    with transaction(pool) as conn:
        rows = conn.execute(
            "update openorc.mcp_event_deliveries d set "
            "state = 'claimed', attempts = d.attempts + 1, "
            "claim_token = gen_random_uuid(), claim_lease_expires_at = %s, "
            "updated_at = now() "
            "where (d.subscription_id, d.activation_generation, d.workflow_event_id) in ("
            "  select k.subscription_id, k.activation_generation, k.workflow_event_id "
            "  from openorc.mcp_event_deliveries k "
            "  where k.state = 'pending' and k.due_at <= %s "
            "    and k.retry_deadline > %s and k.attempts < %s "
            "    and not (k.destination_key = any(%s)) "
            "    and exists ("
            "      select 1 from openorc.mcp_event_subscriptions s "
            "      where s.id = k.subscription_id "
            "        and s.activation_generation = k.activation_generation "
            "        and s.expires_at > %s) "
            "  order by k.due_at, k.subscription_id, k.workflow_event_id "
            "  limit %s for update skip locked) "
            f"returning {_COLUMNS}",
            (
                lease_expires_at,
                now,
                now,
                max_attempts,
                list(exclude_destination_keys),
                now,
                limit,
            ),
        ).fetchall()
    return [_row_from(row) for row in rows]


def get_delivery_record(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
) -> DeliveryRecordRow | None:
    """Read one delivery row by its exact logical key, or None when absent."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_COLUMNS} from openorc.mcp_event_deliveries "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s",
            (subscription_id, activation_generation, workflow_event_id),
        ).fetchone()
    return None if row is None else _row_from(row)


def refresh_claim_admission(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
    claim_token: UUID,
    revision_evidence: int,
) -> bool:
    """Durably admit one outbound attempt on a still-owned claim.

    Called inside the caller's composed send-admission transaction, with the
    delivery row locked: the claim must still be owned (token, state, and a
    lease that is still live against the authoritative DB clock) for the
    exact delivery key, and the delivery's absolute retry deadline must
    still permit the attempt against the fresh authoritative clock
    (``clock_timestamp()`` — the transaction-start timestamp predates the
    locks and the authorization checks, so an admission that waits across
    the deadline would otherwise still be admitted) — a valid earlier
    claim can never produce a request outside its permitted window,
    however long the admission itself was delayed. The send-admission's
    authoritative re-proofs run in the same composition before this
    commits. On success the row carries the subscription revision the
    attempt linearized with."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "revision_evidence = %s, updated_at = now() "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s and claim_token = %s "
            "and state = 'claimed' and claim_lease_expires_at > clock_timestamp() "
            "and retry_deadline > clock_timestamp()",
            (
                revision_evidence,
                subscription_id,
                activation_generation,
                workflow_event_id,
                claim_token,
            ),
        )
        return cursor.rowcount > 0


def settle_claim(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
    claim_token: UUID,
    state: str,
    due_at: datetime | None,
) -> bool:
    """Settle one attempt's classified outcome under claim fencing.

    Only the claimant whose fencing token still owns the row settles it: a
    losing or expired claimant (its lease reclaimed by another, or simply
    past its finite lease) settles nothing and starts no new request. A
    retry settlement installs the new durable not-before; acknowledged and
    terminal settlements close the row."""
    if state not in (STATE_PENDING, STATE_DELIVERED, STATE_ABANDONED):
        raise ValueError("settlement state must be a classified outcome")
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "state = %s, due_at = coalesce(%s, due_at), "
            "claim_token = null, claim_lease_expires_at = null, updated_at = now() "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s and claim_token = %s and state = 'claimed' "
            "and claim_lease_expires_at > now()",
            (
                state,
                due_at,
                subscription_id,
                activation_generation,
                workflow_event_id,
                claim_token,
            ),
        )
        return cursor.rowcount > 0


def reclaim_unsent_claim(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    workflow_event_id: UUID,
    claim_token: UUID,
) -> bool:
    """Return one locally-collided claim to the due state, attempt restored.

    A claim bounced by THIS process's own admission gates (a busy
    destination host or full send capacity) never began an effect: the
    attempt the claim consumed at claim time is restored, so ordinary
    local contention cannot exhaust the durable retry budget. Crashed or
    uncertain claims keep their consumed budget — that is
    :func:`recover_expired_claims`'s contract, never this one. The still-
    live lease fences the reclaim exactly like a settlement."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "state = 'pending', attempts = greatest(attempts - 1, 0), "
            "claim_token = null, claim_lease_expires_at = null, updated_at = now() "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s and claim_token = %s and state = 'claimed' "
            "and claim_lease_expires_at > now()",
            (
                subscription_id,
                activation_generation,
                workflow_event_id,
                claim_token,
            ),
        )
        return cursor.rowcount > 0


def recover_expired_claims(
    pool: DatabasePool, *, now: datetime, limit: int, max_attempts: int
) -> int:
    """Return expired leases' work to the due state without replenishment.

    A crashed or uncertain claimed attempt keeps its durably consumed
    attempt budget: recovery reclaims only the lease, preserving the
    original message id, identity, deadline and attempt count. A claim whose
    deadline has passed or whose budget is exhausted is terminalized
    ``abandoned`` instead of returned to the due state — it can never be
    dispatched again."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries d set "
            "state = case "
            "  when d.retry_deadline <= %s or d.attempts >= %s then 'abandoned' "
            "  else 'pending' end, "
            "claim_token = null, claim_lease_expires_at = null, "
            "updated_at = now() "
            "where (d.subscription_id, d.activation_generation, d.workflow_event_id) in ("
            "  select k.subscription_id, k.activation_generation, k.workflow_event_id "
            "  from openorc.mcp_event_deliveries k "
            "  where k.state = 'claimed' and k.claim_lease_expires_at <= %s "
            "  order by k.claim_lease_expires_at limit %s for update skip locked)",
            (now, max_attempts, now, limit),
        )
        return cursor.rowcount


def delete_superseded_generation_deliveries(
    pool: DatabasePool, *, subscription_id: UUID, activation_generation: UUID
) -> int:
    """Delete one subscription's delivery rows of superseded generations.

    Called when an expired key is reactivated under a fresh activation
    generation: the old generations' bookkeeping can never attach to the
    newly live key and is reclaimed with the authoritative mutation instead
    of lingering unclaimable. Rows of the exact new generation are never
    touched."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "delete from openorc.mcp_event_deliveries "
            "where subscription_id = %s and activation_generation <> %s",
            (subscription_id, activation_generation),
        )
        return cursor.rowcount


def abandon_inadmissible_deliveries(
    pool: DatabasePool, *, now: datetime, limit: int, max_attempts: int
) -> int:
    """Terminalize one bounded batch of work that can never be dispatched.

    Pending rows past the absolute retry deadline or beyond their consumed
    attempt budget, and rows whose subscription's activation generation no
    longer matches the row's accepted generation (a replacement generation
    or reactivation owns the key now), are settled ``abandoned`` — they can
    never be claimed again, so stale-generation bookkeeping never lingers
    and no expired or exhausted work is ever redispatched outside its
    authorized budget. The subscription foreign key cascade already removes
    the rows of removed subscriptions."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries d set "
            "state = 'abandoned', claim_token = null, "
            "claim_lease_expires_at = null, updated_at = now() "
            "where (d.subscription_id, d.activation_generation, d.workflow_event_id) in ("
            "  select k.subscription_id, k.activation_generation, k.workflow_event_id "
            "  from openorc.mcp_event_deliveries k "
            "  where k.state = 'pending' "
            "    and (k.retry_deadline <= %s or k.attempts >= %s "
            "         or not exists ("
            "           select 1 from openorc.mcp_event_subscriptions s "
            "           where s.id = k.subscription_id "
            "             and s.activation_generation = k.activation_generation)) "
            "  order by k.due_at limit %s for update skip locked)",
            (now, max_attempts, limit),
        )
        return cursor.rowcount


def cleanup_retained_deliveries(
    pool: DatabasePool,
    *,
    retry_cutoff: datetime,
    accepted_cutoff: datetime,
    limit: int,
) -> int:
    """Delete one bounded batch of terminal rows past the retention cutoffs.

    Terminal rows are kept through the later of their original retry
    deadline (``retry_cutoff``) and the occurrence's live-hint admission
    window past acceptance (``accepted_cutoff``) — the dedupe record
    outlives every window a duplicate hint could still arrive in — then
    reclaimed boundedly. The cutoffs are caller-computed
    instants; this query never recomputes policy."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "delete from openorc.mcp_event_deliveries d where "
            "(d.subscription_id, d.activation_generation, d.workflow_event_id) in ("
            "  select k.subscription_id, k.activation_generation, k.workflow_event_id "
            "  from openorc.mcp_event_deliveries k "
            "  where k.state in ('delivered', 'abandoned') "
            "    and k.retry_deadline <= %s and k.accepted_at <= %s "
            "  order by k.retry_deadline limit %s for update skip locked)",
            (retry_cutoff, accepted_cutoff, limit),
        )
        return cursor.rowcount
