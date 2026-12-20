"""Durable MCP Events webhook delivery bookkeeping (issue #529).

The transport-owned persistence boundary for the delivery leaf: accepted
occurrences, durable attempt counting, atomic claims with fencing tokens and
finite leases, fenced classified outcome settlement, stale-claim recovery and
bounded retention. Postgres owns every durable delivery fact; the serving
process owns none.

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
settlement is fenced on the claim token; stale leases are recovered without
replenishing the consumed attempt budget; and the subscription foreign key
cascades, so subscription removal discards queued work immediately.
"""

from __future__ import annotations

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
    "accept_delivery",
    "claim_due_deliveries",
    "cleanup_retained_deliveries",
    "count_outstanding_for_destination",
    "count_retained_deliveries",
    "get_delivery_record",
    "recover_expired_claims",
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
    destination digest — never a URL."""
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
    authority for attempt counts, identity and deadlines."""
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


def claim_due_deliveries(
    pool: DatabasePool, *, now: datetime, lease_expires_at: datetime, limit: int
) -> list[DeliveryRecordRow]:
    """Atomically claim one bounded batch of due deliveries.

    Competing dispatchers serialize through ``FOR UPDATE SKIP LOCKED``: each
    claimed row durably consumes one attempt (``attempts + 1``) before any
    effect, receives a fresh fencing token and a finite lease, and is taken
    only while its subscription row is still live under the exact accepted
    generation. Rows whose subscription generation no longer matches (or
    whose grant expired) are never claimed — the aggregate cleanup or a
    later pass owns them."""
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
            "    and exists ("
            "      select 1 from openorc.mcp_event_subscriptions s "
            "      where s.id = k.subscription_id "
            "        and s.activation_generation = k.activation_generation "
            "        and s.expires_at > %s) "
            "  order by k.due_at, k.subscription_id, k.workflow_event_id "
            "  limit %s for update skip locked) "
            f"returning {_COLUMNS}",
            (lease_expires_at, now, now, limit),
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
    delivery row locked: the claim must still be owned (token, state, lease)
    for the exact delivery key, and the send-admission's authoritative
    re-proofs run in the same composition before this commits. On success the
    row carries the subscription revision the attempt linearized with."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "revision_evidence = %s, updated_at = now() "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s and claim_token = %s "
            "and state = 'claimed' and claim_lease_expires_at > now()",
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
    losing or expired claimant (its lease reclaimed by another) settles
    nothing and starts no new request. A retry settlement installs the new
    durable not-before; acknowledged and terminal settlements close the
    row."""
    if state not in (STATE_PENDING, STATE_DELIVERED, STATE_ABANDONED):
        raise ValueError("settlement state must be a classified outcome")
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "state = %s, due_at = coalesce(%s, due_at), "
            "claim_token = null, claim_lease_expires_at = null, updated_at = now() "
            "where subscription_id = %s and activation_generation = %s "
            "and workflow_event_id = %s and claim_token = %s and state = 'claimed'",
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


def recover_expired_claims(pool: DatabasePool, *, now: datetime, limit: int) -> int:
    """Return expired leases' work to the due state without replenishment.

    A crashed or uncertain claimed attempt keeps its durably consumed
    attempt budget: recovery reclaims only the lease, preserving the
    original message id, identity, deadline and attempt count."""
    with transaction(pool) as conn:
        cursor = conn.execute(
            "update openorc.mcp_event_deliveries set "
            "state = 'pending', claim_token = null, claim_lease_expires_at = null, "
            "updated_at = now() "
            "where id in ("
            "  select id from openorc.mcp_event_deliveries "
            "  where state = 'claimed' and claim_lease_expires_at <= %s "
            "  order by claim_lease_expires_at limit %s for update skip locked)",
            (now, limit),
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
            "delete from openorc.mcp_event_deliveries where id in ("
            "  select id from openorc.mcp_event_deliveries "
            "  where state in ('delivered', 'abandoned') "
            "    and retry_deadline <= %s and accepted_at <= %s "
            "  order by retry_deadline limit %s for update skip locked)",
            (retry_cutoff, accepted_cutoff, limit),
        )
        return cursor.rowcount
