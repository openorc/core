-- Durable MCP Events webhook delivery bookkeeping (Phase 3.5C6, issue #529).
--
-- The transport-owned compact delivery table behind the verified, currently
-- authorized active-subscription webhook delivery:
--
--   McpEventSubscription generation -> McpEventDelivery occurrence
--
-- Durable properties carried by this migration:
--
-- - Logical uniqueness is exactly one occurrence per subscription
--   generation: the primary key (subscription_id, activation_generation,
--   workflow_event_id) is the idempotent acceptance key, and settled rows
--   count toward it within the bounded retention horizon, so a duplicate
--   live hint can never create a second delivery for an event in the same
--   generation — the same-generation refresh path included.
-- - Rows reference the exact subscription id and the activation generation
--   the delivery was accepted under. The subscription foreign key cascades
--   on subscription deletion (unsubscribe, expiry reclaim, deactivation),
--   so removal closes ordinary event admissions and discards queued work
--   immediately; an old generation's rows are deleted with the row and can
--   never attach to a newly live key, including expired in-place
--   reactivation.
-- - The workflow_event foreign key cascades on audit-event loss, so the
--   loss of the committed fact cannot leave sendable orphan work.
-- - ``message_id`` is the independently generated high-entropy header-safe
--   identifier created once at acceptance and reused for every attempt,
--   including ambiguous-acknowledgement recovery. It is never derived from
--   the event id.
-- - ``destination_key`` is the privacy-safe grouping key: a one-way SHA-256
--   over the normalized destination host. It exists so the per-host
--   admission bound can be enforced across competing serving processes
--   without ever storing or exposing a callback URL.
-- - ``retry_deadline`` is the absolute bound of the delivery's retry
--   window; ``due_at`` is the durable not-before for the next attempt;
--   ``attempts`` is the durably consumed attempt count (counted before
--   effects); ``claim_token``/``claim_lease_expires_at`` fence one
--   dispatcher's claim with a finite lease; and ``revision_evidence``
--   records the subscription revision the send admission linearized with.
-- - ``state`` is the closed classified outcome vocabulary: ``pending``
--   (accepted, including retry-due), ``claimed`` (one fenced in-flight
--   lease), ``delivered`` (acknowledged), ``abandoned`` (terminal/no
--   permissible next attempt). No payloads, audit context, signing
--   material, tokens, or raw response data has a column here.
-- - No privileges are granted to browser-facing roles: the schema-level
--   lockout established by create_openorc_schema carries isolation.

create table openorc.mcp_event_deliveries (
    subscription_id uuid not null,
    activation_generation uuid not null,
    workflow_event_id uuid not null,
    workspace_id uuid not null,
    destination_key text not null check (destination_key ~ '\S'),
    message_id text not null check (message_id ~ '\S'),
    occurred_at timestamptz not null,
    accepted_at timestamptz not null,
    retry_deadline timestamptz not null,
    due_at timestamptz not null,
    state text not null check (state in ('pending', 'claimed', 'delivered', 'abandoned')),
    attempts integer not null default 0 check (attempts >= 0),
    claim_token uuid,
    claim_lease_expires_at timestamptz,
    revision_evidence bigint not null default 0 check (revision_evidence >= 0),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),

    primary key (subscription_id, activation_generation, workflow_event_id),
    constraint mcp_event_deliveries_subscription_fkey foreign key (subscription_id)
        references openorc.mcp_event_subscriptions (id) on delete cascade,
    constraint mcp_event_deliveries_workflow_event_fkey foreign key (workflow_event_id)
        references openorc.workflow_events (id) on delete cascade,
    constraint mcp_event_deliveries_claim_pair_check check (
        (claim_token is null) = (claim_lease_expires_at is null)
    ),
    constraint mcp_event_deliveries_deadline_check check (retry_deadline >= due_at)
);

-- The due-work scan: accepted, not-yet-terminal rows whose not-before has
-- passed, ordered by due time.
create index mcp_event_deliveries_due_idx
    on openorc.mcp_event_deliveries (due_at)
    where state = 'pending';

-- The per-destination-host admission bound across competing processes:
-- every outstanding (accepted or in-flight) row of one grouping key.
create index mcp_event_deliveries_destination_outstanding_idx
    on openorc.mcp_event_deliveries (destination_key)
    where state in ('pending', 'claimed');

-- The bounded retention reclaim: terminal rows through the later of their
-- original retry deadline and the occurrence's live-hint admission cutoff.
create index mcp_event_deliveries_retention_idx
    on openorc.mcp_event_deliveries (retry_deadline)
    where state in ('delivered', 'abandoned');

-- The stale-lease recovery scan: claims whose finite lease has expired.
create index mcp_event_deliveries_lease_idx
    on openorc.mcp_event_deliveries (claim_lease_expires_at)
    where state = 'claimed';

comment on table openorc.mcp_event_deliveries is
    'Transport-owned delivery bookkeeping for the MCP Events webhook delivery leaf (issue #529): one accepted occurrence per subscription generation with bounded retries, fencing and classified outcomes. It never stores payloads, secrets, tokens or raw responses and never exposes a callback URL.';
