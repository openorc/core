-- Durable MCP Events webhook delivery foundations (Phase 3.5C6, issue #529).
--
-- Additive columns on the grant-bound subscription rows (issue #544) for the
-- delivery leaf's live-handoff and bookkeeping semantics:
--
-- - ``activation_generation`` is the internal, non-reusable activation
--   generation of one subscription generation. It exists so the delivery
--   bookkeeping (the subsequent migration's table) can bind accepted
--   occurrences to the exact key generation they were accepted under: a
--   refresh or rotation of a still-live key retains its generation, while a
--   newly created key or the reactivation of an expired key receives a fresh
--   generation that old delivery rows can never attach to. The column is
--   internal delivery plumbing only — it is not part of the compound
--   subscription key, never changes the externally visible deterministic id,
--   and never appears in any protocol response.
-- - ``activation_instant`` is the server-clock instant the current
--   generation became live: together with a committed fact's stored
--   occurrence time it forms the conservative start-from-now cutoff the
--   delivery leaf applies to live hints. LISTEN/NOTIFY is live-only best
--   effort, never a durable queue, so pre-activation hints are discarded
--   rather than reconstructed.
--
-- Initialization is deliberately conservative: existing rows receive a
-- fresh generation per row (the column default) with the activation instant
-- set to the migration instant. Those generations had no delivery
-- bookkeeping, so no committed occurrence predating this migration may be
-- attributed to them; each future mutation of a live key keeps its
-- generation and reactivations get a fresh one, decided at the authoritative
-- mutation from current server time.

alter table openorc.mcp_event_subscriptions
    add column activation_generation uuid not null default gen_random_uuid(),
    add column activation_instant timestamptz not null default now();

comment on column openorc.mcp_event_subscriptions.activation_generation is
    'Internal non-reusable delivery generation bound to the current key lifetime; a live-key refresh retains it and a new key or reactivated expired key receives a fresh one. Not part of the compound subscription key and never protocol-visible.';
comment on column openorc.mcp_event_subscriptions.activation_instant is
    'Server-clock instant the current activation generation became live; the conservative start-from-now cutoff for live delivery hints (issue #529).';
