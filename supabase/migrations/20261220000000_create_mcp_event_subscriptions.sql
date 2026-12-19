-- Durable MCP Events webhook subscriptions (Phase 3.5C5b, issue #544).
--
-- Establishes the grant-bound subscription lifecycle storage behind the
-- official MCP Events extension (SEP-3415 Beta, pinned snapshot
-- ``537c03d0815f422ce2b347651185164d53abbd32``) served over Core's optional
-- MCP surface:
--
--   Profile -> McpEventSubscription (Workspace-scoped, optional exact Task)
--
-- Durable properties carried by this migration:
--
-- - The subscription identity is the server-derived deterministic opaque id
--   over the pinned spec's compound subscription key: the grant-bound
--   principal (Profile, OAuth client, OAuth session, configured MCP resource
--   scope, admission-policy provenance), the exact accepted callback URL, the
--   event name, and the canonical JSON arguments. All key members are
--   immutable for the subscription's lifetime, so the primary key doubles as
--   the idempotent upsert key: the same key refreshes the row in place and
--   any different member addresses a different subscription. The id is a
--   routing handle only — never a client capability.
-- - The principal tuple is the non-secret verified identity the #525
--   admission established (the verified Profile, OAuth client UUID, and
--   OAuth session UUID). No bearer, refresh, or authorization-code material
--   has a column here; Supabase Auth stays the grant authority and every
--   service-level authorization re-proof consults it live.
-- - ``resource_scope``, ``issuer`` and ``admission_mode`` bind the row to
--   the exact deployment admission provenance: changing the configured MCP
--   resource, the issuing Auth project, or retiring the #525
--   audience-compatibility exception cannot keep a formerly inadmissible
--   grant live, and endpoint-verification evidence never crosses an issuer
--   or principal boundary.
-- - ``event_name`` is closed to the approved 11-event catalog; the catalog
--   vocabulary is owned by the transport seam and mirrored by this CHECK so
--   no unknown event name can ever persist.
-- - ``arguments`` is the canonical validated subscription filter (closed
--   per-event shape, canonical UUID renderings). Exact ownership is enforced
--   by the service against the existing Workspace/Task guards, never by the
--   filter schema.
-- - ``callback_url`` stores the exact accepted callback URL. It may contain
--   opaque receiver routing information, so it is never a logging field; the
--   row itself is the only durable home it needs.
-- - Signing secrets are client-supplied ``whsec_`` values stored encrypted in
--   Supabase Vault: ordinary rows carry only the opaque current and previous
--   purpose-specific references (``secret_reference`` /
--   ``previous_secret_reference``) and a non-secret SHA-256 fingerprint used
--   to detect a same-value refresh (no plaintext secret column, no response
--   exposure, no logging surface). Rotation keeps the immediate prior
--   reference for the bounded dual-signing grace window
--   (``previous_secret_expires_at``); the pair constraint keeps the
--   reference and its expiry coherent.
-- - ``url_verified_at`` is the persisted successful endpoint-verification
--   evidence for this row's (principal, exact URL) pair, reused across event
--   names, arguments, and refreshes within the bounded evidence window the
--   service enforces. A not-yet-verified pair never activates.
-- - ``expires_at`` is the authoritative server-clock expiry of the granted
--   finite TTL (Core grants only finite TTLs; an explicit no-expiry request
--   still receives the finite maximum). ``revision`` advances on every
--   committed mutation so the delivery consumer's immediate pre-send recheck
--   can prove currentness.
-- - No privileges are granted to browser-facing roles: the schema-level
--   lockout established by create_openorc_schema carries isolation.

create table openorc.mcp_event_subscriptions (
    id uuid primary key,
    profile_id uuid not null,
    workspace_id uuid not null,
    task_id uuid,
    oauth_client_id uuid not null,
    session_id uuid not null,
    resource_scope text not null check (resource_scope ~ '\S'),
    issuer text not null check (issuer ~ '\S'),
    admission_mode text not null check (admission_mode in ('strict', 'compatibility')),
    event_name text not null check (event_name in (
        'workspace_configuration_changed',
        'task_created',
        'task_started',
        'planning_started',
        'implementation_authorized',
        'pr_created',
        'owner_gate_created',
        'owner_gate_resolved',
        'pr_merged',
        'task_completed',
        'task_cancelled'
    )),
    arguments jsonb not null,
    callback_url text not null check (callback_url ~ '\S'),
    secret_reference text not null check (secret_reference ~ '\S'),
    previous_secret_reference text check (previous_secret_reference ~ '\S'),
    previous_secret_expires_at timestamptz,
    secret_fingerprint text not null check (secret_fingerprint ~ '\S'),
    url_verified_at timestamptz not null,
    expires_at timestamptz not null,
    revision bigint not null default 0 check (revision >= 0),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),

    constraint mcp_event_subscriptions_profile_id_fkey foreign key (profile_id)
        references openorc.profiles (id) on delete cascade,
    constraint mcp_event_subscriptions_workspace_id_fkey foreign key (workspace_id)
        references openorc.workspaces (id) on delete cascade,
    constraint mcp_event_subscriptions_task_id_workspace_id_fkey foreign key (task_id, workspace_id)
        references openorc.tasks (id, workspace_id) on delete cascade,
    constraint mcp_event_subscriptions_previous_secret_pair_check check (
        (previous_secret_reference is null) = (previous_secret_expires_at is null)
    )
);

create index mcp_event_subscriptions_profile_expiry_idx
    on openorc.mcp_event_subscriptions (profile_id, expires_at);
create index mcp_event_subscriptions_expiry_idx
    on openorc.mcp_event_subscriptions (expires_at);
create index mcp_event_subscriptions_scope_idx
    on openorc.mcp_event_subscriptions (workspace_id, event_name);
create index mcp_event_subscriptions_verification_idx
    on openorc.mcp_event_subscriptions (profile_id, callback_url);
