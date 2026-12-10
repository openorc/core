-- Connection retirement (issue #486): one permanent decommissioning fact on
-- every Workspace Connection. `retired` records that the trusted server-side
-- configuration authority has finished its external cleanup for this
-- Connection and releases its protection against aggregate deletion; the row
-- keeps its UUID, Workspace scope, protection flag, and historical
-- role/session references. The default FALSE is pure additive: every existing
-- row and every ordinary creation stays non-retired, and no state such as
-- disabled, disconnected, uninitialized, unreachable, or permission-revoked
-- ever implies retirement. Only the trusted retirement operation writes the
-- column (false -> true); no later statement here or in application SQL
-- reverses it. The invariant constraint makes a retired row permanently
-- protected, disabled, and credential-free: any later write that would
-- re-enable it or install a credential is unrepresentable.
alter table openorc.connections
    add column retired boolean not null default false;

alter table openorc.connections
    add constraint connections_retired_invariants check (
        retired = false
        or (
            owner_editable = false
            and enabled = false
            and auth_reference is null
        )
    );