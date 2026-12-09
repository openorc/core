-- Connection configuration authority (issue #483): one runtime-neutral
-- write-protection fact on every Workspace Connection. `owner_editable`
-- records whether ordinary Owner configuration may mutate the Connection:
-- the default TRUE preserves the established bring-your-own behavior for
-- every existing row and every ordinary creation, while trusted server-side
-- deployment provisioning may create wholly operator-configured Connections
-- with the protection set. The property is independent of adapter type,
-- eligibility, reachability, and credentials, and it is never a public write
-- target: only trusted backend configuration code may create a protected
-- Connection, and no later statement here or in application SQL rewrites the
-- column on existing rows.
alter table openorc.connections
    add column owner_editable boolean not null default true;
