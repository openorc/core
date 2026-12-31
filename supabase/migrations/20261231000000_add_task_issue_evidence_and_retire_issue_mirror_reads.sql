-- Task-owned current issue evidence and the inert legacy issue mirror
-- cutover (issue #610).
--
-- GitHub owns the backlog; OpenOrc owns Tasks. This migration is additive and
-- backfilled only: the legacy `openorc.github_issues` projection and the
-- relationship mirror tables remain physically present but become inert —
-- no active code path, trigger, or publication reads or writes them after
-- this cutover. Physical deletion belongs to issue #613.
--
-- 1. `openorc.task_issue_evidence` — one row per Task (one-to-one owned
--    child of the Task aggregate, keyed by exact Task and Workspace/
--    Repository scope) carrying exactly the Task's stable issue identity and
--    the LAST OBSERVED issue facts: title, native HTML link, open/closed
--    state, the computed latest requirements fingerprint, and truthful
--    provider/observation provenance. Missing facts stay NULL — never
--    fabricated. The Owner-accepted `tasks.source_requirements_fingerprint`
--    keeps its separate meaning (NULL until successful Start; only Start and
--    safe exact Ignore capture/change it).
-- 2. Forward backfill from the exact matching retained scoped mirror rows
--    for ALL existing Tasks (current and archived attempts), WITHOUT live
--    provider reads. For previously archived attempts the shared mirror row
--    may have changed since archival, so such backfilled evidence is labeled
--    `legacy_retained_observation` — a retained observation, never a verified
--    as-of-archive observation. Recorded source instants are preserved
--    verbatim; no historical instant is invented.
-- 3. `openorc.github_webhook_delivery_routes.settlement_outcome` — the
--    reconciled/declined classification recorded atomically with
--    `resolved_at` (the timestamp alone cannot distinguish a reconciliation
--    from a typed decline). The dispatcher records it with the same update.
-- 4. Notification rework: `notify_task_changed` no longer selects a mirror
--    UUID from `openorc.github_issues`; the issue hint is replaced by the
--    repository-scope invalidation hint consumers compose from. The mirror
--    triggers and their functions are removed. A new trigger on the delivery
--    route settlement publishes the repository-scope hint for a RECONCILED
--    issue-state route whose delivery's stable installation/repository IDs
--    still bind to the current authorized Workspace/Repository — never for a
--    decline, a stale route, or a changed binding.

create table openorc.task_issue_evidence (
    task_id uuid primary key,
    workspace_id uuid not null,
    repository_id uuid not null,
    github_issue_id bigint not null check (github_issue_id > 0),
    issue_number bigint not null check (issue_number > 0),
    title text not null check (title ~ '\S'),
    html_url text,
    state text not null check (state in ('open', 'closed')),
    latest_requirements_fingerprint text
        check (latest_requirements_fingerprint ~ '^[0-9a-f]{64}$'),
    provenance text not null check (provenance in ('observed', 'legacy_retained_observation')),
    observed_at timestamptz,
    provider_updated_at timestamptz,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),

    foreign key (task_id) references openorc.tasks (id) on delete cascade,
    foreign key (repository_id, workspace_id)
        references openorc.repositories (id, workspace_id) on delete cascade
);

create index task_issue_evidence_repository_issue_idx
    on openorc.task_issue_evidence (repository_id, github_issue_id);

-- Forward representation migration: copy each Task's retained observation
-- from its exact matching scoped mirror row. No provider read; no historic
-- fact is recalculated. Archived attempts take the legacy-retained label
-- because the shared mirror row may have changed since their archival; the
-- recorded provider instant (if any) is copied verbatim.
insert into openorc.task_issue_evidence (
    task_id,
    workspace_id,
    repository_id,
    github_issue_id,
    issue_number,
    title,
    html_url,
    state,
    latest_requirements_fingerprint,
    provenance,
    observed_at,
    provider_updated_at
)
select
    t.id,
    t.workspace_id,
    t.repository_id,
    t.github_issue_id,
    t.github_issue_number,
    gi.title,
    gi.html_url,
    gi.state,
    gi.requirements_fingerprint,
    case when t.archived_at is null then 'observed' else 'legacy_retained_observation' end,
    gi.updated_at,
    gi.provider_updated_at
from openorc.tasks t
    join openorc.github_issues gi
        on gi.repository_id = t.repository_id
        and gi.github_issue_id = t.github_issue_id;

-- The route-settlement outcome: recorded atomically with `resolved_at` by the
-- dispatcher's single idempotent update. Null while unresolved.
alter table openorc.github_webhook_delivery_routes
    add column settlement_outcome text
        check (settlement_outcome is null or settlement_outcome in ('reconciled', 'declined'));

-- Reworked Task notification: the task hint always, the workspace hint when
-- queue membership changes, and the repository-scope hint covering the
-- affected issue intake scope. No mirror table is read, and no issue UUID is
-- published (the mirror identity is retired; consumers compose from the
-- repository scope).
create or replace function openorc.notify_task_changed () returns trigger
language plpgsql
as $notifier$
declare
    v_workspace_id uuid;
    v_task_id uuid;
    v_repository_id uuid;
    v_entry_queued_at timestamptz;
    v_exit_queued_at timestamptz;
begin
    if tg_op = 'UPDATE' then
        if old is not distinct from new then
            return null;
        end if;
    end if;
    if tg_op = 'DELETE' then
        v_workspace_id := old.workspace_id;
        v_task_id := old.id;
        v_repository_id := old.repository_id;
        v_entry_queued_at := old.queued_at;
        v_exit_queued_at := null;
    else
        v_workspace_id := new.workspace_id;
        v_task_id := new.id;
        v_repository_id := new.repository_id;
        v_exit_queued_at := new.queued_at;
        if tg_op = 'INSERT' then
            v_entry_queued_at := null;
        else
            v_entry_queued_at := old.queued_at;
        end if;
    end if;
    perform openorc.notify_data_changed(v_workspace_id, 'task', v_task_id);
    if v_entry_queued_at is distinct from v_exit_queued_at then
        perform openorc.notify_data_changed(v_workspace_id, 'workspace', v_workspace_id);
    end if;
    perform openorc.notify_data_changed(v_workspace_id, 'repository', v_repository_id);
    return null;
end;
$notifier$;

-- The Task-less repository-scope invalidation publisher (issue #610): a
-- settled route on an issue-state delivery publishes the repository hint for
-- the EXACT route that completed, only when the settlement outcome is a
-- reconciliation (a decline never publishes), and only while the delivery's
-- stable installation/repository IDs still bind to the current authorized
-- Workspace/Repository at settlement time. A stale or retargeted route
-- publishes nothing; declined-route accounting is untouched.
create function openorc.notify_issue_state_route_settled () returns trigger
language plpgsql
as $notifier$
declare
    v_delivery openorc.github_webhook_deliveries%rowtype;
begin
    if tg_op <> 'UPDATE' or old.resolved_at is not null then
        return null;
    end if;
    if new.settlement_outcome is distinct from 'reconciled' then
        return null;
    end if;
    select * into v_delivery from openorc.github_webhook_deliveries
        where id = new.delivery_id;
    if v_delivery.routing_target is distinct from 'issue_state' then
        return null;
    end if;
    if not exists (
        select 1
        from openorc.repositories r
            join openorc.github_installations gi
                on gi.id = r.github_installation_id
                and gi.workspace_id = r.workspace_id
        where r.id = new.repository_id
          and r.workspace_id = new.workspace_id
          and r.github_repository_id = v_delivery.github_repository_id
          and gi.github_installation_id = v_delivery.github_installation_id
    ) then
        return null;
    end if;
    perform openorc.notify_data_changed(new.workspace_id, 'repository', new.repository_id);
    return null;
end;
$notifier$;

create trigger notify_github_delivery_route_settled
    after update on openorc.github_webhook_delivery_routes
    for each row execute function openorc.notify_issue_state_route_settled ();

-- Retire the mirror-driven publications: their triggers (and functions) are
-- removed while the legacy tables themselves stay physically present and
-- inert until issue #613 drops them. The relation triggers may not exist in
-- every historical chain shape, so each drop is conditional in effect via
-- the IF EXISTS guard.
drop trigger if exists notify_github_issues_changed on openorc.github_issues;
drop function if exists openorc.notify_github_issue_changed ();
drop trigger if exists notify_github_issue_hierarchy_changed on openorc.github_issue_hierarchy;
drop trigger if exists notify_github_issue_dependencies_changed on openorc.github_issue_dependencies;
drop trigger if exists notify_github_issue_sub_issues_changed on openorc.github_issue_sub_issues;
drop function if exists openorc.notify_github_issue_relation_changed ();

-- The evidence row's scope and identity are DERIVED from the parent Task
-- (issue #610 review): a row can never reference a Task in one scope while
-- recording a different valid scope or issue identity. The duplicated
-- columns are filled from the parent row on every write; a missing parent
-- fails the write.
create function openorc.bind_task_issue_evidence_to_task () returns trigger
language plpgsql
as $binder$
declare
    v_parent openorc.tasks%rowtype;
begin
    select * into v_parent from openorc.tasks where id = new.task_id;
    if v_parent.id is null then
        raise exception 'task_issue_evidence requires an existing parent task';
    end if;
    new.workspace_id := v_parent.workspace_id;
    new.repository_id := v_parent.repository_id;
    new.github_issue_id := v_parent.github_issue_id;
    new.issue_number := v_parent.github_issue_number;
    return new;
end;
$binder$;

-- The binder fires on EVERY insert or update (not merely an update of
-- task_id): a scope- or identity-only UPDATE cannot bypass the derivation,
-- so the duplicated columns can never disagree with the parent Task — the
-- independent foreign keys alone would still permit a mismatched but valid
-- scope. The task_id itself is the primary key and never rewritten; the
-- trigger re-derives the child facts from the immutable parent on every
-- write path.
create trigger bind_task_issue_evidence_to_task
    before insert or update on openorc.task_issue_evidence
    for each row execute function openorc.bind_task_issue_evidence_to_task ();

-- Writes to Task-owned evidence emit the appropriate Task hint: the
-- evidence is part of the Task aggregate, and consumers compose the issue
-- intake scope from the repository hint the task publication carries.
create function openorc.notify_task_issue_evidence_changed () returns trigger
language plpgsql
as $notifier$
declare
    v_workspace_id uuid;
    v_task_id uuid;
begin
    if tg_op = 'UPDATE' then
        -- A genuine unchanged UPDATE is suppressed whole-row (the same
        -- no-op semantics the task aggregate publication uses).
        if old is not distinct from new then
            return null;
        end if;
    end if;
    if tg_op = 'DELETE' then
        v_workspace_id := old.workspace_id;
        v_task_id := old.task_id;
    else
        v_workspace_id := new.workspace_id;
        v_task_id := new.task_id;
    end if;
    perform openorc.notify_data_changed(v_workspace_id, 'task', v_task_id);
    return null;
end;
$notifier$;

create trigger notify_task_issue_evidence_changed
    after insert or update or delete on openorc.task_issue_evidence
    for each row execute function openorc.notify_task_issue_evidence_changed ();
