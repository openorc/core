-- Daily retention cleanup for disposable operational metadata (issue #261).
--
-- One database-owned daily pg_cron job keeps bounded operational metadata
-- from accumulating indefinitely. This is the SOLE retention mechanism for
-- the covered tables: the application-side admission-time terminal-row
-- trimming for `openorc.github_refreshes` is removed with this migration.
-- The job never introduces application housekeeping infrastructure — it is
-- a plain scheduled SQL statement over the already-durable tables.
--
-- Job registration (idempotent, establishing the intended configuration):
--
-- - `cron.schedule` with the named form upserts the schedule AND command of
--   an existing same-named job, so every application of this migration
--   installs the intended configuration. The migration owns the job name.
-- - A subsequent guard requires exactly one ACTIVE job registered under the
--   name. A silently retained inactive (dashboard-disabled) registration
--   would leave the sole retention mechanism switched off, so the migration
--   fails explicitly instead; re-enabling (or removing) the registration and
--   re-running the migration resolves it.
-- - The job runs in the pg_cron default database (Supabase: `postgres`,
--   the OpenOrc application database) as the role that registered it (the
--   migration/application role).
--
-- Retention policies applied once per day (no fixed deletion cap — a cap
-- could permanently fall behind ingestion; a daily full pass over
-- self-bounding tables is cheap):
--
-- 1. `openorc.github_webhook_deliveries`:
--    - `relevant` deliveries are deleted seven days after `processed_at`
--      (only processed relevant deliveries are ever deletable);
--    - `ignored` and `unusable` deliveries are deleted seven days after
--      `received_at`;
--    - unresolved relevant deliveries (`classification = 'relevant' AND
--      processed_at IS NULL`) are NEVER deleted regardless of age — the
--      #62 recovery sweep's subject survives until it settles;
--    - the existing all-routes settlement semantics (`processed_at` is set
--      exactly when every routed reconciliation completed or typedly
--      declined) are untouched, including the #375 per-route `resolved_at`
--      evidence.
-- 2. `openorc.github_webhook_delivery_routes`: no separate pruning — the
--    delivery→route edge is TRUE OWNERSHIP (`ON DELETE CASCADE`,
--    20260926010000), so deleting an expired delivery removes its routes.
-- 3. `openorc.github_refreshes`: terminal records (`completed`,
--    `partially_completed`, `failed`, `unknown`) are deleted when
--    `requested_at` is older than seven days — the same cutoff the removed
--    admission-time trim enforced. `accepted` and `running` records are
--    NEVER deleted merely because of age or an expired lease: expired
--    leases remain recoverable to `unknown` only through the existing
--    on-demand admission path (issue #375), which is untouched.
-- 4. `cron.job_run_details`: this job also prunes its OWN completed
--    execution records (both `succeeded` and `failed` — failed runs must
--    not accumulate) older than seven days. Active (`start`/`running`)
--    executions of this job and every other job's history are preserved.
--    The prune is exception-tolerant by design: on deployments where the
--    migration/application role is not permitted to delete from the
--    platform-managed `cron` schema, it no-ops and execution-history
--    retention falls back to the deployment/platform default. No global
--    retention setting is changed (that would prune other jobs' history),
--    no privileges are broadened beyond the documented Supabase install
--    grants below, and no second retention mechanism is introduced.
--
-- Webhook GUID deduplication history is bounded by the delivery retention:
-- a late replay of a GUID whose record was already deleted is recorded as a
-- fresh delivery and converges through the existing authoritative
-- reconciliation and idempotency safeguards. Webhook intake, dispatch,
-- recovery, and refresh semantics are unchanged.
--
-- No new indexes: every covered table is self-bounding under the daily
-- cleanup, so each daily pass scans a small, bounded relation; a supporting
-- index would serve no demonstrated access need outside the job itself
-- (the existing partial recovery index 20260927100000 serves the #62 sweep,
-- not this cleanup).
--
-- Grants: the two grants below mirror Supabase's documented pg_cron install
-- SQL for the migration/application (postgres) role only. Postgres default
-- ACLs leave the extension-owned `cron` schema closed to PUBLIC, so no
-- browser-facing role gains access and no broader schema exposure is
-- introduced.
--
-- No privileges on openorc.* change: the openorc schema lockout established
-- by the create_openorc_schema migration carries isolation with backend-only
-- runtime access, and the job itself runs as the backend registration role.

create extension if not exists pg_cron with schema pg_catalog;

grant usage on schema cron to postgres;
grant all privileges on all tables in schema cron to postgres;

select cron.schedule(
    'openorc_daily_retention_cleanup',
    '17 3 * * *',
    $cmd$
    with expired_webhook_deliveries as (
        delete from openorc.github_webhook_deliveries as d
        where (
            d.classification = 'relevant'
            and d.processed_at is not null
            and d.processed_at < now() - interval '7 days'
        )
        or (
            d.classification in ('ignored', 'unusable')
            and d.received_at < now() - interval '7 days'
        )
        returning 1
    ),
    expired_github_refreshes as (
        delete from openorc.github_refreshes as r
        where r.status in ('completed', 'partially_completed', 'failed', 'unknown')
          and r.requested_at < now() - interval '7 days'
        returning 1
    )
    select
        (select count(*) from expired_webhook_deliveries) as webhook_deliveries_deleted,
        (select count(*) from expired_github_refreshes) as github_refreshes_deleted;

    do $hist$
    begin
        delete from cron.job_run_details
        where jobid = (
            select jobid from cron.job where jobname = 'openorc_daily_retention_cleanup'
        )
        and status in ('succeeded', 'failed')
        and end_time < now() - interval '7 days';
    exception
        when insufficient_privilege or undefined_table then
            null;
    end
    $hist$;
    $cmd$
);

-- The sole-retention guard: the named registration must exist and be
-- active, or this migration fails so the missing retention is never silent.
do $guard$
begin
    if not exists (
        select 1
        from cron.job
        where jobname = 'openorc_daily_retention_cleanup'
          and active
    ) then
        raise exception
            'openorc_daily_retention_cleanup must be registered as exactly one '
            'ACTIVE cron job: an inactive or missing same-named registration '
            'would silently disable the sole retention mechanism. Re-enable or '
            'remove the existing registration and re-run the migration.';
    end if;
end
$guard$;
