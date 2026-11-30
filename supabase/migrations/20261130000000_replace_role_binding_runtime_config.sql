-- OpenOrc WorkflowRoleBinding adapter-specific runtime configuration (issue #433).
--
-- Replaces the universal configured_provider/configured_model pair columns
-- (issue #162) with one nullable, adapter-owned runtime_config JSONB column.
-- Cline is the sole v1 adapter: its provider/model selection is adapter-
-- specific configuration, not a required concept for other runtimes, so the
-- pair columns are retired in favor of the nested Cline shape
-- {"cline": {"provider": ..., "model": ...}} that the concrete adapter's
-- authoritative typed schema (openorc.adapters.cline.runtime_config) owns.
--
-- - runtime_config — NULL is the valid unconfigured state; a non-NULL value
--   is the adapter-specific nested configuration object. No SQL field rules
--   are duplicated here: concrete configuration field validation belongs to
--   the adapter-owned schema, and no provider/model pair completeness or
--   nonblank check constraints remain. Retain existing relational integrity;
--   no invented defaults.
-- - Backfill: every existing complete provider/model pair is backfilled into
--   the nested Cline shape in this same forward migration; unconfigured rows
--   (both pair members NULL) remain SQL NULL. The database is empty and the
--   product is pre-release: no staged rollout, dual read/write, or
--   transitional authority.
--
-- Live Workspace configuration semantics are unchanged: editing these values
-- is an ordinary Workspace configuration mutation that never mutates an
-- already-resident runtime incarnation and never rewrites an existing
-- TaskAgentSession, its admitted Connection boundary, or its historical
-- effective configuration snapshot.
--
-- No privileges are given here: the openorc schema lockout established by
-- the create_openorc_schema migration carries isolation, and runtime access
-- is backend-only.

alter table openorc.workflow_role_bindings
    add column runtime_config jsonb;

update openorc.workflow_role_bindings
    set runtime_config = jsonb_build_object(
        'cline',
        jsonb_build_object('provider', configured_provider, 'model', configured_model)
    )
    where configured_provider is not null and configured_model is not null;

alter table openorc.workflow_role_bindings
    drop constraint workflow_role_bindings_provider_model_pair_check,
    drop constraint workflow_role_bindings_provider_nonblank_check,
    drop constraint workflow_role_bindings_model_nonblank_check;

alter table openorc.workflow_role_bindings
    drop column configured_provider,
    drop column configured_model;
