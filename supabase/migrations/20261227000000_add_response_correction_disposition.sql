-- The Level 2 one-shot corrective-response disposition (issue #580).
--
-- When a planning or review turn's attributed completion carries a formal
-- response that fails the shared formal contract (extraction, syntax,
-- family/version, or schema validation — including the ambiguous two-object
-- case), Level 2 may authorize exactly one corrective response run per
-- failure episode instead of escalating immediately. The corrective run is a
-- new asynchronous run of the same authorized Task, native session, exact
-- subject, and logical operation: it reuses the still-outstanding original
-- attempt identity (the F2 runtime-send claim or the reserved
-- ReviewIteration) and the existing detached dispatch/settlement machinery,
-- and its valid formal result settles the original logical operation
-- exactly once.
--
-- Durable properties carried by this migration:
--
-- - ``openorc.operational_failure_attempts.attempt_kind`` distinguishes the
--   established bounded safe-retry authorizations from the new one-shot
--   corrective-response authorizations in the shared attempts store. A
--   correction is never a retry candidate, never consumes the three-attempt
--   retry budget, and is authorized at most once per episode (the existing
--   episode/ordinal and source-attempt unique backstops keep a duplicate or
--   replayed report an echo or a no-op, never a second authorization).
-- - ``openorc.operational_failure_attempts.source_kind`` admits the
--   ``response_correction`` report flavor: a corrective run's own failure
--   report addresses the corrective attempt row's identity — never the
--   episode's ORIGINAL report key — so the corrected run's failure advances
--   the same episode and escalates instead of being swallowed as a duplicate
--   of the first report.
-- - ``resolved_kind``/``resolved_at`` are the corrective attempt's set-once
--   terminal outcome stamps, written together: ``refused`` (a proven
--   pre-effect refusal of the corrective dispatch), ``stale_subject`` (a
--   dispatch-time reproof that found the subject moved on — no send, no
--   block), ``uncertain_delivery`` (an uncertain admission; the turn may be
--   running and is never accounted failed), and ``failed`` (the admitted
--   corrective turn's positively attributed terminal failure). The stamps
--   are never cleared, and the startup-recovery enumeration skips resolved
--   attempts. Retry-flavored attempts never carry them.
-- - The composite identity hook lets the corrective detached-turn receipt
--   reference its exact authorizing attempt row.
-- - ``openorc.task_hub_run_receipts.response_correction_attempt_id`` durably
--   binds the corrective run's receipt companion to its exact authorizing
--   attempt. Both receipts of a correction lineage share the original
--   logical attempt id, so this explicit binding — not the shared identity —
--   is what proves which receipt belongs to the correction: settlement
--   routing and corrective failure reports prove it 1:1 in both directions,
--   and the original receipt can never corroborate a corrective failure.
--   Only the in-scope planning/review families may carry the binding.
-- No claim rows exist for the new values yet, so the extensions are purely
-- additive.
--
-- No raw prompts, responses, transcripts, or exception text are stored: the
-- corrective attempt's outcome stamps are safe classified labels only.

alter table openorc.operational_failure_attempts
    add column attempt_kind text not null default 'retry';

alter table openorc.operational_failure_attempts
    add constraint operational_failure_attempts_attempt_kind_check
    check (attempt_kind in ('retry', 'response_correction'));

alter table openorc.operational_failure_attempts
    drop constraint operational_failure_attempts_source_kind_check;

alter table openorc.operational_failure_attempts
    add constraint operational_failure_attempts_source_kind_check
    check (source_kind in ('original', 'prior_authorized', 'response_correction'));

-- The corrective attempt's set-once terminal outcome stamps. The kind and
-- its instant are written together; the delivery-consequential stamps
-- require the consumption stamp the executing seam wrote before the send.
alter table openorc.operational_failure_attempts
    add column resolved_kind text;

alter table openorc.operational_failure_attempts
    add column resolved_at timestamptz;

alter table openorc.operational_failure_attempts
    add constraint operational_failure_attempts_resolved_kind_check
    check (resolved_kind in
        ('refused', 'stale_subject', 'uncertain_delivery', 'failed'));

alter table openorc.operational_failure_attempts
    add constraint operational_failure_attempts_resolution_coherence_check
    check (
        (resolved_kind is null) = (resolved_at is null)
        and (
            attempt_kind = 'response_correction'
            or (resolved_kind is null and resolved_at is null)
        )
        and (
            resolved_kind not in ('uncertain_delivery', 'failed')
            or consumed_at is not null
        )
    );

-- The composite identity hook the corrective receipt's binding references
-- (the same additive identity-key pattern the executions hook uses).
alter table openorc.operational_failure_attempts
    add constraint operational_failure_attempts_id_task_id_workspace_id_uniq
    unique (id, task_id, workspace_id);

-- The corrective detached-turn receipt's exact authorizing attempt binding.
alter table openorc.task_hub_run_receipts
    add column response_correction_attempt_id uuid;

alter table openorc.task_hub_run_receipts
    add constraint task_hub_run_receipts_response_correction_attempt_fkey
    foreign key (response_correction_attempt_id, task_id, workspace_id)
    references openorc.operational_failure_attempts (id, task_id, workspace_id);

alter table openorc.task_hub_run_receipts
    add constraint task_hub_run_receipts_response_correction_scope_check
    check (
        response_correction_attempt_id is null
        or operation in
            ('initial_plan_dispatch', 'planning_revise_dispatch', 'reviewer_review')
    );

-- The bounded startup-recovery enumeration's corrective candidates: the
-- same partial-index discipline as the outstanding-retry lookup.
create index operational_failure_attempts_outstanding_correction_idx
    on openorc.operational_failure_attempts (task_id)
    where attempt_kind = 'response_correction'
      and consumed_at is null
      and resolved_at is null;
