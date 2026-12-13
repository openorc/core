-- The truthful terminal-failure claim accounting (issue #502).
--
-- A detached initial-PLAN, planning-REVISE, or PR_COMPOSE dispatch whose
-- admitted turn ends in a positively attributed terminal failure settles
-- the exact original send claim truthfully as terminal failed (issue
-- #502). ``known_failed`` is that third terminal form beside ``settled``
-- (a validated formal result completed the operation) and
-- ``known_nondelivery`` (an error positively proven to precede any
-- effect): the admitted turn's observed run failure or malformed-result
-- protocol failure is post-effect evidence, so reusing either existing
-- form would misstate what happened to the claimed send. The new value is
-- written exactly once by the same conditional claimed→terminal writers
-- as the other terminal forms and never reopens a claimed claim.
--
-- Extends the ``task_runtime_send_claims`` ``status`` CHECK with exactly
-- one demonstrated new value, ``known_failed``, mirroring the new
-- ``TaskRuntimeSendClaimStatus.KNOWN_FAILED`` member in
-- ``openorc.domain.send_claims``, and widens the terminal-coherence CHECK
-- so a terminal status and its settlement stamp stay written together.
-- No claim rows exist for the new value yet, so the extension is purely
-- additive: no data migration, no deletes, no backfill.
--
-- The replaced CHECKs are the original migration's inline column CHECK on
-- ``status`` (the deterministic auto-generated name
-- ``task_runtime_send_claims_status_check``) and its second unnamed
-- table-level CHECK (the deterministic auto-generated name
-- ``task_runtime_send_claims_check1``); no later migration renamed either
-- and no dynamic catalog discovery or substring constraint matching is
-- used.
--
-- No privileges are changed here: the openorc schema lockout established
-- by create_openorc_schema carries isolation, and runtime access is
-- backend-only.

alter table openorc.task_runtime_send_claims
    drop constraint task_runtime_send_claims_status_check;
alter table openorc.task_runtime_send_claims
    add constraint task_runtime_send_claims_status_check check (status in (
        'claimed', 'settled', 'known_nondelivery', 'known_failed'
    ));

alter table openorc.task_runtime_send_claims
    drop constraint task_runtime_send_claims_check1;
alter table openorc.task_runtime_send_claims
    add constraint task_runtime_send_claims_check1 check (
        (status in ('settled', 'known_nondelivery', 'known_failed')) = (settled_at is not null)
    );
