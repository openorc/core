-- The terminalization-commitment exemption for the BLOCKED Task gate
-- invariant (issue #491, forward corrective migration).
--
-- Defect observed on deployed Core v0.3.3: cancelling a safely inactive
-- BLOCKED Task at its current BLOCK_RESOLUTION gate failed at COMMIT with
--
--   blocked-task gate invariant: current blocked task ... has no current
--   OwnerGate pointer
--
-- raised by ``openorc.assert_blocked_task_gate_invariant``.
--
-- The F7c invariant (issue #282, widened by the F8 gate-type migration)
-- predates the #317 two-stage terminalization contract. Under that
-- contract, every terminal authority — including the unified Owner Cancel
-- command on a BLOCKED Task (issue #278) — commits its decision
-- composition MINUS the inline archival: the exact current exceptional
-- gate resolves CANCELLED (which clears the Task's current-gate pointer),
-- open ReviewLoops close, accounted Executions finalize, and the set-once
-- exact-Task terminalization commitment
-- (``terminalization_outcome``/``terminalization_origin``/
-- ``terminalization_established_at``, migration 20261112000000) commits
-- atomically — while the Task deliberately retains its nonterminal
-- ``blocked`` primary status and stays unarchived until the shared
-- terminal finalizer's mandatory archival. At the decision transaction's
-- COMMIT, the deferred constraint triggers therefore observe a current
-- BLOCKED Task with no current gate pointer and reject the legitimate
-- committed intermediate state: the whole cancellation rolls back, the
-- Task stays blocked, and both role sessions stay READY retaining
-- capacity.
--
-- Correction: re-declare the shared committed-state assertion with one
-- narrowly scoped exemption — a current BLOCKED Task whose durable
-- terminalization commitment is present is exempt from the pending-
-- exceptional-gate requirement. The commitment is set-once, never
-- cleared, and written only by the terminal authorities atomically with
-- their decision, so the exception is tied exclusively to the legitimate
-- durable terminalization commitment: no gate-less ordinary BLOCKED Task
-- becomes representable, the universal at-most-one-unresolved-TaskBlock
-- backstop stays unconditional, and every other check (the five-type
-- pending-exceptional-gate vocabulary and the sole-block binding) is
-- unchanged for Tasks without a commitment. The trusted closed-unmerged
-- cancellation path retains its pending gate as untouched history, which
-- satisfies the unchanged checks as before. The finalizer's archival
-- stamps ``archived_at``, which has always exempted the archived Task.
--
-- Deferral makes the correction sound without reordering any composition:
-- all three constraint triggers evaluate at COMMIT, after the terminal
-- authority has written the commitment inside the same transaction.
--
-- Append-only forward correction: no applied migration is rewritten, no
-- data conversion is performed, and no trigger, index, or privilege
-- statement appears here. ``create or replace`` preserves the existing
-- revocations and the constraint triggers, which invoke this function by
-- name.

create or replace function openorc.assert_blocked_task_gate_invariant (p_task_id uuid)
returns void
language plpgsql
as $assert$
declare
    v_status text;
    v_archived_at timestamptz;
    v_current_gate uuid;
    v_terminalization_outcome text;
    v_gate_type text;
    v_gate_status text;
    v_gate_block uuid;
    v_unresolved_count integer;
    v_sole_block uuid;
begin
    select status, archived_at, current_owner_gate_id, terminalization_outcome
      into v_status, v_archived_at, v_current_gate, v_terminalization_outcome
      from openorc.tasks
     where id = p_task_id;

    if not found then
        return;
    end if;

    -- ``array_agg`` carries the sole unresolved block identity: min/max on
    -- UUID values is not available on the released PostgreSQL versions
    -- Supabase runs, and the deterministic (created_at, id) order keeps the
    -- retrieval exact when exactly one row exists.
    select count(*), (array_agg(id order by created_at, id))[1]
      into v_unresolved_count, v_sole_block
      from openorc.task_blocks
     where task_id = p_task_id
       and resolved_at is null;

    if v_unresolved_count > 1 then
        raise exception
            'blocked-task gate invariant: task % has % unresolved task blocks; '
            'at most one is permitted',
            p_task_id, v_unresolved_count;
    end if;

    -- Only a CURRENT BLOCKED Task is constrained further; archived and
    -- non-blocked Tasks leave their gate history untouched.
    if v_archived_at is not null or v_status <> 'blocked' then
        return;
    end if;

    -- The terminalization-commitment exemption (issue #491): a current
    -- BLOCKED Task carrying the committed #317 terminalization is in the
    -- legitimate two-stage intermediate state — its exact current
    -- exceptional gate has already resolved CANCELLED and the current-gate
    -- pointer has cleared, while the nonterminal primary status is
    -- retained until the shared finalizer's mandatory archival. The
    -- set-once commitment is the only authority that produces this state,
    -- so the pending-exceptional-gate requirement is waived exactly and
    -- only for it; the backstop above and every check below remain in
    -- force for Tasks without the commitment.
    if v_terminalization_outcome is not null then
        return;
    end if;

    if v_current_gate is null then
        raise exception
            'blocked-task gate invariant: current blocked task % has no current OwnerGate pointer',
            p_task_id;
    end if;

    select gate_type, status, task_block_id
      into v_gate_type, v_gate_status, v_gate_block
      from openorc.owner_gates
     where id = v_current_gate;

    if not found then
        raise exception
            'blocked-task gate invariant: current blocked task % points at missing gate %',
            p_task_id, v_current_gate;
    end if;

    if v_gate_status is distinct from 'pending'
       or v_gate_type not in
           ('block_resolution', 'github_issue_change', 'github_state_mismatch',
            'cost_limit', 'owner_abort')
    then
        raise exception
            'blocked-task gate invariant: current blocked task % points at gate % of type % '
            'with status %, which is not a pending exceptional gate',
            p_task_id, v_current_gate, v_gate_type, v_gate_status;
    end if;

    if v_gate_block is null
       or v_unresolved_count is distinct from 1
       or v_gate_block is distinct from v_sole_block
    then
        raise exception
            'blocked-task gate invariant: current blocked task % points at exceptional gate % '
            'not bound to its sole unresolved task block',
            p_task_id, v_current_gate;
    end if;
end;
$assert$;
