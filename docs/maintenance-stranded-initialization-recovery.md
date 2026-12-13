# Runbook: stranded-initialization recovery maintenance (issue #496)

This is an **offline, deployment-operator maintenance procedure** for a
single-Owner OpenOrc deployment. It accounts for a Task whose session
initialization stranded (bootstrap claimed, both role bindings `CONNECTING`,
initialization receipts admitted with no durable outcome — historically the
pre-#495 dormant-hub-client defect) so that the **existing guarded Owner
Cancel** can then resolve the Task normally. It is not an online recovery
feature and must never be run while Core is executing.

The command never cancels, never marks a binding READY, never fabricates a
result or interrupt acknowledgement, never replaces a session, and never
releases capacity. It only settles receipts that positively classify from
status-only evidence, records the truthful failure through the existing
Level 2/3 machinery, and reports everything else honestly as unresolved.

## Preconditions

- You know the exact internal Workspace UUID and Task UUID (internal
  identities only; the command never accepts native runtime IDs).
- The runtime/Hub and the database are reachable and stay untouched.
- Nothing else may act on the deployment during the window.

## Procedure

1. **Establish exclusive maintenance.** Stop and drain every Core process
   that can execute, admit, or observe on the target deployment — the API /
   control-plane process (which hosts the detached-turn observation host),
   every RQ queue worker, and any bounded local executor — using the
   deployment's own controls (systemd/containers/App Platform scaling).
   Prevent concurrent restart (stop auto-restart/deploy-on-push for the
   window). The command must never run against a live competing observer.
   Retain the existing runtime/Hub and database.

2. **Run the command** on the deployment host:

   ```sh
   .venv/bin/python scripts/recover_stranded_initialization.py \
     --workspace-id <workspace-uuid> \
     --task-id <task-uuid>
   ```

   The command re-derives every fact from durable state for that exact
   Workspace/Task and fails closed when the narrow stranded shape does not
   apply exactly: a current Task whose claimed bootstrap is still at the
   pristine stage (no stage settled, no published plan revision), both role
   bindings `CONNECTING`, and outstanding admitted initialization receipts.

   Exit code `0` means every candidate was positively accounted (settled as
   a classified initialization failure — the first failure escalates through
   the existing Level 2/3 machinery and installs the diagnostic blocking
   gate; a later role's receipt still settles even after the Task becomes
   `BLOCKED`) **and** the existing durable Cancel eligibility predicate
   freshly holds over the post-run state — the report's final
   `cancel durably offered` line states this verdict explicitly. Any nonzero
   exit means at least one receipt remains unresolved, a shape gate refused,
   or the initialization accounting is still incomplete (for example an
   outstanding receipt the candidate query excluded, or a blocking
   composition that did not form) — read the printed report, resolve the
   reported condition, and re-run if appropriate. Never improvise around a
   refusal; unresolved evidence stays unresolved by design.

3. **Restart Core** normally (restore process supervision / deploy-on-push).

4. **Invoke the existing Owner Cancel** for the Task through the normal
   Owner control. The Task is now `BLOCKED` with the diagnostic
   (block-resolution) gate; the existing cancellation accounting accepts
   the accounted stranded-initialization shape, finalizes any accounted
   work, archives the Task, ends the remaining session bindings, and
   releases capacity/mapping. If Cancel is still refused, the refusal
   message names the unaccounted family — do not force it; investigate the
   named evidence instead.

5. **Verify** the archived Task state and the released session
   mapping/capacity, then resume ordinary operation (Phase 3L live
   qualification).

## Explicitly out of scope

- No direct database repair or raw SQL workflow edits. Only application and
  persistence services act.
- No online recovery, Refresh integration, polling, watchdog, or new
  endpoint: the maintenance command runs outside the normal execution modes.
- No cost subsystem: initialization receipts in this stranded shape carry no
  positively attributed operation epoch, so no terminal cost checkpoint
  applies; the existing checkpoint-only discipline is unchanged.
