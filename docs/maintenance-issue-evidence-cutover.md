# Maintenance — Task-owned issue evidence cutover and rollback (issue #610)

Audience: the Owner operating a self-hosted Core deployment. This runbook
documents the rollout contract for the #610 cutover (Task-owned current
issue evidence replacing the durable GitHub issue mirror). Executing the
rollout, taking the backup, and qualifying the release are Owner
responsibilities; agents never run a live migration.

## Before backfill/cutover: required quiescence

The #610 migration is additive and backfilled only, but the backfill copies
legacy source facts that old instances can still change while it runs. Before
applying the migration:

1. Stop every old Core instance — API processes, queue workers, and the
   dedicated LISTEN connection. No old instance may admit work, queue
   candidates, process GitHub webhooks, or run a refresh/recovery sweep while
   the legacy source facts are copied or after the new path takes over.
2. Confirm nothing outstanding remains that could mutate legacy issue source
   facts: no queued Start commands, no in-flight webhook dispatch retries, no
   scheduled reconciliation sweeps.
3. Keep old instances off the old path after takeover: do not run a pre-#610
   build against the migrated database. The old build reads and writes the
   now-inert mirror tables and will not see (and may corrupt the semantics
   of) Task-owned evidence.

## Prerequisites

- A verified restorable backup taken immediately before the migration is
  applied. Verify the restore procedure, not just the backup's existence.
- The exact Core release pin applied together with Cloud's coordinated
  adoption of the revised addressing (Cloud leaf #248): the new API is
  consumed by the Cloud release, not by parallel versioned compatibility
  routes.
- The migration chain remains append-only: apply the #610 migration through
  the existing Core migration mechanism; never modify applied migrations.

## Rollback window

- Application-only rollback to the pre-#610 build is safe ONLY before the
  new path accepts any write. The legacy mirror tables are retained, so a
  rollback before any new-path write still finds the legacy state intact.
- After the new path accepts any write — a Task's evidence creation at
  intake, a guarded authoritative observation update, or a new Task
  admission for an issue the mirror never received — an application-only
  rollback is NOT safe: the old path cannot reconstruct facts it never
  stored. Rollback after new-path writes requires restore-from-backup
  semantics or a forward fix; decide and document this per incident.
- The retained legacy tables do NOT make the rollback safe by themselves;
  they only preserve the pre-cutover state.

## After qualification

The physical deletion of the retired mirror tables, constraints, and unused
SQL artifacts is an append-only forward Core migration (issue #613,
`20270101000000_drop_obsolete_issue_mirror_storage.sql`), applied through the
existing Core migration mechanism only after a qualified #610 release. The
rollout itself never drops anything, and no destructive mirror cleanup
belongs to Cloud. Once the #613 migration is applied, a build older than the
#613 release must never run against the migrated database — the same
deployment precondition this runbook already establishes for pre-#610
builds.
