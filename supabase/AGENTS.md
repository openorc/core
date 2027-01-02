# Supabase Agent Context

## Boundary and migration discipline

Core owns product schema, migrations and supported Auth/Vault integration, not concrete production project operations. Deployment operator applies the reviewed release chain; development tooling is non-production only.

- Author append-only forward migrations in supabase/migrations/ before deployment. Never edit merged migrations, assume an empty deployed database, or make ad hoc production DDL via MCP/SQL consoles. Explicitly authorized emergency repair must be reconciled to tracked history.
- Use the repository migration helper (`scripts/supabase-apply-migrations.sh --help`) with the exact CLI pin in `supabase/cli-version`. Developer/persistence provisioning is isolated ephemeral local infrastructure; agents do not manually run devserver.sh or --testdb. Production procedures: docs/self-hosting.md.
- Preserve existing data and history; no blind replay, destructive rollback or undocumented schema changes. No hardcoded generated environment/project IDs. Explicit least-privilege grants; align migrations with persistence/domain and affected tests.
- Product data in openorc; no browser application-data access through Supabase Data API. Workspace scoping and constraints do not replace service authorization.

## Ownership, deletion and Auth

- Classify each FK: CASCADE only true-owned children; NO ACTION DEFERRABLE INITIALLY DEFERRED for scope consistency, cross-references and upward current pointers as appropriate. Keep explicit reviewed deletion actions; tests/test_deletion_migration.py verifies convention.
- Sole sanctioned managed-schema identity exception: openorc.profiles.id → auth.users.id ON DELETE CASCADE. Direct hard Auth-user deletion removes owned graph; Supabase owns Auth/OAuth/session cleanup. Application deletion performs required credential cleanup and exact-attempt reconciliation first, then hard delete; soft delete retains Auth row and does not cascade.
- Never delete GitHub/runtime artifacts or runtime-owned credentials through OpenOrc deletion.

## Vault and privileges

- Supabase Vault is the concrete encrypted store for OpenOrc-owned control-endpoint and GitHub refresh secrets; ordinary rows carry opaque references only. Shared exact-ID primitive in persistence/vault_exact_id.py, no browse/search or raw secret columns.
- Deny PUBLIC, anon and authenticated privileges on Vault schema, secrets/decrypted views and secret functions; keep Vault outside exposed Data API schemas (operator configuration). Accept platform-managed Postgres service_role privileges without broadening grants. Backend direct Postgres is the application Vault path; no service-role Data API or secret API key access to Vault.
- Real-Postgres integration verifies browser-role denial and backend access. Preview deployment alone is not proof; platform-managed service_role privilege is not the application's grant contract.

## Durable schema safeguards

- Preserve stable scoped external identities, canonical current-object pointers, unique current Tasks, immutable historical evidence and exact-subject composite FKs. Requirements fingerprint freezes on Start and changes only through exact Owner-authorized Ignore; hierarchy is descriptive, explicit dependencies supply blocking observation.
- Preserve one current Profile GitHub authorization with opaque reference/generation; webhook GUID dedupe separately from scoped fan-out; canonical adapter-owned role JSON with no SQL provider policy. Protected/retired Connection constraints and permanent retirement semantics must remain intact.
- Preserve one-shot effect claims, retry episode/attempt uniqueness, exact consumption and forward-only receipt/intents; no duplicate authority ledger.
- Current BLOCKED requires exact unresolved block and current pending exceptional gate, enforced by deferred commit-time constraints plus unique unresolved-block backstop. Set-once terminalization commitment is narrow pending-gate exemption; preserve legitimate historical pending gates and legacy vocabulary without installing obsolete gates.
- Terminalization commitment and cleanup claim/settlement evidence are coherent set-once facts, not new primary statuses. Only Reviewer-settled REVIEW_RESOLUTION may use SETTLED; retain distinct Owner provenance.
- Consult tracked migrations and constraint tests for exact CHECKs, FK keys, trigger definitions and migration compatibility. Do not copy their inventories into this guide.

Read persistence/domain/services and API guides for affected boundaries. Browser application data goes through the OpenOrc API, not Supabase's Data API. Real-Postgres behavior is verified in the required persistence CI job; preserve representative constraint, privilege and atomicity coverage.
