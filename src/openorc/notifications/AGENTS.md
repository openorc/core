# Notifications Agent Context

Own internal PostgreSQL LISTEN/NOTIFY contract, dedicated serving-process listener and bounded local delivery. Not SQL publication ownership, public SSE/DTOs, workflow or authorization.

## Contract and listener

- One fixed channel and strict identifier-only typed envelopes; contract.py owns exact kinds, keys, canonical UUIDs, resource vocabulary and encoding. Reject unknown/malformed shapes with safe shape-only errors. No rows/content/credentials/URLs; hints are not authority.
- One dedicated autocommit session-capable psycopg LISTEN connection per serving process, separate from pool, exclusively owned by reader thread. API lifespan starts it in actual process, never import/factory/fork/per-client. Stop last after drain. Known transaction-pooler endpoint refused; explicit DSN must match database name, not proof of deployment identity. Operator ensures same database; no introspection/discovery. DSN secret.
- Readiness only after live LISTEN. Loss/overflow/reconnect invalidates generation and coalesces typed loss signals; clear readiness on loss/stop. Deliver current generation only, readiness must still hold; monotone loss delivered. Consumers recheck generation at use; no lock across callbacks.
- Fixed bounded handoff queue, nonblocking reader, O(1) control state, bounded read/connect/reconnect/join. No per-generation backlog, knobs, replay/cursor/sequence/ledger. Terminal shutdown irreversible, late connection cannot restore readiness.
- Consumers nonblocking and own resynchronization. No browser queues here. Consumer failure contained, never rolls back commit or triggers workflow triage.

## SQL publication seam

Tracked migrations own trigger definitions and table-to-resource coverage map. Publish only identifier hints from committed changes, no business writes/state inference/audit creation/external I/O. Keep byte-identical contract encoding in shared SQL helpers, row-change suppression and OLD identity for deletion. Preserve conservative dependent Workspace invalidation, scoped Profile fan-out, Task/issue/queue/cost coverage. WorkflowEvent writer remains sole audit writer; INSERT trigger publishes hint only. PostgreSQL outer commit controls visibility; rollback suppresses, identical payloads coalesce. No replay or delivery guarantee.

Read API and persistence guides for lifespan and connection boundaries; inspect migration coverage and tests before changing publication.
