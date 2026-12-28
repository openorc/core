# Cline SDK Bridge Agent Context

## Boundary

Thin Node/TypeScript language shim: Python adapter → local long-lived Node subprocess → JSON-RPC 2.0 stdin/stdout → official SDK/ClineCore → remote Hub. Not an independently deployed service. Qualified remote mode attaches to the persistent CLI-owned Hub. Python owns process lifecycle; restart never authorizes replacement of a Task session.

Read official SDK docs relevant to the operation first (https://docs.cline.bot/sdk/overview and linked reference). Source inspection and live probes qualify pinned-version behavior, not private API discovery. Keep supported CLI/core/SDK baseline coordinated; exact pins and qualification records own version details.

## SDK contract

- Prefer public @cline/sdk/ClineCore; do not drop to lower-level agents, private Hub protocol/config files or provider catalog clients. No @cline/llms. Keep replaceable behind the Python backend boundary.
- Own SDK lifecycle, request/reply correlation, plain JSON translation, event forwarding, exact-session reads, public Hub commands and reconstruction. Event forwarding applies the strict native event-type allowlist before serialization: only the event kinds the qualified Python consumers interpret are forwarded, and raw streaming deltas, unqualified nested agent events, and unknown kinds are dropped. Reuse admitted endpoint/auth/session identity. No workflow, formal OpenOrc validation, GitHub, authorization, durable product state or native settings/credential administration.
- Consequential public Hub commands (run.enqueue and session.resume) set retryAfterDispatch:false at the actual SDK call site; remote settings cannot override. Read-only calls keep SDK default. Where public ClineCore lacks suppression, do not add private frame handling or retries; preserve uncertainty. Client dispatch timeout/transport loss is not refusal.
- No delivery-mode invention in Hub payloads; no interactive approval/question executors or second permission system.
- Expand neutral optional reasoning effort only at native start/resume boundary: unset omits both fields, none disables thinking, other levels request thinking plus native effort. Best-effort model interpretation, no compatibility matrix or inference guarantee.
- Discovery uses public NodeHubClient providers.list/providers.models.list with ordinary defaults, no forced refresh. Project typed allowlisted facts in Node before Python; drop credentials/settings/base URLs/modelList and arbitrary native fields. Malformed/unattributable response is unavailable, not empty; no catalog/cache/readiness claims.

## Contract fixtures

- Native fixtures use actual installed SDK public declarations, not handwritten mirrors; keep typed fixtures and committed JSON export in sync via existing contract tests. Preserve the dedicated bundler-resolution typecheck island and negative type assertions; do not let broken declaration resolution silently become any.
- Opaque untyped Hub surfaces rely on pinned qualification evidence and source, not invented public types. Inspect tests/contract, tsconfig.contract.json and qualification records for exact packaging workarounds and fixture families.
- Update typed fixture first, regenerate export using npm test -- -u when intentional, update Node/Python consumers. CI typecheck/tests prove the contract. Test only bridge-owned behavior and affected seams, not Cline's SDK suite.

Read the Python adapter guide for cross-boundary changes.
