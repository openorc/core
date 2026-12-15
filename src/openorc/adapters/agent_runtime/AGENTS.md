# Agent Runtime Adapter Contract Agent Context

Own runtime-neutral Python session contract, normalized results/errors and shared formal-validation funnel. No runtime client or mechanics. Imports limited to standard library, protocol and narrow WorkflowRole vocabulary.

- Universal operations are create_session, send and realize_control only. Do not add universal close/status polling, native modes/actions, approvals, telemetry, filesystem/Git or provider-selection APIs.
- Optional capabilities live beside the universal interface: detached allocation/admission, conversation read, provider/model discovery. Keep neutral opaque identities and typed evidence; unsupported capability fails closed. Blocking readiness handshake is universal capability, not a fallback for ordinary detached Cline workflow turns.
- create_session succeeds only with fresh exact context, canonical initialization and valid session_ready; allocated/unconfirmed ID is not success, no durable persistence here.
- send with expected family uses shared protocol parsing after envelope extraction; typed result or protocol failure, no repair/retry. Without family, ordinary exact-session conversation returns text, no protocol parse. Semantic controls arrive separate from rendered prose; caller owns authorization and expected-family mapping.
- Exact opaque session identity; never redirect, replace or reuse. Exact-context loss distinct from unavailability; timeout uncertain, not non-delivery.
- Conversation read is observational, runtime-owned, no durable transcript. Discovery is session-independent and observational; opaque nonblank identifiers verbatim, native order, absent optional facts unknown, malformed typed facts fail. Unsupported before I/O distinct from unavailable read; no fabricated empty evidence or inference readiness.
- Normalized errors/results never leak credentials, guidance, prompts, raw native payloads or exceptions. Discard native exception objects and raise safe error outside failing handler (from None alone leaves context); only deliberately safe shared ProtocolError may be chained.

Inspect the contract types and protocol assets for exact interfaces. Read parent adapter and service/domain guides.
