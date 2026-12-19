# MCP Webhooks Outbound Boundary Agent Context

Owns the Core-owned SSRF-safe outbound HTTPS webhook security boundary
(issue #551): destination validation, per-attempt resolution with the
public delivery policy, Standard Webhooks signing with a strict redacted
``whsec_`` secret holder, the one classified-evidence POST transport, the
signed ``verification`` control envelope, and the bounded challenge
attempt limiter. Normative basis: MCP Events extension (SEP-3415 Final,
extension Beta), pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``.

## One outbound path

- C5b (#544) and C6 (#529) consume this seam for verification and every
  delivery/retry/control envelope. No parallel network path; no second
  HTTP client; no MCP handler or public endpoint; no subscription
  database, WorkflowEvent machinery or live endpoint dependency here.
- This boundary owns network mechanics only: no delivery retry,
  scheduling, suspension or subscription state; #544 owns authorization,
  per-principal/destination verification reuse, durable subscription
  identity/TTL, verification status and protected Vault signing
  references; #6 owns post-commit selection and delivery bookkeeping.

## Safety invariants

- Resolution runs on **every** network attempt, never cached; every
  answer must parse and pass the public/global-unicast delivery policy;
  empty, unparseable, mixed or non-public answers deny the whole attempt
  before any connection. The connection dials the validated IP directly
  with the original hostname for TLS SNI/certificate validation and Host;
  the HTTP layer never re-resolves. No redirects, no automatic retries,
  no proxies; TLS verification stays on; no HTTP/loopback exception.
- Every attempt obeys an explicit monotonic end-to-end deadline with the
  remaining budget applied per operation (bounded DNS admission included)
  and bounded body caps. No unbounded buffering, no unbounded registry or
  queue, no database transaction across network IO.
- Evidence is classified and safe: fixed categories plus received HTTP
  status. The destination URL, secrets, signatures, bodies and receiver
  response content never appear in errors, logs, representations or
  telemetry.
- The challenge nonce is fresh, cryptographically random, single-use and
  short-lived; the match comparison is constant-time; failure never
  retries or implies success.

## Secret and rotation discipline

- Secrets are client-supplied ``whsec_`` values validated to decode to
  24–64 bytes; raw material lives only in the redacted holder. No
  generation, configuration surface, Vault access or logging here.
- The ``webhook-signature`` header is a **space-delimited** list
  (``v1,<sigA> v1,<sigB>``); dual current/previous signatures are the
  bounded rotation shape, and rotation lifecycle/previous-key expiry
  belong to #544.

## Testing

Focused offline tests at the real boundary (controlled local TLS fixture
and scripted fake resolver) own the address/signature/limit matrix;
C5b/C6 leaves verify only that they call this seam and enforce their own
authorization/lifecycle/retry responsibilities. The only permitted
address-policy relaxation is a test-scoped monkeypatch of the resolution
policy module — never a runtime composition hook.
