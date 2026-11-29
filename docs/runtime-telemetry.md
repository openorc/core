# Runtime telemetry (G5a, in progress)

The optional `RuntimeTelemetryReader` reads an exact bound external session and
returns independent, transient facts. The Cline reader uses existing public
session and usage reads, verifies the record's own session identity, and checks
the binding again after I/O. Root and aggregate usage are distinct; observed
zero remains zero. Provider and model are runtime-reported values, not role
configuration. Session bookkeeping is not proof of current health or idle
work. The current SDK path does not establish context occupancy or window size,
so these fields are unsupported. Facts have unknown freshness; there is no
snapshot cache, history, polling, or workflow authority.

`RuntimePresentationSource.observe_presentation` adds a bounded pull consumer
to an already-attached Connection, reusing the same exact-session source
observation when an operational consumer exists. Its events are projected through the
existing D6c allowlist: completed commentary is bounded and formal envelopes
are suppressed; tool details and usage are safe projections. Live usage
aggregation scope remains unknown unless independently established. A full
consumer buffer or failed presentation projection is invalidated independently
of operational evidence delivery. The source limits presentation-only session
registrations without blocking an operational registration at that limit.
Presentation-only observation can be promoted to operational use, and an
operational lease release leaves presentation interests intact. The last
interest releases the shared subscriptions. The future #421 host remains
responsible for authorization, attachment and interest lifecycle policy.
Exact-session registration locks are transient and scoped to that session, so
slow optional setup cannot hold the registration lock of an unrelated session.
Same-session registration is serialized, and a mandatory operational
registration has priority over queued optional presentation setups: it waits
only for the current in-flight setup holder, whose external I/O cannot be
safely interrupted, and is handed the released lock ahead of any queued
optional registration.

The pinned SDK's generic `notice` reason can identify operational or compaction
categories, but does not by itself establish a compaction started, completed or
skipped phase. Do not infer phases from notice text or export compaction
contents. No native health signal has been qualified through this seam.

The source recognizes ordered native run-start and heartbeat markers. Known
local bridge queue overflow or child shutdown invalidates presentation on its
next read; it does not interrupt operational evidence. The SDK can also lose,
reconnect, replay or delay delivery without a proven loss signal, so absence of
known local loss is not evidence of a trustworthy stream. Ordered receipt alone
is not evidence of currentness; an observed heartbeat is exposed with **unknown
freshness** and does not refresh liveness.
Liveness remains unknown, including after elapsed time. Positive terminal or
successor-start evidence ends the current-turn marker retention and exposes a
`liveness_invalidated` presentation event, so a consumer never keeps believing
a superseded or terminated turn is live; heartbeat evidence after that point is
rejected. No absent heartbeat is a proven failure, and telemetry never changes
Task state or triggers recovery. Without a trustworthy loss/freshness
mechanism, suspected-stall conclusions stay with #421's consumer policy, not
this source.

**Deferred acceptance item:** the representative bounded live heartbeat check
on the qualified reference runtime (CLI 3.0.75 / Core 0.2.1) through the
production observation seam has not been run in this change. Attribution,
cadence/liveness, and terminal invalidation semantics above are proven by
deterministic tests against the pinned SDK surface only; the live check remains
open before issue #418 is fully accepted.