"""Concurrent Workspace SSE subscription capacity (issue #429).

The baseline admission bounds for the one authorized Workspace SSE
live-update surface: a configurable maximum of concurrent subscriptions per
verified Profile across all Workspaces (default 10, refused with HTTP 429)
and per serving API process (default 100, refused with HTTP 503). Both
maxima are acquired atomically — one lock, one decision — and strictly
before the stream route registers its listener consumer or allocates any
telemetry presentation resource.

Transport rules owned here:

- The registry is deliberately process-local: one serving API process owns
  one registry (bound at the application factory). There is no distributed
  enforcement claim, no shared durable state, and no queue backend.
- A reservation is held for the subscription's lifetime and released
  exactly once (idempotently) on disconnect, cancellation, setup failure,
  normal termination, and shutdown — including exits before stream
  iteration starts. Release is owned by the stream route's single
  idempotent cleanup boundary, never spread across ad-hoc call sites.
- When both capacities are exhausted simultaneously, process capacity is
  reported (503): process saturation is the more fundamental refusal.
- Admission refusal is a transport outcome, never a workflow failure, and
  mandatory runtime observers and cost/settlement processing are never
  affected.
"""

from __future__ import annotations

import threading
from uuid import UUID

__all__ = [
    "WorkspaceStreamCapacityRegistry",
    "WorkspaceStreamCapacityReservation",
    "WorkspaceStreamProfileCapacityExhausted",
    "WorkspaceStreamProcessCapacityExhausted",
]


class WorkspaceStreamCapacityExhausted(Exception):
    """Base admission refusal: a concurrent-subscription capacity is full."""


class WorkspaceStreamProfileCapacityExhausted(WorkspaceStreamCapacityExhausted):
    """The verified Profile's cross-Workspace subscription maximum is full.

    The transport maps this to the documented HTTP 429.
    """

    def __init__(self) -> None:
        super().__init__(
            "the concurrent Workspace stream subscription limit is exhausted "
            "for this Profile"
        )


class WorkspaceStreamProcessCapacityExhausted(WorkspaceStreamCapacityExhausted):
    """The serving process's subscription maximum is full.

    The transport maps this to the documented HTTP 503: the process, not
    the caller, is out of capacity.
    """

    def __init__(self) -> None:
        super().__init__(
            "the serving process has no concurrent Workspace stream "
            "subscription capacity available"
        )


class WorkspaceStreamCapacityRegistry:
    """Atomic per-Profile and per-process SSE subscription accounting.

    One instance per serving process, guarded by one lock so the two-limit
    acquire decision is atomic. Reservations are event-loop confined in the
    stream route; the lock keeps the accounting honest regardless.
    """

    def __init__(self, *, per_profile_limit: int, process_limit: int) -> None:
        if per_profile_limit < 1:
            raise ValueError("per_profile_limit must be a positive integer")
        if process_limit < 1:
            raise ValueError("process_limit must be a positive integer")
        self._per_profile_limit = per_profile_limit
        self._process_limit = process_limit
        self._lock = threading.Lock()
        self._profile_counts: dict[UUID, int] = {}
        self._process_count = 0

    def acquire(self, profile_id: UUID) -> WorkspaceStreamCapacityReservation:
        """Atomically reserve one subscription slot for the Profile.

        Raises the typed exhaustion error — without reserving anything —
        when either capacity is full. The returned reservation must be
        released exactly once by the owning cleanup boundary.
        """
        with self._lock:
            if self._process_count >= self._process_limit:
                raise WorkspaceStreamProcessCapacityExhausted()
            current = self._profile_counts.get(profile_id, 0)
            if current >= self._per_profile_limit:
                raise WorkspaceStreamProfileCapacityExhausted()
            self._profile_counts[profile_id] = current + 1
            self._process_count += 1
        return WorkspaceStreamCapacityReservation(self, profile_id)

    def _release(self, profile_id: UUID) -> None:
        with self._lock:
            if self._process_count > 0:
                self._process_count -= 1
            count = self._profile_counts.get(profile_id, 0)
            if count <= 1:
                self._profile_counts.pop(profile_id, None)
            else:
                self._profile_counts[profile_id] = count - 1


class WorkspaceStreamCapacityReservation:
    """One held subscription slot, released exactly once (idempotently)."""

    def __init__(self, registry: WorkspaceStreamCapacityRegistry, profile_id: UUID) -> None:
        self._registry = registry
        self._profile_id = profile_id
        self._released = False

    def release(self) -> None:
        """Release the slot; safe to call multiple times and from any
        partial-setup point."""
        if self._released:
            return
        self._released = True
        self._registry._release(self._profile_id)
