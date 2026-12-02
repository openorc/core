"""Process-local authenticated request rate limiting (issue #429).

The baseline transport admission bound for authenticated API requests: one
fixed per-minute window per verified Profile, shared across both
authenticated dependency seams (:func:`authenticated_profile` and
:func:`authenticated_session`) so a request is charged exactly once no
matter which seam resolved it. SSE connection and reconnection requests are
charged like any other authenticated request; individual SSE frames never
are.

Transport rules owned here:

- Accounting is keyed by the verified Profile identity only. No
  caller-supplied identity, IP address, or header value ever influences
  admission.
- The limiter is deliberately process-local: one serving API process owns
  one limiter instance (bound at the application factory). There is no
  distributed enforcement claim, no shared durable state, and no queue
  backend behind it.
- Accounting memory is bounded: window entries expire when their window
  rolls over, and the tracked-Profile key capacity is finite. Saturation
  never silently disables limiting — when no key slot can be recovered for
  a new Profile, the request fails closed as rate-limited.
- ``Retry-After`` is meaningful: the whole seconds remaining until the
  current window boundary, so a throttled client knows when its budget
  resets.

The limiter is plain in-memory state with a start/stop-free lifecycle, so
it is bound beside ``app.state.settings`` at factory construction rather
than in the serving lifespan (unlike the executor, observer, and listener,
which own real external resources).
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Final
from uuid import UUID

__all__ = [
    "ProfileRequestRateLimited",
    "ProfileRequestRateLimiter",
]

# The finite key capacity (issue #429): the maximum number of Profiles with
# live window accounting in one serving process. Deliberately an internal,
# non-configurable constant — it bounds worst-case memory, not a product
# limit; the deployable limit is the per-minute request budget. At 10,000
# tracked Profiles the accounting stays in the low single-digit megabytes.
_MAX_TRACKED_PROFILES: Final[int] = 10_000

# The fixed window length in seconds: one per-minute budget per Profile.
_WINDOW_SECONDS: Final[float] = 60.0


class ProfileRequestRateLimited(Exception):
    """One authenticated request exceeded its Profile's per-minute budget.

    Carries the safe, meaningful ``Retry-After`` delay-seconds value: the
    whole seconds remaining until the current window boundary. The transport
    maps this to the documented HTTP 429; it is never a workflow failure and
    carries no request content.
    """

    def __init__(self, retry_after_seconds: int) -> None:
        super().__init__(
            "the authenticated request rate limit is exhausted for this Profile"
        )
        self.retry_after_seconds = retry_after_seconds


class ProfileRequestRateLimiter:
    """Thread-safe fixed-window rate accounting per verified Profile.

    One instance per serving process. The window is fixed: each Profile may
    make at most ``requests_per_minute`` charged requests within any
    ``_WINDOW_SECONDS`` boundary-aligned window; the budget resets at the
    next boundary. Sync dependencies run off the event loop, so all state is
    guarded by one lock and every admission decision is atomic.

    The ``clock`` seam is injectable for deterministic tests; production
    uses the wall clock. ``max_tracked_profiles`` bounds the key capacity
    and is injectable for deterministic saturation tests.
    """

    def __init__(
        self,
        requests_per_minute: int,
        *,
        max_tracked_profiles: int = _MAX_TRACKED_PROFILES,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if requests_per_minute < 1:
            raise ValueError("requests_per_minute must be a positive integer")
        if max_tracked_profiles < 1:
            raise ValueError("max_tracked_profiles must be a positive integer")
        self._limit = requests_per_minute
        self._capacity = max_tracked_profiles
        self._clock = time.time if clock is None else clock
        self._lock = threading.Lock()
        # Profile ID -> (window index, charged count). One entry per Profile
        # with a live window; expired entries are reclaimed on touch.
        self._windows: dict[UUID, int] = {}
        self._counts: dict[UUID, int] = {}

    def charge(self, profile_id: UUID) -> None:
        """Charge one authenticated request to its Profile's window.

        Raises :class:`ProfileRequestRateLimited` — without charging — when
        the Profile's current window budget is exhausted or no key slot can
        be recovered for an untracked Profile (fail-closed saturation).
        """
        now = self._clock()
        window = int(now // _WINDOW_SECONDS)
        retry_after = max(1, int(_WINDOW_SECONDS - (now % _WINDOW_SECONDS)))
        with self._lock:
            existing_window = self._windows.get(profile_id)
            if existing_window == window:
                count = self._counts[profile_id]
                if count >= self._limit:
                    raise ProfileRequestRateLimited(retry_after)
                self._counts[profile_id] = count + 1
                return
            # A new window (or first-ever charge): reclaim this Profile's
            # expired slot first, then reclaim any expired slot to make room.
            if profile_id not in self._windows and len(self._windows) >= self._capacity:
                for tracked_id, tracked_window in list(self._windows.items()):
                    if tracked_window != window:
                        del self._windows[tracked_id]
                        del self._counts[tracked_id]
                if len(self._windows) >= self._capacity:
                    # Fail closed (issue #429): saturation never silently
                    # disables limiting.
                    raise ProfileRequestRateLimited(retry_after)
            self._windows[profile_id] = window
            self._counts[profile_id] = 1
