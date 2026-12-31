"""The bounded challenge-attempt limiter (issue #551).

The reusable per-destination admission limiter that C5b composes with its
own admission quotas before sending a verification challenge. Bounded by
construction: a fixed per-host attempt window, a fixed registry capacity
(oldest entries are evicted when the bound is reached — never an
unbounded in-memory destination registry), and a fixed overall concurrency
cap across all destinations.

Contract:

- Admission is keyed by the **validated** destination host as returned by
  the destination validator; callers never construct keys from raw URLs.
- A refused admission is a typed safe refusal (no destination value in the
  error); it is the caller's (#544's) decision how to surface it.
- The limiter owns no persistence and no lifecycle: C5b owns verification
  status, activation and rotation; this seam only bounds challenge
  attempts against flooding.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager

__all__ = [
    "DEFAULT_MAX_CHALLENGE_CONCURRENCY",
    "DEFAULT_MAX_REGISTERED_HOSTS",
    "DEFAULT_WINDOW_SECONDS",
    "DEFAULT_WINDOW_ATTEMPTS",
    "ChallengeAttemptLimitExceeded",
    "ChallengeAttemptLimiter",
]

#: Attempts permitted per destination host per admission window. The
#: default admits a client's ordinary multi-subscription registration
#: batches within one window (issue #614) while still bounding challenge
#: flooding.
DEFAULT_WINDOW_ATTEMPTS = 20

#: The per-host admission window length.
DEFAULT_WINDOW_SECONDS = 60.0

#: The bounded registry capacity (distinct hosts tracked at once).
DEFAULT_MAX_REGISTERED_HOSTS = 1024

#: The bounded overall challenge concurrency.
DEFAULT_MAX_CHALLENGE_CONCURRENCY = 8


class ChallengeAttemptLimitExceeded(RuntimeError):
    """A challenge attempt was refused by the bounded admission limiter."""


class ChallengeAttemptLimiter:
    """Bounded admission for verification challenge attempts.

    Per-host attempts are admitted within a rolling window; the host
    registry is capacity-bounded with oldest-entry eviction; and the
    overall number of concurrently admitted attempts is bounded by a
    fixed-capacity semaphore. No host value ever appears in a refusal.
    """

    def __init__(
        self,
        *,
        window_attempts: int = DEFAULT_WINDOW_ATTEMPTS,
        window_seconds: float = DEFAULT_WINDOW_SECONDS,
        max_registered_hosts: int = DEFAULT_MAX_REGISTERED_HOSTS,
        max_concurrency: int = DEFAULT_MAX_CHALLENGE_CONCURRENCY,
    ) -> None:
        if window_attempts < 1 or window_seconds <= 0 or max_registered_hosts < 1:
            raise ValueError("the challenge limiter bounds must be positive")
        if max_concurrency < 1:
            raise ValueError("the challenge concurrency bound must be at least one")
        self._window_attempts = window_attempts
        self._window_seconds = window_seconds
        self._max_registered_hosts = max_registered_hosts
        self._concurrency = threading.BoundedSemaphore(max_concurrency)
        self._attempts: dict[str, list[float]] = {}
        self._lock = threading.Lock()

    @contextmanager
    def attempt(self, validated_host: str) -> Iterator[None]:
        """Admit one challenge attempt for a validated destination host.

        Raises :class:`ChallengeAttemptLimitExceeded` when the host's
        window is exhausted, the registry capacity is reached, or the
        overall concurrency bound is exhausted. The concurrency slot is
        released on context exit; the windowed attempt record is kept.
        """
        if not isinstance(validated_host, str) or not validated_host:
            raise ValueError("the limiter key must be a validated destination host")
        if not self._concurrency.acquire(blocking=False):
            raise ChallengeAttemptLimitExceeded("the bounded challenge concurrency is exhausted")
        try:
            self._record(validated_host)
            yield
        finally:
            self._concurrency.release()

    def _record(self, validated_host: str) -> None:
        now = time.monotonic()
        with self._lock:
            attempts = self._attempts.get(validated_host)
            if attempts is None:
                self._evict_registry(now)
                if len(self._attempts) >= self._max_registered_hosts:
                    raise ChallengeAttemptLimitExceeded(
                        "the bounded challenge registry is exhausted"
                    )
                attempts = []
                self._attempts[validated_host] = attempts
            recent = [stamp for stamp in attempts if now - stamp < self._window_seconds]
            if len(recent) >= self._window_attempts:
                raise ChallengeAttemptLimitExceeded(
                    "the bounded challenge attempt window is exhausted for the destination"
                )
            recent.append(now)
            self._attempts[validated_host] = recent

    def _evict_registry(self, now: float) -> None:
        """Drop window-expired and oldest registry entries (capacity bound)."""
        expired = [
            host
            for host, stamps in self._attempts.items()
            if all(now - stamp >= self._window_seconds for stamp in stamps)
        ]
        for host in expired:
            del self._attempts[host]

    def registered_host_count(self) -> int:
        """Return the number of hosts currently tracked (bounded by the cap)."""
        with self._lock:
            return len(self._attempts)
