"""Optional, runtime-neutral current telemetry values (issue #418).

These observations are advisory and never workflow authority. A value's
availability is explicit: absence is not a zero, an idle state, or health.
"""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol
from uuid import UUID


class TelemetryAvailability(StrEnum):
    OBSERVED = "observed"
    UNKNOWN = "unknown"
    UNAVAILABLE = "unavailable"
    UNSUPPORTED = "unsupported"


class TelemetryFreshness(StrEnum):
    FRESH = "fresh"
    STALE = "stale"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class TelemetryFact[T]:
    """One independently observed fact, or a reason it is not available."""

    availability: TelemetryAvailability
    value: T | None = None
    # Facts are sampled independently; no global ordering is implied.
    freshness: TelemetryFreshness = TelemetryFreshness.UNKNOWN

    def __post_init__(self) -> None:
        if not isinstance(self.availability, TelemetryAvailability):
            raise ValueError("availability must be a TelemetryAvailability")
        if not isinstance(self.freshness, TelemetryFreshness):
            raise ValueError("freshness must be a TelemetryFreshness")
        if (self.availability is TelemetryAvailability.OBSERVED) != (self.value is not None):
            raise ValueError("an observed telemetry fact requires exactly one value")


@dataclass(frozen=True)
class TelemetryUsage:
    input_tokens: int | float | None = None
    output_tokens: int | float | None = None
    cache_read_tokens: int | float | None = None
    cache_write_tokens: int | float | None = None
    cost_usd: int | float | None = None


@dataclass(frozen=True)
class RuntimeTelemetrySnapshot:
    """Current facts for one exact external session, returned and discarded."""

    session_id: str
    connectivity: TelemetryFact[str]
    health: TelemetryFact[str]
    work: TelemetryFact[str]
    root_usage: TelemetryFact[TelemetryUsage]
    aggregate_usage: TelemetryFact[TelemetryUsage]
    reported_provider: TelemetryFact[str]
    reported_model: TelemetryFact[str]
    context_window_tokens: TelemetryFact[int]
    context_used_tokens: TelemetryFact[int]

    def __post_init__(self) -> None:
        if not isinstance(self.session_id, str) or not self.session_id.strip():
            raise ValueError("session_id must be a non-empty string")


def unknown_snapshot(session_id: str) -> RuntimeTelemetrySnapshot:
    """Construct a snapshot with no invented observations."""
    return RuntimeTelemetrySnapshot(
        session_id=session_id,
        connectivity=TelemetryFact(TelemetryAvailability.UNKNOWN),
        health=TelemetryFact(TelemetryAvailability.UNKNOWN),
        work=TelemetryFact(TelemetryAvailability.UNKNOWN),
        root_usage=TelemetryFact(TelemetryAvailability.UNKNOWN),
        aggregate_usage=TelemetryFact(TelemetryAvailability.UNKNOWN),
        reported_provider=TelemetryFact(TelemetryAvailability.UNKNOWN),
        reported_model=TelemetryFact(TelemetryAvailability.UNKNOWN),
        context_window_tokens=TelemetryFact(TelemetryAvailability.UNKNOWN),
        context_used_tokens=TelemetryFact(TelemetryAvailability.UNKNOWN),
    )


class RuntimeTelemetryReader(Protocol):
    """Optional current-read capability; not part of the universal adapter."""

    def read_telemetry_snapshot(self, session_id: str) -> RuntimeTelemetrySnapshot: ...


class TelemetryEventKind(StrEnum):
    THINKING_STARTED = "thinking_started"
    THINKING_ENDED = "thinking_ended"
    COMMENTARY = "commentary"
    TOOL_STARTED = "tool_started"
    TOOL_PROGRESS = "tool_progress"
    TOOL_COMPLETED = "tool_completed"
    TOOL_FAILED = "tool_failed"
    ITERATION_STARTED = "iteration_started"
    ITERATION_ENDED = "iteration_ended"
    NOTICE = "notice"
    RUNTIME_ERROR = "runtime_error"
    USAGE = "usage"
    LIVENESS = "liveness"
    LIVENESS_INVALIDATED = "liveness_invalidated"
    INVALIDATED = "invalidated"


@dataclass(frozen=True)
class TelemetryEvent:
    """A bounded allowlisted presentation event; commentary is never logged."""

    session_id: str
    kind: TelemetryEventKind
    turn_reference: str | None = field(default=None, repr=False)
    freshness: TelemetryFreshness = TelemetryFreshness.UNKNOWN
    text: str | None = field(default=None, repr=False)
    truncated: bool = False
    tool_name: str | None = field(default=None, repr=False)
    tool_call_id: str | None = field(default=None, repr=False)
    tool_category: str | None = None
    duration_ms: int | float | None = None
    iteration: int | None = None
    had_tool_calls: bool | None = None
    tool_call_count: int | None = None
    notice_category: str | None = None
    notice_reason: str | None = None
    error_class: str | None = None
    recoverable: bool | None = None
    turn_usage: TelemetryUsage | None = None
    cumulative_usage: TelemetryUsage | None = None
    reasoning_tokens: int | float | None = None
    # Scope is unknown unless the runtime established it independently.
    usage_scope: str = "unknown"


class PresentationObservation(Protocol):
    """Bounded pull-based presentation interest; never blocks operational delivery."""

    def drain(self) -> Sequence[TelemetryEvent]: ...

    def release(self) -> None: ...

    def liveness(self) -> TelemetryFact[str]: ...


class RuntimePresentationSource(Protocol):
    def observe_presentation(
        self, *, connection_id: UUID, external_session_id: str
    ) -> PresentationObservation: ...


class BufferedPresentationObservation:
    """An isolated bounded pull queue; overflow invalidates this consumer."""

    def __init__(
        self,
        session_id: str,
        on_release: Callable[[], None],
        limit: int = 64,
        *,
        is_lost: Callable[[], bool] | None = None,
    ) -> None:
        if not isinstance(session_id, str) or not session_id.strip():
            raise ValueError("session_id must be a non-empty string")
        if type(limit) is not int or limit <= 0:
            raise ValueError("presentation buffer limit must be positive")
        self._session_id = session_id
        self._on_release = on_release
        self._limit = limit
        self._is_lost = is_lost
        self._lock = threading.Lock()
        self._events: deque[TelemetryEvent] = deque()
        self._active = True
        self._invalid = False

    def offer(self, event: TelemetryEvent) -> None:
        with self._lock:
            if not self._active or self._invalid:
                return
            if event.session_id != self._session_id:
                self._events.clear()
                self._invalid = True
                return
            if len(self._events) >= self._limit:
                self._events.clear()
                self._invalid = True
            else:
                self._events.append(event)

    def invalidate(self) -> None:
        with self._lock:
            if not self._active:
                return
            self._events.clear()
            self._invalid = True

    def drain(self) -> Sequence[TelemetryEvent]:
        if self._is_lost is not None and self._is_lost():
            self.invalidate()
        lost = False
        with self._lock:
            if self._invalid:
                self._invalid = False
                self._active = False
                lost = True
                events = (TelemetryEvent(self._session_id, TelemetryEventKind.INVALIDATED),)
            else:
                events = tuple(self._events)
                self._events.clear()
        if lost:
            self._on_release()
        return events

    def release(self) -> None:
        with self._lock:
            if not self._active and not self._invalid:
                return
            self._active = False
            self._invalid = False
            self._events.clear()
        self._on_release()

    def liveness(self) -> TelemetryFact[str]:
        if self._is_lost is not None and self._is_lost():
            self.invalidate()
        return TelemetryFact(TelemetryAvailability.UNKNOWN)
