"""Cline's allowlisted live presentation projection and bounded interest."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import Final

from openorc.adapters.agent_runtime.telemetry import (
    TelemetryAvailability,
    TelemetryEvent,
    TelemetryEventKind,
    TelemetryFact,
    TelemetryFreshness,
    TelemetryUsage,
)
from openorc.adapters.cline.activity import (
    ClineActivityKind,
    ClineActivityObservation,
    ClineCommentaryActivity,
    ClineIterationActivity,
    ClineNoticeActivity,
    ClineRuntimeErrorActivity,
    ClineToolActivity,
    ClineUsageActivity,
)
from openorc.adapters.cline.values import ClineHubEvent

_EVENT_KINDS = {
    ClineActivityKind.THINKING_STARTED: TelemetryEventKind.THINKING_STARTED,
    ClineActivityKind.THINKING_ENDED: TelemetryEventKind.THINKING_ENDED,
    ClineActivityKind.COMMENTARY: TelemetryEventKind.COMMENTARY,
    ClineActivityKind.TOOL_STARTED: TelemetryEventKind.TOOL_STARTED,
    ClineActivityKind.TOOL_PROGRESS: TelemetryEventKind.TOOL_PROGRESS,
    ClineActivityKind.TOOL_COMPLETED: TelemetryEventKind.TOOL_COMPLETED,
    ClineActivityKind.TOOL_FAILED: TelemetryEventKind.TOOL_FAILED,
    ClineActivityKind.ITERATION_STARTED: TelemetryEventKind.ITERATION_STARTED,
    ClineActivityKind.ITERATION_ENDED: TelemetryEventKind.ITERATION_ENDED,
    ClineActivityKind.NOTICE: TelemetryEventKind.NOTICE,
    ClineActivityKind.RUNTIME_ERROR: TelemetryEventKind.RUNTIME_ERROR,
    ClineActivityKind.USAGE_OBSERVED: TelemetryEventKind.USAGE,
}


_TERMINAL_HUB_KINDS: Final = frozenset({"run.completed", "run.failed", "run.aborted"})


def project_live(
    observations: Sequence[ClineActivityObservation], session_id: str
) -> list[TelemetryEvent]:
    """Convert D6c's safe observations without forwarding native objects.

    The presentation conversion of the ONE shared typed projection: the
    caller projects each native session event exactly once through
    ``project_session_event`` and hands the resulting observations here, so
    the operational and presentation consumers of one event never
    reproject it independently (issue #446).
    """
    result: list[TelemetryEvent] = []
    for item in observations:
        kind = _EVENT_KINDS.get(item.kind)
        if kind is None:
            continue
        detail = item.detail
        projected = TelemetryEvent(session_id=session_id, kind=kind)
        if isinstance(detail, ClineCommentaryActivity):
            projected = replace(projected, text=detail.text, truncated=detail.truncated)
        elif isinstance(detail, ClineToolActivity):
            projected = replace(
                projected,
                tool_name=detail.tool_name,
                tool_call_id=detail.tool_call_id,
                tool_category=detail.category.value,
                duration_ms=detail.duration_ms,
            )
        elif isinstance(detail, ClineIterationActivity):
            projected = replace(
                projected,
                iteration=detail.iteration,
                had_tool_calls=detail.had_tool_calls,
                tool_call_count=detail.tool_call_count,
            )
        elif isinstance(detail, ClineNoticeActivity):
            projected = replace(
                projected, notice_category=detail.category.value, notice_reason=detail.reason
            )
        elif isinstance(detail, ClineRuntimeErrorActivity):
            projected = replace(
                projected,
                error_class=detail.error_class,
                recoverable=detail.recoverable,
                iteration=detail.iteration,
            )
        elif isinstance(detail, ClineUsageActivity):
            projected = replace(
                projected,
                turn_usage=TelemetryUsage(
                    detail.input_tokens,
                    detail.output_tokens,
                    detail.cache_read_tokens,
                    detail.cache_write_tokens,
                    detail.cost,
                ),
                cumulative_usage=TelemetryUsage(
                    detail.total_input_tokens,
                    detail.total_output_tokens,
                    detail.total_cache_read_tokens,
                    detail.total_cache_write_tokens,
                    detail.total_cost,
                ),
                reasoning_tokens=detail.reasoning_token_count,
            )
        result.append(projected)
    return result


class HeartbeatTracker:
    """Bounded native markers. The transport does not prove lossless delivery."""

    def __init__(self, session_id: str) -> None:
        self._session_id = session_id
        self._turn: str | None = None
        self._sequence: int | None = None
        self._elapsed_ms: int | None = None

    def accept(self, event: ClineHubEvent) -> TelemetryEvent | None:
        if event.session_id != self._session_id:
            return None
        if event.sequence is None:
            # Without an ordering marker a terminal can still invalidate the
            # tracked turn, but it cannot advance the received ordering.
            if event.kind in _TERMINAL_HUB_KINDS:
                return self._drop_turn()
            return None
        if self._sequence is not None and event.sequence <= self._sequence:
            return None
        if event.kind == "run.started":
            claim = event.payload.get("requestId")
            # Any ordered successor start — valid or malformed — supersedes
            # the tracked turn's liveness attribution.
            invalidated = self._drop_turn()
            self._sequence = event.sequence
            self._elapsed_ms = None
            if not isinstance(claim, str) or not claim.strip() or len(claim) > 256:
                return invalidated
            self._turn = claim
            return invalidated
        if event.kind in _TERMINAL_HUB_KINDS:
            invalidated = self._drop_turn()
            self._sequence = event.sequence
            self._elapsed_ms = None
            return invalidated
        if event.kind != "run.heartbeat" or self._turn is None:
            return None
        if event.payload.get("requestId") != self._turn:
            return None
        elapsed = event.payload.get("elapsedMs")
        if (
            type(elapsed) is not int
            or elapsed < 0
            or (self._elapsed_ms is not None and elapsed <= self._elapsed_ms)
        ):
            return None
        # Ordering is useful attribution context but does not prove delivery
        # freshness. Expose an explicitly unknown-freshness indication only;
        # it must not refresh current liveness or drive a stall conclusion.
        self._sequence = event.sequence
        self._elapsed_ms = elapsed
        return TelemetryEvent(
            session_id=self._session_id,
            kind=TelemetryEventKind.LIVENESS,
            turn_reference=self._turn,
            freshness=TelemetryFreshness.UNKNOWN,
        )

    def invalidate(self) -> None:
        self._turn = None
        self._sequence = None
        self._elapsed_ms = None

    def _drop_turn(self) -> TelemetryEvent | None:
        """Drop the tracked turn's liveness markers, exposing the invalidation.

        The bounded current-turn marker is retained only while the turn is
        current; positive terminal or successor evidence ends that retention
        and tells presentation consumers their earlier liveness attribution
        no longer holds. A source-level invalidation (attachment loss) is
        handled by the presentation invalidation paths instead.
        """
        turn = self._turn
        self._turn = None
        self._elapsed_ms = None
        if turn is None:
            return None
        return TelemetryEvent(
            session_id=self._session_id,
            kind=TelemetryEventKind.LIVENESS_INVALIDATED,
            turn_reference=turn,
            freshness=TelemetryFreshness.UNKNOWN,
        )

    def liveness(self) -> TelemetryFact[str]:
        # The bridge can silently drop or delay events, and the SDK does not
        # confirm a lossless subscription. No expiry or receipt-time based
        # freshness verdict is justified by this transport alone.
        return TelemetryFact(TelemetryAvailability.UNKNOWN)
