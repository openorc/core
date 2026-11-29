"""Conservative current telemetry projection for the pinned Cline SDK."""

from __future__ import annotations

import re

from openorc.adapters.agent_runtime.telemetry import (
    RuntimeTelemetrySnapshot,
    TelemetryAvailability,
    TelemetryFact,
    TelemetryUsage,
)
from openorc.adapters.cline.activity import ClineAccumulatedUsage, project_usage_summary
from openorc.adapters.cline.values import JsonObject


def _usage(value: ClineAccumulatedUsage | None) -> TelemetryFact[TelemetryUsage]:
    if value is None:
        return TelemetryFact(TelemetryAvailability.UNKNOWN)
    return TelemetryFact(
        TelemetryAvailability.OBSERVED,
        TelemetryUsage(
            input_tokens=value.input_tokens,
            output_tokens=value.output_tokens,
            cache_read_tokens=value.cache_read_tokens,
            cache_write_tokens=value.cache_write_tokens,
            cost_usd=value.total_cost,
        ),
    )


def _reported(value: object) -> TelemetryFact[str]:
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.:/~\-]{1,256}", value):
        return TelemetryFact(TelemetryAvailability.OBSERVED, value)
    return TelemetryFact(TelemetryAvailability.UNKNOWN)


def project_snapshot(
    session_id: str,
    record: JsonObject | None,
    summary: JsonObject | None,
    *,
    record_available: bool,
    usage_available: bool,
) -> RuntimeTelemetrySnapshot:
    """Project only identity-checked record fields and the exact usage read."""
    # A contradictory native record invalidates the whole response: the
    # usage response has no independent session ID to repair the mismatch.
    mismatch = record is not None and record.get("sessionId") != session_id
    absent = (
        TelemetryAvailability.UNAVAILABLE if not record_available else TelemetryAvailability.UNKNOWN
    )
    usage_absent = (
        TelemetryAvailability.UNAVAILABLE if not usage_available else TelemetryAvailability.UNKNOWN
    )
    # The usage summary has no identity of its own. A successful, matching
    # record is required before associating it with this bound session.
    identity_verified = record is not None and not mismatch
    root, aggregate = project_usage_summary(summary if identity_verified else None)
    if not identity_verified:
        usage_absent = TelemetryAvailability.UNKNOWN
    root_fact = _usage(root) if root is not None else TelemetryFact(usage_absent)
    aggregate_fact = _usage(aggregate) if aggregate is not None else TelemetryFact(usage_absent)
    return RuntimeTelemetrySnapshot(
        session_id=session_id,
        # A successful read demonstrates connectivity only, not health.
        connectivity=TelemetryFact(TelemetryAvailability.OBSERVED, "reachable")
        if record_available and not mismatch
        else TelemetryFact(absent),
        health=TelemetryFact(TelemetryAvailability.UNKNOWN),
        # Session-record status is persisted bookkeeping, not current work.
        work=TelemetryFact(TelemetryAvailability.UNKNOWN),
        root_usage=root_fact,
        aggregate_usage=aggregate_fact,
        reported_provider=_reported(record.get("provider"))
        if record is not None and not mismatch
        else TelemetryFact(absent),
        reported_model=_reported(record.get("model"))
        if record is not None and not mismatch
        else TelemetryFact(absent),
        context_window_tokens=TelemetryFact(TelemetryAvailability.UNSUPPORTED),
        context_used_tokens=TelemetryFact(TelemetryAvailability.UNSUPPORTED),
    )
