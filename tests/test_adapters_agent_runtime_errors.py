"""Tests for the bounded runtime-failure detail carrier (issue #612).

Construction canonicalizes and degrades by contract; the carrier never
appears in messages or representations; the elapsed attach helper preserves
existing fields; the optional detail never changes any normalized class.
"""

from __future__ import annotations

import pytest

from openorc.adapters.agent_runtime.errors import (
    RUNTIME_REASON_ALLOWLIST,
    RUNTIME_STAGE_ALLOWLIST,
    AgentRuntimeFailureDetail,
    AgentRuntimeUnavailableError,
    attach_runtime_failure_elapsed,
)


def test_construction_canonicalizes_and_degrades_by_contract() -> None:
    detail = AgentRuntimeFailureDetail(
        operation="connect",
        reason="connect_failed",
        elapsed_ms=12.4,
        diagnostic_owner="task_workflow_handoff",
    )
    assert detail.operation == "connect"
    assert detail.reason == "connect_failed"
    assert detail.elapsed_ms == 12
    assert detail.diagnostic_owner == "task_workflow_handoff"

    degraded = AgentRuntimeFailureDetail(
        operation="HUB-EVIL-STAGE with spaces",
        reason="EVIL-REASON-SENTINEL",
        elapsed_ms=-3.0,
        diagnostic_owner="EVIL-OWNER-SENTINEL",
    )
    assert degraded.operation == "unknown"
    assert degraded.reason == "unknown"
    assert degraded.elapsed_ms is None
    assert degraded.diagnostic_owner == "task_workflow_handoff"


@pytest.mark.parametrize("malformed", [float("nan"), float("inf"), "12", None, True])
def test_malformed_elapsed_values_are_dropped(malformed: object) -> None:
    detail = AgentRuntimeFailureDetail(
        operation="connect",
        reason="unknown",
        elapsed_ms=malformed,  # type: ignore[arg-type]
        diagnostic_owner="task_workflow_handoff",
    )
    assert detail.elapsed_ms is None


def test_the_vocabulary_reuses_the_564_members() -> None:
    assert {
        "command_timeout",
        "connect_timeout",
        "connect_failed",
        "connection_closed",
        "unknown",
    } <= RUNTIME_REASON_ALLOWLIST
    assert {
        "hub_acquire",
        "command_pending",
        "bridge_write_failed",
        "bridge_timeout",
        "connect",
        "enqueue",
    } <= RUNTIME_STAGE_ALLOWLIST


def test_the_detail_never_enters_messages_or_representations() -> None:
    error = AgentRuntimeUnavailableError(
        "unavailable before any effect",
        failure_detail=AgentRuntimeFailureDetail(
            operation="connect",
            reason="connect_failed",
            elapsed_ms=5,
            diagnostic_owner="task_workflow_handoff",
        ),
    )
    assert "connect_failed" not in str(error)
    assert "connect" not in repr(error)


def test_a_malformed_detail_type_fails_closed() -> None:
    with pytest.raises(TypeError):
        AgentRuntimeUnavailableError("unavailable", failure_detail="not-a-detail")  # type: ignore[arg-type]


def test_the_elapsed_attach_helper_preserves_existing_fields() -> None:
    error = AgentRuntimeUnavailableError(
        "unavailable before any effect",
        failure_detail=AgentRuntimeFailureDetail(
            operation="connect",
            reason="connect_failed",
            elapsed_ms=None,
            diagnostic_owner="runtime_admission_warning",
        ),
    )
    attach_runtime_failure_elapsed(error, operation="connect", elapsed_ms=250.6)
    detail = error.failure_detail
    assert detail is not None
    assert detail.operation == "connect"
    assert detail.reason == "connect_failed"
    assert detail.elapsed_ms == 251
    assert detail.diagnostic_owner == "runtime_admission_warning"
    # An existing measurement is never overwritten.
    attach_runtime_failure_elapsed(error, operation="connect", elapsed_ms=999.0)
    assert error.failure_detail is not None and error.failure_detail.elapsed_ms == 251


def test_the_elapsed_attach_helper_creates_the_handoff_owned_detail() -> None:
    error = AgentRuntimeUnavailableError("unavailable before any effect")
    assert error.failure_detail is None
    attach_runtime_failure_elapsed(error, operation="enqueue", elapsed_ms=4.6)
    detail = error.failure_detail
    assert detail is not None
    assert detail.operation == "enqueue"
    assert detail.reason == "unknown"
    assert detail.elapsed_ms == 5
    assert detail.diagnostic_owner == "task_workflow_handoff"


def test_the_elapsed_attach_helper_fails_closed_on_non_runtime_errors() -> None:
    not_a_runtime_error = RuntimeError("not a normalized runtime error")
    with pytest.raises(TypeError):
        attach_runtime_failure_elapsed(
            not_a_runtime_error,  # type: ignore[arg-type]
            operation="connect",
            elapsed_ms=1.0,
        )


def test_a_shape_valid_unrecognized_operation_degrades_to_unknown() -> None:
    """Closed-vocabulary membership is enforced, not just the identifier
    shape: a shape-valid but unrecognized stage label never reaches a
    warning or a persisted context (issue #612)."""
    detail = AgentRuntimeFailureDetail(
        operation="unrecognized_stage",
        reason="unknown",
        elapsed_ms=None,
        diagnostic_owner="task_workflow_handoff",
    )
    assert detail.operation == "unknown"


def test_unhashable_malformed_values_degrade_without_raising() -> None:
    """List-valued reasons and dict-valued owners degrade to their safe
    members instead of raising on the set-membership validation."""
    detail = AgentRuntimeFailureDetail(
        operation="connect",
        reason=["junk"],  # type: ignore[arg-type]
        elapsed_ms=None,
        diagnostic_owner={"deep": "junk"},  # type: ignore[arg-type]
    )
    assert detail.reason == "unknown"
    assert detail.diagnostic_owner == "task_workflow_handoff"
    assert detail.operation == "connect"
