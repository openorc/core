"""Tests for the safe backend-failure classification and its bounded
runtime-failure detail (issues #612/#71/#67).

Deterministic unit tests over the one authoritative translation: every
classified failure carries its bounded detail — the failing operation/stage
label, the closed bounded reason of the positively qualified evidence, and
the closed diagnostic-owner member — while the exact normalized class and
effect semantics stay unchanged. Unrecognized shape-valid codes are never
interpolated into any message and degrade to the ``unknown`` reason; no
message or representation ever carries arbitrary provider text.
"""

from __future__ import annotations

import pytest

from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeConfigurationRejectedError,
    AgentRuntimeDeliveryUncertainError,
    AgentRuntimeTransportError,
    AgentRuntimeUnavailableError,
    AgentRuntimeUncertainOutcomeError,
    AgentSessionNotFoundError,
)
from openorc.adapters.cline.classification import classify_backend_failure
from openorc.adapters.cline.errors import (
    ClineBackendUncertainOutcomeError,
    ClineBridgeProtocolError,
    ClineRemoteAttachmentRejectedError,
    ClineRemoteAttachmentUnavailableError,
    ClineSdkBackendError,
    ClineSdkOperationRejectedError,
    ClineSessionNotFoundError,
)


def test_a_positive_session_absence_carries_its_reason() -> None:
    failure = classify_backend_failure(ClineSessionNotFoundError(), operation="resume")
    assert isinstance(failure, AgentSessionNotFoundError)
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "resume"
    assert detail.reason == "session_not_found"
    assert detail.elapsed_ms is None
    assert detail.diagnostic_owner == "task_workflow_handoff"


def test_a_bridge_decoded_admission_evidence_reaches_the_normalized_detail() -> None:
    backend = ClineBackendUncertainOutcomeError(
        admission_stage="command_pending",
        admission_reason="connect_failed",
        diagnostic_owner="runtime_admission_warning",
    )
    failure = classify_backend_failure(backend, operation="enqueue")
    # The exact uncertainty subtype is preserved (never a different class).
    assert type(failure) is AgentRuntimeDeliveryUncertainError
    detail = failure.failure_detail
    assert detail is not None
    # The most specific observed stage label wins over the operation label.
    assert detail.operation == "command_pending"
    assert detail.reason == "connect_failed"
    assert detail.diagnostic_owner == "runtime_admission_warning"
    # The fields never appear in the message or representation.
    assert "command_pending" not in str(failure)
    assert "connect_failed" not in repr(backend)


def test_a_bare_uncertain_backend_error_degrades_to_the_operation_label() -> None:
    failure = classify_backend_failure(ClineBackendUncertainOutcomeError(), operation="send")
    assert type(failure) is AgentRuntimeDeliveryUncertainError
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "send"
    assert detail.reason == "unknown"
    assert detail.diagnostic_owner == "task_workflow_handoff"


@pytest.mark.parametrize(
    ("backend", "expected_type", "expected_reason"),
    [
        (
            ClineRemoteAttachmentRejectedError(),
            AgentRuntimeConfigurationRejectedError,
            "configuration_rejected",
        ),
        (ClineRemoteAttachmentUnavailableError(), AgentRuntimeUnavailableError, "connect_failed"),
    ],
)
def test_attachment_boundaries_carry_their_reasons(
    backend: ClineSdkBackendError, expected_type: type, expected_reason: str
) -> None:
    failure = classify_backend_failure(backend, operation="connect")
    assert type(failure) is expected_type
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "connect"
    assert detail.reason == expected_reason


def test_the_not_attached_bridge_refusal_carries_its_reason() -> None:
    failure = classify_backend_failure(ClineBridgeProtocolError("not_attached"), operation="start")
    assert type(failure) is AgentRuntimeUnavailableError
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "start"
    assert detail.reason == "not_attached"


def test_a_qualified_protocol_reason_is_interpolated_and_carried() -> None:
    failure = classify_backend_failure(ClineBridgeProtocolError("invalid_params"), operation="send")
    assert type(failure) is AgentRuntimeConfigurationRejectedError
    assert "('invalid_params')" in str(failure)
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "invalid_params"


def test_an_unrecognized_protocol_reason_is_never_interpolated() -> None:
    backend = ClineBridgeProtocolError("totally_unknown_reason")
    failure = classify_backend_failure(backend, operation="send")
    assert type(failure) is AgentRuntimeConfigurationRejectedError
    assert "totally_unknown_reason" not in str(failure)
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "unknown"


def test_a_qualified_connect_code_keeps_its_message_and_reason() -> None:
    backend = ClineSdkOperationRejectedError("hub_connect_failed")
    failure = classify_backend_failure(backend, operation="enqueue")
    assert type(failure) is AgentRuntimeUnavailableError
    assert "'hub_connect_failed'" in str(failure)
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "enqueue"
    assert detail.reason == "connect_failed"


def test_an_observed_timeout_is_never_erased_by_an_unknown_effect() -> None:
    backend = ClineSdkOperationRejectedError("hub_connect_timeout")
    failure = classify_backend_failure(backend, operation="send")
    # The unproven effectful send stays conservatively uncertain...
    assert type(failure) is AgentRuntimeUncertainOutcomeError
    # ...while the observed timeout reason is carried, never unknown.
    detail = failure.failure_detail
    assert detail is not None
    assert detail.reason == "connect_timeout"
    assert "'hub_connect_timeout'" in str(failure)


def test_an_observed_command_timeout_maps_on_a_non_enqueue_operation() -> None:
    backend = ClineSdkOperationRejectedError("hub_command_timeout")
    failure = classify_backend_failure(backend, operation="send")
    assert type(failure) is AgentRuntimeUncertainOutcomeError
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "command_timeout"


def test_a_shape_valid_unknown_code_is_never_interpolated_or_mapped() -> None:
    backend = ClineSdkOperationRejectedError("totally_unknown_code")
    failure = classify_backend_failure(backend, operation="send")
    # The unproven-effect classification is unchanged...
    assert type(failure) is AgentRuntimeUncertainOutcomeError
    # ...but the unrecognized code never enters any message and the reason
    # degrades to ``unknown``.
    assert "totally_unknown_code" not in str(failure)
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "unknown"


def test_an_unrecognized_code_on_a_pure_read_degrades_the_same_way() -> None:
    backend = ClineSdkOperationRejectedError("totally_unknown_code")
    failure = classify_backend_failure(backend, operation="get")
    assert type(failure) is AgentRuntimeTransportError
    assert "totally_unknown_code" not in str(failure)
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "unknown"


def test_a_positive_admission_refusal_keeps_its_reason() -> None:
    backend = ClineSdkOperationRejectedError("run_admission_rejected")
    failure = classify_backend_failure(backend, operation="enqueue")
    assert type(failure) is AgentRuntimeUnavailableError
    detail = failure.failure_detail
    assert detail is not None and detail.reason == "run_admission_rejected"


def test_a_malformed_backend_evidence_value_degrades_without_raising() -> None:
    backend = ClineBackendUncertainOutcomeError(
        admission_stage="HUB-EVIL-STAGE with spaces",
        admission_reason="EVIL-REASON-SENTINEL",
        diagnostic_owner="EVIL-OWNER-SENTINEL",
    )
    assert backend.admission_stage == "unknown"
    assert backend.admission_reason == "unknown"
    assert backend.diagnostic_owner == "task_workflow_handoff"
    assert "HUB-EVIL-STAGE" not in repr(backend)


def test_a_malformed_owner_value_degrades_without_raising() -> None:
    backend = ClineBackendUncertainOutcomeError(diagnostic_owner={"deep": "junk"})  # type: ignore[arg-type]
    assert backend.diagnostic_owner == "task_workflow_handoff"
    failure = classify_backend_failure(backend, operation="send")
    detail = failure.failure_detail
    assert detail is not None and detail.diagnostic_owner == "task_workflow_handoff"
