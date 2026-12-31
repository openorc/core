"""Deterministic tests for the scoped admission-diagnostic context and the
bounded ``runtime_admission_uncertain`` warning (issue #564).

The warning is ordinary selective operational logging on the calling thread;
its safety contract is structural: only closed machine vocabularies and the
bound safe identifiers may appear, unfamiliar values degrade to ``unknown``,
and the scoped context is always reset. No collector, no durable events, and
no workflow authority.
"""

from __future__ import annotations

import logging
import uuid

import pytest

from openorc.observability import (
    admission_diagnostic_context,
    admission_diagnostic_context_snapshot,
    emit_runtime_admission_uncertain,
)

_WORKSPACE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_CLAIM_ID = uuid.uuid4()
_RECEIPT_ID = uuid.uuid4()


def _uncertain_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record for record in caplog.records if "runtime_admission_uncertain" in record.getMessage()
    ]


def test_the_scoped_context_binds_and_resets_around_the_admission_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    assert admission_diagnostic_context_snapshot() is None
    with admission_diagnostic_context(
        workspace_id=str(_WORKSPACE_ID),
        task_id=str(_TASK_ID),
        operation="planning_revise_dispatch",
        send_claim_id=str(_CLAIM_ID),
        receipt_id=str(_RECEIPT_ID),
    ):
        assert admission_diagnostic_context_snapshot() is not None
        emit_runtime_admission_uncertain(
            stage="command_pending", reason="command_timeout", elapsed_ms=12.4
        )
    assert admission_diagnostic_context_snapshot() is None

    warnings = _uncertain_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert f"workspace_id={_WORKSPACE_ID}" in message
    assert f"task_id={_TASK_ID}" in message
    assert "operation=planning_revise_dispatch" in message
    assert f"send_claim_id={_CLAIM_ID}" in message
    assert f"receipt_id={_RECEIPT_ID}" in message
    assert "stage=command_pending" in message
    assert "reason=command_timeout" in message
    assert "elapsed_ms=12" in message
    record = warnings[0]
    assert record.__dict__["openorc.runtime_admission_stage"] == "command_pending"
    assert record.__dict__["openorc.runtime_admission_reason"] == "command_timeout"
    assert record.__dict__["openorc.runtime_admission_elapsed_ms"] == 12
    assert record.__dict__["openorc.send_claim_id"] == str(_CLAIM_ID)
    assert record.__dict__["openorc.detached_turn_receipt_id"] == str(_RECEIPT_ID)


def test_the_scoped_context_resets_on_failure() -> None:
    with (
        pytest.raises(RuntimeError),
        admission_diagnostic_context(
            workspace_id=str(_WORKSPACE_ID),
            task_id=str(_TASK_ID),
            operation="planning_initial_dispatch",
            send_claim_id=str(_CLAIM_ID),
            receipt_id=str(_RECEIPT_ID),
        ),
    ):
        raise RuntimeError
    assert admission_diagnostic_context_snapshot() is None


def test_unfamiliar_stage_and_reason_degrade_to_unknown(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING)
    emit_runtime_admission_uncertain(
        stage="HUB-EVIL-STAGE with spaces", reason="EVIL-REASON-SENTINEL", elapsed_ms=-3.0
    )
    # Non-string values (malformed JSON shapes) degrade without raising.
    emit_runtime_admission_uncertain(stage=["hub_acquire"], reason={"deep": "junk"}, elapsed_ms=1.0)  # type: ignore[arg-type]

    warnings = _uncertain_warnings(caplog)
    assert len(warnings) == 2
    for record in warnings:
        message = record.getMessage()
        assert "stage=unknown" in message
        assert "reason=unknown" in message
        for sentinel in ("HUB-EVIL-STAGE", "EVIL-REASON-SENTINEL", "hub_acquire", "deep"):
            assert sentinel not in str(record.__dict__)
    assert "elapsed_ms=0" in warnings[0].getMessage()
    assert "elapsed_ms=1" in warnings[1].getMessage()


def test_an_unbound_context_reports_unknown_identifiers_without_leaking(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    assert admission_diagnostic_context_snapshot() is None
    emit_runtime_admission_uncertain(stage="bridge_lost", reason=None, elapsed_ms=250.6)

    warnings = _uncertain_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "workspace_id=unknown" in message
    assert "task_id=unknown" in message
    assert "operation=unknown" in message
    assert "send_claim_id=unknown" in message
    assert "receipt_id=unknown" in message
    assert "stage=bridge_lost" in message
    assert "reason=unknown" in message
    record = warnings[0].__dict__
    assert "openorc.send_claim_id" not in record
    assert "openorc.detached_turn_receipt_id" not in record
    assert record["openorc.runtime_admission_stage"] == "bridge_lost"
    assert record["openorc.runtime_admission_reason"] == "unknown"
    assert record["openorc.runtime_admission_elapsed_ms"] == 251


def test_the_optional_attempt_identity_is_carried_under_its_own_fields(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The committed attempt's OWN kind label and id ride their own bounded
    fields (issue #612) — a bootstrap claim is never reshaped into a send
    claim — and the receipt stays the positively recorded one."""
    caplog.set_level(logging.WARNING)
    with admission_diagnostic_context(
        workspace_id=str(_WORKSPACE_ID),
        task_id=str(_TASK_ID),
        operation="planning_bootstrap_prepare",
        receipt_id=str(_RECEIPT_ID),
        attempt_kind="planning_bootstrap_claim",
        attempt_id=str(_CLAIM_ID),
    ):
        emit_runtime_admission_uncertain(
            stage="command_pending", reason="connect_timeout", elapsed_ms=7.6
        )

    warnings = _uncertain_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "attempt_kind=planning_bootstrap_claim" in message
    assert f"attempt_id={_CLAIM_ID}" in message
    assert f"receipt_id={_RECEIPT_ID}" in message
    # The optional send-claim identity is absent and honestly renders unknown.
    assert "send_claim_id=unknown" in message
    record = warnings[0]
    assert record.__dict__["openorc.original_attempt_kind"] == "planning_bootstrap_claim"
    assert record.__dict__["openorc.original_attempt_id"] == str(_CLAIM_ID)
    assert record.__dict__["openorc.detached_turn_receipt_id"] == str(_RECEIPT_ID)
    assert "openorc.send_claim_id" not in record.__dict__


def test_malformed_attempt_identity_fields_are_dropped(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING)
    with admission_diagnostic_context(
        workspace_id=str(_WORKSPACE_ID),
        task_id=str(_TASK_ID),
        operation="session_initialization",
        attempt_kind="EVIL-KIND-SENTINEL",
        attempt_id="not-a-uuid-at-all",
    ):
        emit_runtime_admission_uncertain(stage="bridge_lost", reason=None, elapsed_ms=1.0)

    warnings = _uncertain_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "attempt_kind" not in message
    assert "attempt_id" not in message
    record = warnings[0]
    assert "openorc.original_attempt_kind" not in record.__dict__
    assert "openorc.original_attempt_id" not in record.__dict__
