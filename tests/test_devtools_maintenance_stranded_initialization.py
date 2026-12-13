"""The controlled stranded-initialization maintenance command's own guards and
outcomes (issue #496).

Representative deterministic coverage of the maintenance command's own
behavior: the fail-closed derivation gates, the truthful outcome projection,
and the source lifecycle. The settlement seam's own classification matrix,
the persistence enumeration, the failure routing, the escalation, and the
cancellation accounting are covered by their owning suites and are never
re-proven here.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from openorc.devtools import maintenance_stranded_initialization as maintenance
from openorc.domain.connections import AdapterType
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.services.task_detached_turn_correlation import (
    TurnStatusClassification,
    TurnStatusClassificationKind,
)
from openorc.services.task_operational_failure_triage import DispositionKind

_WORKSPACE_ID = uuid4()
_TASK_ID = uuid4()
_RECEIPT_ID = uuid4()
_SESSION_ID = uuid4()
_CONNECTION_ID = uuid4()


def _candidate() -> Any:
    from openorc.domain.detached_turns import InitializationRecoveryCandidate

    return InitializationRecoveryCandidate(
        receipt_id=_RECEIPT_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=_SESSION_ID,
        connection_id=_CONNECTION_ID,
        provisional_external_session_id="ext-init-1",
        admitted_turn_reference="run-1",
    )


@dataclass
class _FakeSource:
    """The composed consultation source's seam, recorded at the boundary."""

    status_evidence: Any = object()
    consult_error: Any = None
    attach_error: Any = None
    attached: list[UUID] = field(default_factory=list)
    dropped: list[UUID] = field(default_factory=list)
    disposed: bool = False
    classifications: list[tuple[Any, str]] = field(default_factory=list)

    def attach_connection(self, *, connection_id: UUID, inputs: Any) -> None:
        if self.attach_error is not None:
            raise self.attach_error
        self.attached.append(connection_id)

    def consult_status_evidence(self, *, connection_id: UUID, external_session_id: str) -> Any:
        if self.consult_error is not None:
            raise self.consult_error
        self.classifications.append((external_session_id, external_session_id))
        return self.status_evidence

    def drop_connection(self, *, connection_id: UUID) -> None:
        self.dropped.append(connection_id)

    def dispose(self) -> None:
        self.disposed = True

    def classify_turn_statuses(
        self, evidence: Any, *, outstanding_turn_reference: str
    ) -> Any:  # pragma: no cover - the seam's own suite owns classification
        raise AssertionError("the fake source never classifies in these tests")


def _pool() -> Any:
    return cast(Any, object())


def _task(**overrides: Any) -> Any:
    from types import SimpleNamespace

    from openorc.domain.tasks import TaskStatus as _TaskStatus

    values: dict[str, Any] = {
        "id": _TASK_ID,
        "workspace_id": _WORKSPACE_ID,
        "status": _TaskStatus.PLANNING,
        "archived_at": None,
        "current_plan_revision_id": None,
    }
    status = overrides.pop("status", None)
    if status is not None and not isinstance(status, _TaskStatus):
        status = _TaskStatus(status)
    if status is not None:
        values["status"] = status
    values.update(overrides)
    return SimpleNamespace(**values)


def _evidence(claim_token: Any = None) -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(stage=None, claim_token=claim_token if claim_token else uuid4())


def _connecting_binding() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        id=_SESSION_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status=TaskSessionLifecycleStatus.CONNECTING,
    )


def _wire_derivation(
    monkeypatch: pytest.MonkeyPatch,
    *,
    task: Any,
    evidence: Any,
    candidates: list[Any],
    bindings: dict[str, Any] | None = None,
) -> None:
    monkeypatch.setattr(maintenance.task_records, "get_task", lambda pool, *, task_id: task)
    monkeypatch.setattr(
        maintenance.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda pool, *, task_id: evidence,
    )
    monkeypatch.setattr(
        maintenance.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: (bindings or {}).get(role.value),
    )
    monkeypatch.setattr(
        maintenance,
        "list_stranded_initialization_recovery_candidates",
        lambda pool, *, workspace_id, task_id: candidates,
    )


def _wire_connection(
    monkeypatch: pytest.MonkeyPatch,
    *,
    error: Exception | None = None,
) -> None:
    from types import SimpleNamespace

    connection = SimpleNamespace(adapter=AdapterType.CLINE, safe_config={})

    def _resolve(pool: Any, *, workspace_id: UUID, connection_id: UUID) -> Any:
        if error is not None:
            raise error
        return connection, SimpleNamespace(secret_value=lambda: "secret-material")

    monkeypatch.setattr(maintenance, "resolve_connection_runtime_credential", _resolve)
    monkeypatch.setattr(
        maintenance, "resolve_connection_control_endpoint", lambda config: "https://hub"
    )


def _wire_cancel_offer(monkeypatch: pytest.MonkeyPatch, *, offered: bool) -> None:
    """Wire the existing durable Cancel eligibility predicate's fresh verdict."""
    monkeypatch.setattr(maintenance, "cancellation_durably_offered", lambda pool, *, task: offered)


def test_a_full_stranded_shape_settles_and_reports_truthfully(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    classification = TurnStatusClassification(
        kind=TurnStatusClassificationKind.CLASSIFIED_FAILURE,
        receipt=None,
        disposition=SimpleDisposition(DispositionKind.BLOCKED),
    )
    monkeypatch.setattr(
        maintenance,
        "settle_status_confirmed_initialization_outcome",
        lambda *args, **kwargs: classification,
    )
    _wire_derivation(
        monkeypatch,
        task=_task(),
        evidence=_evidence(),
        candidates=[_candidate()],
        bindings={"producer": _connecting_binding(), "reviewer": _connecting_binding()},
    )
    _wire_connection(monkeypatch)
    _wire_cancel_offer(monkeypatch, offered=True)
    source = _FakeSource()

    report = maintenance.run_stranded_initialization_maintenance(
        _pool(),
        cast(Any, source),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
    )

    assert report.refusal_reason is None
    assert report.cancel_durably_offered is True
    assert "cancel durably offered: yes" in "\n".join(maintenance.format_maintenance_report(report))
    assert [outcome.kind for outcome in report.outcomes] == [
        maintenance.MaintenanceOutcomeKind.SETTLED_FAILURE
    ]
    assert report.exit_code() == 0
    assert source.attached == [_CONNECTION_ID]
    assert source.dropped == [_CONNECTION_ID]
    assert source.disposed
    assert "settled_failure" in "\n".join(maintenance.format_maintenance_report(report))


@dataclass
class SimpleDisposition:
    kind: Any


def test_each_shape_gate_refuses_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every unexpected durable shape refuses with its typed reason and
    applies nothing; nothing-stranded is the honest no-work outcome."""
    from types import SimpleNamespace

    from openorc.domain.tasks import TaskPlanningBootstrapStage

    source = _FakeSource()
    ready_binding = SimpleNamespace(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status=TaskSessionLifecycleStatus.READY,
    )
    cases: list[tuple[str, dict[str, Any]]] = [
        ("task_not_found", {"task": None, "candidates": []}),
        ("task_not_current", {"task": _task(status="cancelled"), "candidates": []}),
        ("bootstrap_not_claimed", {"task": _task(), "evidence": None, "candidates": []}),
        (
            "bootstrap_stage_moved_on",
            {
                "task": _task(),
                "evidence": SimpleNamespace(
                    stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=uuid4()
                ),
                "candidates": [],
            },
        ),
        (
            "plan_published",
            {"task": _task(current_plan_revision_id=uuid4()), "candidates": []},
        ),
        (
            "binding_not_connecting",
            {
                "task": _task(),
                "candidates": [_candidate()],
                "bindings": {"producer": ready_binding, "reviewer": ready_binding},
            },
        ),
        ("nothing_stranded", {"task": _task(), "candidates": []}),
    ]

    for expected_reason, kwargs in cases:
        _wire_derivation(
            monkeypatch,
            task=kwargs["task"] if "task" in kwargs else _task(),
            evidence=kwargs["evidence"] if "evidence" in kwargs else _evidence(),
            candidates=list(kwargs.get("candidates") or []),
            bindings=kwargs.get("bindings")
            or (
                {"producer": _connecting_binding(), "reviewer": _connecting_binding()}
                if expected_reason != "task_not_found"
                else None
            ),
        )
        _wire_cancel_offer(monkeypatch, offered=True)

        report = maintenance.run_stranded_initialization_maintenance(
            _pool(),
            cast(Any, source),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
        )

        assert report.refusal_reason == expected_reason
        assert report.outcomes == ()
        formatted = "\n".join(maintenance.format_maintenance_report(report))
        assert f"REFUSED ({expected_reason})" in formatted
        assert report.exit_code() == (0 if expected_reason == "nothing_stranded" else 1)

    assert source.attached == []
    assert source.disposed


def test_an_unresolved_or_refused_consultation_is_truthful_and_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ambiguous status evidence, an unavailable attachment, and a failed
    settlement each leave the candidate honestly unresolved and exit
    nonzero; nothing is applied."""
    refusal = maintenance.MaintenanceRefusal(
        maintenance.MaintenanceRefusalReason.TASK_NOT_FOUND, "not found"
    )
    cases = [
        (
            TurnStatusClassification(kind=TurnStatusClassificationKind.UNRESOLVED, receipt=None),
            None,
            None,
            maintenance.MaintenanceOutcomeKind.UNRESOLVED,
        ),
        (
            None,
            maintenance.DetachedTurnObservationSourceError.ATTACHMENT_FAILED,
            None,
            maintenance.MaintenanceOutcomeKind.ATTACHMENT_REFUSED,
        ),
        (
            None,
            None,
            refusal,
            maintenance.MaintenanceOutcomeKind.UNRESOLVED,
        ),
    ]
    for classification, attach_error, settlement_error, expected_kind in cases:
        if classification is not None:
            monkeypatch.setattr(
                maintenance,
                "settle_status_confirmed_initialization_outcome",
                lambda *args, _classified=classification, **kwargs: _classified,
            )
        else:

            def _raise(*args: Any, _error: Any = settlement_error, **kwargs: Any) -> Any:
                raise _error

            monkeypatch.setattr(
                maintenance,
                "settle_status_confirmed_initialization_outcome",
                _raise,
            )
        _wire_derivation(
            monkeypatch,
            task=_task(),
            evidence=_evidence(),
            candidates=[_candidate()],
            bindings={"producer": _connecting_binding(), "reviewer": _connecting_binding()},
        )
        _wire_connection(
            monkeypatch,
            error=(
                maintenance.DetachedTurnObservationSourceError(attach_error)
                if attach_error is not None
                else None
            ),
        )
        _wire_cancel_offer(monkeypatch, offered=False)
        source = _FakeSource()

        report = maintenance.run_stranded_initialization_maintenance(
            _pool(),
            cast(Any, source),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
        )

        assert [outcome.kind for outcome in report.outcomes] == [expected_kind]
        assert report.exit_code() == 1
        assert source.disposed


def test_settled_candidates_without_durable_cancel_eligibility_exit_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Successful receipt settlement alone never establishes eligibility:
    when the existing durable Cancel eligibility predicate does not freshly
    hold over the post-run state (other outstanding facts, excluded
    receipts, or a blocking composition that did not form), the report
    says so truthfully and exits nonzero."""
    classification = TurnStatusClassification(
        kind=TurnStatusClassificationKind.CLASSIFIED_FAILURE,
        receipt=None,
        disposition=SimpleDisposition(DispositionKind.BLOCKED),
    )
    monkeypatch.setattr(
        maintenance,
        "settle_status_confirmed_initialization_outcome",
        lambda *args, **kwargs: classification,
    )
    _wire_derivation(
        monkeypatch,
        task=_task(),
        evidence=_evidence(),
        candidates=[_candidate()],
        bindings={"producer": _connecting_binding(), "reviewer": _connecting_binding()},
    )
    _wire_connection(monkeypatch)
    _wire_cancel_offer(monkeypatch, offered=False)
    source = _FakeSource()

    report = maintenance.run_stranded_initialization_maintenance(
        _pool(),
        cast(Any, source),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
    )

    assert [outcome.kind for outcome in report.outcomes] == [
        maintenance.MaintenanceOutcomeKind.SETTLED_FAILURE
    ]
    assert report.cancel_durably_offered is False
    assert report.exit_code() == 1
    formatted = "\n".join(maintenance.format_maintenance_report(report))
    assert "cancel durably offered: NO" in formatted


def test_the_command_line_is_the_exact_internal_identity_only() -> None:
    args = maintenance._parse_args(
        ["--workspace-id", str(_WORKSPACE_ID), "--task-id", str(_TASK_ID)]
    )
    assert args.workspace_id == _WORKSPACE_ID
    assert args.task_id == _TASK_ID
    with pytest.raises(SystemExit):
        maintenance._parse_args(["--workspace-id", "not-a-uuid", "--task-id", str(_TASK_ID)])
    with pytest.raises(SystemExit):
        maintenance._parse_args(["--workspace-id", str(_WORKSPACE_ID)])
