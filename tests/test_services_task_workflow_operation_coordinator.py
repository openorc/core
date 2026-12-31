"""Tests for the F5b Level 2 operational-failure handoff coordinator (#262).

Deterministic and fake-backed: the coordinator's persistence reads are
substituted with recording fakes, the Level 2 triage service is injected as a
recording double, and Level 1 is a scripted closure that records into the
collector before failing. No live Postgres, Valkey, GitHub, or Cline is
touched; F4's own persistence, policy, taxonomy, and race suites are reused
rather than re-run.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeConfigurationRejectedError,
    AgentRuntimeDeliveryUncertainError,
    AgentRuntimeFailureDetail,
    AgentRuntimeProtocolFailureError,
    AgentRuntimeTimeoutError,
    AgentRuntimeTransportError,
    AgentRuntimeUnavailableError,
    AgentSessionNotFoundError,
)
from openorc.adapters.cline.hub_observation import DetachedTurnObservationSourceError
from openorc.adapters.github import (
    GitHubOutcomeUncertainError,
    GitHubTransportUncertainError,
)
from openorc.domain.connections import WorkflowRole
from openorc.domain.events import WorkflowEventType
from openorc.domain.executions import ExecutionStatus
from openorc.domain.operational_failures import (
    FailureEffectEvidence,
    GitHubMergeOperation,
    ImplementationAuthorizationPresentationOperation,
    OperationalFailureAttempt,
    OperationalFailureCode,
    OperationalFailureSourceKind,
    OriginalAttemptKind,
    PRAuthorizationPresentationOperation,
    canonical_failure_subject,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.reviews import ReviewOutcome
from openorc.domain.send_claims import TaskRuntimeSendClaimKind, TaskRuntimeSendClaimStatus
from openorc.domain.tasks import TaskPlanningBootstrapStage, TaskStatus
from openorc.services import task_operational_failure_triage as triage_module
from openorc.services import task_workflow_operation_coordinator as coordinator
from openorc.services.errors import (
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    StaleOperationError,
)
from openorc.services.operation_attempt_evidence import (
    InvocationAttemptEvidence,
    RuntimeFailureAnnotations,
)
from openorc.services.pull_request_merge import MergeRequestSendUncertainError
from openorc.services.task_authorized_retry_submission import (
    AuthorizedRetrySubmissionOutcome,
)
from openorc.services.task_operational_failure_triage import (
    DispositionKind,
    NoOpReason,
    OperationalFailureDisposition,
)
from openorc.services.task_workflow_operation_coordinator import (
    _classify_failure_code,
    coordinate_task_workflow_operation,
)

_WORKSPACE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000001")
_TASK_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000002")
_PROFILE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000003")
_PAYLOAD_TOKEN = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000004")
_POST_CLAIM_TOKEN = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000005")
_CLAIM_TOKEN = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000006")
_CLAIM_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000007")
_ITERATION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000008")
_EXECUTION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000009")
_ORIGINAL_EXECUTION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000a")
_ATTEMPT_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000b")
_EPISODE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000c")
_PLAN_REVISION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000d")


def _runtime_failure(inner: Exception, outer: type[Exception]) -> Exception:
    """Build an application error with the normalized runtime cause chained."""
    try:
        try:
            raise inner
        except Exception as cause:
            raise outer("the operation failed operationally") from cause
    except Exception as error:  # noqa: BLE001 - test scaffolding
        return error


def _unavailable_failure() -> Exception:
    return _runtime_failure(
        AgentRuntimeUnavailableError("unavailable before any effect"),
        ExternalOperationFailedError,
    )


def _timeout_failure() -> Exception:
    return _runtime_failure(
        AgentRuntimeTimeoutError("deadline exceeded"),
        ExternalOperationUncertainError,
    )


@dataclass
class RecordingTriage:
    """Recording triage double standing in for the F4 disposition service."""

    calls: list[dict[str, Any]] = field(default_factory=list)
    result: OperationalFailureDisposition | None = None
    error: Exception | None = None

    def __call__(self, pool: Any, **kwargs: Any) -> OperationalFailureDisposition:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        assert self.result is not None
        return self.result

    @property
    def call_count(self) -> int:
        return len(self.calls)


def _blocked_disposition() -> OperationalFailureDisposition:
    return OperationalFailureDisposition(kind=DispositionKind.BLOCKED)


def _stale_no_op_disposition() -> OperationalFailureDisposition:
    return OperationalFailureDisposition(kind=DispositionKind.NO_OP, no_op_reason=NoOpReason.STALE)


def _retry_authorized_disposition() -> OperationalFailureDisposition:
    return OperationalFailureDisposition(kind=DispositionKind.RETRY_AUTHORIZED)


def _patch_persistence(
    monkeypatch: pytest.MonkeyPatch,
    *,
    bootstrap_evidence: Any = None,
    with_bootstrap: bool = False,
    claim: Any = None,
    with_claim: bool = False,
    iteration: Any = None,
    with_iteration: bool = False,
    execution: Any = None,
    with_execution: bool = False,
    bound_attempt: Any = None,
    episode: Any = None,
    events: list[Any] | None = None,
) -> None:
    """Substitute the coordinator's focused durable reads with fakes."""
    if with_bootstrap:
        monkeypatch.setattr(
            coordinator.task_records,
            "get_task_planning_bootstrap_evidence",
            lambda _pool, *, task_id: bootstrap_evidence,
        )
    if with_claim:
        monkeypatch.setattr(
            coordinator.send_claim_records,
            "get_task_runtime_send_claim",
            lambda _pool, *, claim_id: claim,
        )
    if with_iteration:
        monkeypatch.setattr(
            coordinator.review_records,
            "get_review_iteration",
            lambda _pool, *, review_iteration_id: iteration,
        )
    if with_execution:
        monkeypatch.setattr(
            coordinator.execution_records,
            "get_execution",
            lambda _pool, *, execution_id: execution,
        )
    monkeypatch.setattr(
        coordinator.failure_records,
        "find_operational_failure_attempt_by_resulting_execution",
        lambda _pool, *, resulting_execution_id: bound_attempt,
    )
    monkeypatch.setattr(
        coordinator.failure_records,
        "get_operational_failure_episode",
        lambda _pool, *, episode_id: episode,
    )
    monkeypatch.setattr(
        triage_module.event_records,
        "find_events_by_subject",
        lambda _pool, **_kwargs: list(events or []),
    )


def _coordinate(
    *,
    level_one: Any,
    triage: RecordingTriage,
    expected_status: TaskStatus = TaskStatus.IMPLEMENTING,
    retry_submission: Any = None,
) -> None:
    coordinate_task_workflow_operation(
        object(),  # type: ignore[arg-type]
        expected_status=expected_status,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_PAYLOAD_TOKEN,
        invoke_level_one=level_one,
        triage=triage,
        retry_submission=retry_submission,
    )


def _fake_claim(**overrides: Any) -> Any:
    facts: dict[str, Any] = {
        "id": _CLAIM_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "kind": TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
        "status": TaskRuntimeSendClaimStatus.KNOWN_NON_DELIVERY,
        "outcome": {"failure_kind": "runtime_pre_effect"},
        "review_iteration_id": None,
        "owner_gate_id": None,
        "subject_head_sha": None,
    }
    facts.update(overrides)
    from types import SimpleNamespace

    return SimpleNamespace(**facts)


def _fake_iteration(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _ITERATION_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "outcome": None,
        "plan_revision_id": _PLAN_REVISION_ID,
        "task_pull_request_id": None,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _fake_execution(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _EXECUTION_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "status": ExecutionStatus.FAILED_TRANSIENT,
        "review_iteration_id": None,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _fake_failed_event() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        event_type=WorkflowEventType.EXECUTION_FAILED,
        context={"failure_kind": "runtime_pre_effect"},
    )


def _fake_started_event() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(event_type=WorkflowEventType.EXECUTION_STARTED, context={})


def _fake_attempt() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        id=_ATTEMPT_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        episode_id=_EPISODE_ID,
        resulting_execution_id=_EXECUTION_ID,
    )


def _fake_episode() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        original_attempt_kind=OriginalAttemptKind.EXECUTION,
        original_attempt_id=_ORIGINAL_EXECUTION_ID,
        subject={"workspace_id": str(_WORKSPACE_ID), "task_id": str(_TASK_ID)},
    )


# --- classification matrix (type-only, no text parsing) -----------------------


def test_the_runtime_taxonomy_classifies_into_the_closed_code_vocabulary() -> None:
    cases = [
        (
            AgentRuntimeConfigurationRejectedError,
            OperationalFailureCode.RUNTIME_CONFIGURATION_REJECTED,
        ),
        (AgentRuntimeUnavailableError, OperationalFailureCode.RUNTIME_UNAVAILABLE),
        (AgentRuntimeTimeoutError, OperationalFailureCode.RUNTIME_TIMEOUT),
        (AgentRuntimeDeliveryUncertainError, OperationalFailureCode.RUNTIME_DELIVERY_UNCERTAIN),
        (AgentSessionNotFoundError, OperationalFailureCode.AGENT_SESSION_LOST),
        (AgentRuntimeTransportError, OperationalFailureCode.RUNTIME_TRANSPORT),
        (AgentRuntimeProtocolFailureError, OperationalFailureCode.RUNTIME_PROTOCOL),
    ]
    for runtime_type, expected_code in cases:
        error = _runtime_failure(runtime_type("safe"), ExternalOperationFailedError)
        assert _classify_failure_code(error) is expected_code


def test_the_application_types_and_the_unknown_fallback_classify() -> None:
    assert (
        _classify_failure_code(ExternalOperationFailedError("known failure"))
        is OperationalFailureCode.EXTERNAL_OPERATION_FAILED
    )
    assert _classify_failure_code(StaleOperationError("moved on")) is OperationalFailureCode.UNKNOWN
    assert _classify_failure_code(TypeError("unexpected")) is OperationalFailureCode.UNKNOWN


# --- invocation-local correlation ---------------------------------------------


def test_a_success_is_a_transparent_passthrough_for_both_representative_roles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage()
    invocations: list[InvocationAttemptEvidence] = []

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        invocations.append(evidence)

    _coordinate(level_one=level_one, triage=triage)
    _coordinate(
        level_one=level_one,
        triage=triage,
        expected_status=TaskStatus.PLANNING,
    )

    assert triage.call_count == 0
    assert len(invocations) == 2
    assert invocations[0].current_task_token is _PAYLOAD_TOKEN
    assert invocations[0].latest_identity is None


def test_a_pre_claim_failure_with_another_invocations_outstanding_iteration_is_never_triaged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The review finding's exact scenario: a duplicate invocation fails at
    # attachment, before it produced any durable identity, while an earlier
    # invocation's unfinalized ReviewIteration is still durably outstanding.
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, iteration=_fake_iteration(), with_iteration=True)
    error = _unavailable_failure()

    def level_one(_evidence: InvocationAttemptEvidence) -> None:
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=level_one,
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    assert triage.call_count == 0
    assert excinfo.value is error


def test_workflow_semantic_errors_propagate_without_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    error = StaleOperationError("the operation addressed state that has moved on")

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(StaleOperationError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 0
    assert excinfo.value is error


# --- bootstrap currentness and phase-specific families -------------------------


def _bootstrap_prepare_level_one(evidence: InvocationAttemptEvidence) -> None:
    evidence.record_task_token(_POST_CLAIM_TOKEN)
    evidence.record_attempt(
        family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=_CLAIM_TOKEN,
        phase="planning_bootstrap_prepare",
    )
    raise _unavailable_failure()


def test_a_prepare_phase_failure_reaches_triage_with_the_post_claim_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        bootstrap_evidence=None,
        with_bootstrap=True,
    )
    # The stage evidence is read through the same helper; substitute the
    # unset-stage row this invocation's claim produced.
    from types import SimpleNamespace

    monkeypatch.setattr(
        coordinator.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda _pool, *, task_id: SimpleNamespace(claim_token=_CLAIM_TOKEN, stage=None),
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_POST_CLAIM_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_prepare",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=level_one,
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    assert triage.call_count == 1
    call = triage.calls[0]
    assert call["expected_state_token"] is _POST_CLAIM_TOKEN
    assert call["expected_status"] is TaskStatus.PLANNING
    assert call["expected_current_owner_gate_id"] is None
    operation = call["operation"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE
    assert operation.original_attempt_kind is OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM
    assert operation.original_attempt_id is _CLAIM_TOKEN
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    report = call["report"]
    assert report.error_code is OperationalFailureCode.RUNTIME_UNAVAILABLE
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error
    assert excinfo.value is error


def test_a_transition_phase_failure_reports_the_transition_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    from types import SimpleNamespace

    monkeypatch.setattr(
        coordinator.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda _pool, *, task_id: SimpleNamespace(
            claim_token=_CLAIM_TOKEN, stage=TaskPlanningBootstrapStage.PREPARED
        ),
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_POST_CLAIM_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_prepare",
        )
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_transition",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION
    assert operation.original_attempt_id is _CLAIM_TOKEN
    assert triage.calls[0]["expected_state_token"] is _POST_CLAIM_TOKEN
    assert excinfo.value is error


def test_an_initial_plan_dispatch_failure_after_bootstrap_reports_the_send_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, claim=_fake_claim(), with_claim=True)
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_POST_CLAIM_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_prepare",
        )
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=_CLAIM_ID,
            phase="initial_plan_dispatch",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH
    assert operation.original_attempt_id is _CLAIM_ID
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    assert operation.subject["workspace_id"] == str(_WORKSPACE_ID)
    assert triage.calls[0]["expected_state_token"] is _POST_CLAIM_TOKEN
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_an_uncertain_attachment_failure_reports_pre_effect_evidence_and_its_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #508: an uncertain runtime-attachment outcome is a proven
    non-delivery of the turn (the attachment precedes registration and
    admission), so the claim's committed ``known_nondelivery`` fact carries
    the positive pre-effect evidence while the typed uncertainty keeps its
    own error code for F4's disposition."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, claim=_fake_claim(), with_claim=True)
    error = ExternalOperationUncertainError(
        "the outcome of the cline runtime attachment is unknown"
    )

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=_CLAIM_ID,
            phase="initial_plan_dispatch",
        )
        raise error

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_UNCERTAIN
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert triage.calls[0]["report"].reporting_attempt_id == _CLAIM_ID
    assert excinfo.value is error


def test_an_uncertain_send_outcome_stays_effect_unclassified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        claim=_fake_claim(status=TaskRuntimeSendClaimStatus.CLAIMED),
        with_claim=True,
    )
    error = _timeout_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=_CLAIM_ID,
            phase="initial_plan_dispatch",
        )
        raise error

    with pytest.raises(Exception) as excinfo:  # noqa: PT011 - exact type asserted below
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.RUNTIME_TIMEOUT
    assert report.effect_evidence is FailureEffectEvidence.EFFECT_UNCLASSIFIED
    assert excinfo.value is error


def test_a_known_failed_claim_classifies_the_observed_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The issue #502 terminal-failure claim form: a committed
    ``known_failed`` claim is the positive durable fact of the admitted
    turn's observed terminal failure — never a pre-effect proof and never
    the settled contradiction."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        claim=_fake_claim(
            status=TaskRuntimeSendClaimStatus.KNOWN_FAILED,
            outcome={"failure_kind": "observed_run_failure"},
        ),
        with_claim=True,
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=_CLAIM_ID,
            phase="initial_plan_dispatch",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.KNOWN_FAILED
    assert excinfo.value is error


def test_a_settled_claim_fails_closed_without_triage(monkeypatch: pytest.MonkeyPatch) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        claim=_fake_claim(status=TaskRuntimeSendClaimStatus.SETTLED),
        with_claim=True,
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=_CLAIM_ID,
            phase="initial_plan_dispatch",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 0
    assert excinfo.value is error


def test_f4s_blocked_disposition_is_authoritative_and_nothing_further_applies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    invocations: list[int] = []
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        invocations.append(1)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    assert len(invocations) == 1  # Level 1 is never replayed by the coordinator.
    assert excinfo.value is error


def test_a_stale_no_op_disposition_is_authoritative(monkeypatch: pytest.MonkeyPatch) -> None:
    triage = RecordingTriage(result=_stale_no_op_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1  # No second triage, no extra block.
    assert excinfo.value is error


def test_an_authorized_retry_is_recorded_but_never_consumed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_retry_authorized_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    invocations: list[int] = []
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        invocations.append(1)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    # F5c owns the additional implementation attempt; the coordinator records
    # the disposition and never consumes the authorization or replays Level 1.
    assert triage.call_count == 1
    assert len(invocations) == 1
    assert excinfo.value is error


def _authorized_retry_attempt() -> OperationalFailureAttempt:
    return OperationalFailureAttempt(
        id=_ATTEMPT_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        episode_id=_EPISODE_ID,
        ordinal=1,
        source_kind=OperationalFailureSourceKind.ORIGINAL,
        source_attempt_id=_EXECUTION_ID,
        error_code=OperationalFailureCode.RUNTIME_UNAVAILABLE,
        not_before=_NOW,
        resulting_execution_id=None,
        consumed_at=None,
        created_at=_NOW,
    )


class RecordingRetrySubmission:
    """Recording AuthorizedRetrySubmission double with scripted outcomes."""

    def __init__(
        self,
        outcome: AuthorizedRetrySubmissionOutcome = (
            AuthorizedRetrySubmissionOutcome.ACCEPTED_FOR_DELIVERY
        ),
        error: Exception | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self._outcome = outcome
        self._error = error

    def submit(self, **kwargs: Any) -> AuthorizedRetrySubmissionOutcome:
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error
        return self._outcome


def test_a_retry_authorized_disposition_arranges_one_f1_retry_after_the_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F12: the committed RETRY_AUTHORIZED disposition's one post-commit F1
    handoff carries the exact authorized attempt, the Level 1-established
    currentness seed, and the reporting family — and the original error still
    propagates unchanged."""
    attempt = _authorized_retry_attempt()
    triage = RecordingTriage(
        result=OperationalFailureDisposition(
            kind=DispositionKind.RETRY_AUTHORIZED, retry_attempt=attempt
        )
    )
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    submission = RecordingRetrySubmission()
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, retry_submission=submission)

    # Exactly one arrangement with the exact authorized attempt identity, the
    # accountable Profile, and the currentness seed Level 1 established.
    assert len(submission.calls) == 1
    arranged = submission.calls[0]
    assert arranged["workspace_id"] == _WORKSPACE_ID
    assert arranged["task_id"] == _TASK_ID
    assert arranged["profile_id"] == _PROFILE_ID
    assert arranged["retry_attempt_id"] == _ATTEMPT_ID
    assert arranged["expected_state_token"] == _PAYLOAD_TOKEN
    assert arranged["family"] is PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
    # The arrangement never replays Level 1, never consumes the
    # authorization, and never masks the original failure.
    assert triage.call_count == 1
    assert excinfo.value is error


def test_a_failed_retry_arrangement_never_masks_the_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused, failed, or uncertain F12 submission is contained: the
    original Level 1 failure still propagates and nothing is replayed."""
    attempt = _authorized_retry_attempt()
    triage = RecordingTriage(
        result=OperationalFailureDisposition(
            kind=DispositionKind.RETRY_AUTHORIZED, retry_attempt=attempt
        )
    )
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    submission = RecordingRetrySubmission(error=RuntimeError("the seam exploded"))
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, retry_submission=submission)

    assert len(submission.calls) == 1  # attempted exactly once, never replayed
    assert excinfo.value is error


def test_a_blocked_disposition_arranges_no_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only a committed RETRY_AUTHORIZED disposition arranges the F12 handoff."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    submission = RecordingRetrySubmission()
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, retry_submission=submission)

    assert submission.calls == []
    assert excinfo.value is error


def test_a_triage_failure_preserves_the_original_error(monkeypatch: pytest.MonkeyPatch) -> None:
    triage = RecordingTriage(error=ConflictError("the triage composition failed"))
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert excinfo.value is error


def test_a_prior_authorized_retry_execution_reports_the_episodes_original_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        execution=_fake_execution(),
        with_execution=True,
        bound_attempt=_fake_attempt(),
        episode=_fake_episode(),
        events=[_fake_failed_event()],
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    # The episode's original Execution identity is retained; the reported
    # attempt is the durably authorized one and the effect row is the exact
    # bound retry Execution.
    assert operation.original_attempt_id is _ORIGINAL_EXECUTION_ID
    report = triage.calls[0]["report"]
    assert report.reporting_attempt_kind.value == "prior_authorized"
    assert report.reporting_attempt_id is _ATTEMPT_ID
    assert report.effect_attempt_id is _EXECUTION_ID
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_an_unbound_execution_failure_reports_the_original_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        execution=_fake_execution(),
        with_execution=True,
        events=[_fake_failed_event()],
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    assert operation.original_attempt_id is _EXECUTION_ID
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    assert operation.subject["task_id"] == str(_TASK_ID)
    report = triage.calls[0]["report"]
    assert report.reporting_attempt_kind.value == "original"
    assert report.effect_attempt_id is None
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_a_running_execution_stays_effect_unclassified(monkeypatch: pytest.MonkeyPatch) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        execution=_fake_execution(status=ExecutionStatus.RUNNING),
        with_execution=True,
    )
    error = _timeout_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(Exception) as excinfo:  # noqa: PT011 - exact type asserted below
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.EFFECT_UNCLASSIFIED
    assert excinfo.value is error


def test_a_known_failed_execution_without_pre_effect_proof_stays_known_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        execution=_fake_execution(),
        with_execution=True,
        events=[],  # The corroborating runtime-pre-effect event is absent.
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.KNOWN_FAILED
    assert excinfo.value is error


def test_the_pre_effect_evidence_survives_tied_audit_timestamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tied audit commit timestamps make the newest-first subject-event
    ordering ambiguous: the evidence lookup scans the attempt's bounded
    window and finds the exact ``execution_failed`` event even when the
    started event sits above it."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(
        monkeypatch,
        execution=_fake_execution(),
        with_execution=True,
        events=[
            _fake_started_event(),
            _fake_failed_event(),
        ],
    )
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_a_review_iteration_failure_reports_the_iteration_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, iteration=_fake_iteration(), with_iteration=True)
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
            original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
            original_attempt_id=_ITERATION_ID,
            phase="planning_review_dispatch",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
    assert operation.original_attempt_kind is OriginalAttemptKind.REVIEW_ITERATION
    assert operation.original_attempt_id is _ITERATION_ID
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    assert operation.subject["review_iteration_id"] == str(_ITERATION_ID)
    assert triage.calls[0]["expected_status"] is TaskStatus.PLANNING
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.RUNTIME_UNAVAILABLE
    assert report.effect_evidence is FailureEffectEvidence.EFFECT_UNCLASSIFIED
    assert excinfo.value is error


def test_an_evidence_resolution_failure_never_replaces_the_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_persistence(monkeypatch, execution=_fake_execution(), with_execution=True)

    def failing_read(_pool: Any, *, execution_id: UUID) -> None:
        raise RuntimeError("the evidence read failed")

    monkeypatch.setattr(coordinator.execution_records, "get_execution", failing_read)
    error = _unavailable_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    # The original Level 1 exception object propagates unchanged and F4 is
    # never called without verified evidence.
    assert excinfo.value is error
    assert triage.call_count == 0


# --- F5d (issue #267): the exact-head merge family's consumed-attempt handoff.

_NOW = datetime(2026, 11, 3, 12, 0, 0, tzinfo=UTC)
_OTHER_WORKSPACE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000ff")
_MERGE_ATTEMPT_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000a1")
_MERGE_EPISODE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000a2")
_MERGE_GATE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000a3")
_MERGE_PR_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000a4")


def _merge_consumed_attempt(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _MERGE_ATTEMPT_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "episode_id": _MERGE_EPISODE_ID,
        "ordinal": 1,
        "consumed_at": _NOW,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _merge_episode() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        id=_MERGE_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=GitHubMergeOperation.EXACT_HEAD_MERGE,
        original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
        original_attempt_id=_MERGE_GATE_ID,
        subject={
            "owner_gate_id": str(_MERGE_GATE_ID),
            "task_pull_request_id": str(_MERGE_PR_ID),
            "expected_head_sha": "a" * 40,
        },
        escalated_task_block_id=None,
    )


def _patch_merge_attempt(monkeypatch: pytest.MonkeyPatch, attempt: Any, episode: Any) -> None:
    monkeypatch.setattr(
        coordinator.failure_records,
        "get_operational_failure_attempt",
        lambda _pool, *, attempt_id: attempt if attempt_id == _MERGE_ATTEMPT_ID else None,
    )
    monkeypatch.setattr(
        coordinator.failure_records,
        "get_operational_failure_episode",
        lambda _pool, *, episode_id: episode if episode_id == _MERGE_EPISODE_ID else None,
    )


def test_a_merge_retry_send_uncertainty_reports_the_consumed_attempt_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_merge_attempt(monkeypatch, _merge_consumed_attempt(), _merge_episode())
    chained = GitHubTransportUncertainError("the transport failed transiently")
    error = MergeRequestSendUncertainError("the outcome of the merge send is unknown")
    error.__cause__ = chained

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=GitHubMergeOperation.EXACT_HEAD_MERGE,
            original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
            original_attempt_id=_MERGE_ATTEMPT_ID,
            effect_attempt_id=_MERGE_ATTEMPT_ID,
            phase="merge_retry_send",
        )
        raise error

    with pytest.raises(MergeRequestSendUncertainError) as excinfo:
        _coordinate(
            level_one=level_one, triage=triage, expected_status=TaskStatus.WAITING_FOR_OWNER
        )

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    report = triage.calls[0]["report"]
    assert triage.calls[0]["expected_status"] is TaskStatus.WAITING_FOR_OWNER
    assert operation.family is GitHubMergeOperation.EXACT_HEAD_MERGE
    assert operation.original_attempt_kind is OriginalAttemptKind.MERGE_DECISION_GATE
    assert operation.original_attempt_id == _MERGE_GATE_ID
    assert report.reporting_attempt_kind is OperationalFailureSourceKind.PRIOR_AUTHORIZED
    assert report.reporting_attempt_id == _MERGE_ATTEMPT_ID
    assert report.effect_attempt_id == _MERGE_ATTEMPT_ID
    assert report.error_code is OperationalFailureCode.EXTERNAL_TRANSPORT_UNAVAILABLE
    assert report.effect_evidence is FailureEffectEvidence.EFFECT_UNCLASSIFIED
    assert dict(report.diagnostic_context)["merge_mutation_attempted"] is True
    assert excinfo.value is error


def test_a_merge_retry_plain_uncertainty_never_produces_the_transport_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_merge_attempt(monkeypatch, _merge_consumed_attempt(), _merge_episode())
    error = ExternalOperationUncertainError("a pre-send read condition")

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=GitHubMergeOperation.EXACT_HEAD_MERGE,
            original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
            original_attempt_id=_MERGE_ATTEMPT_ID,
            effect_attempt_id=_MERGE_ATTEMPT_ID,
            phase="merge_retry_preflight",
        )
        raise error

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(
            level_one=level_one, triage=triage, expected_status=TaskStatus.WAITING_FOR_OWNER
        )

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_UNCERTAIN
    assert dict(report.diagnostic_context)["merge_mutation_attempted"] is False
    assert excinfo.value is error


def test_a_merge_retry_unexpected_exception_keeps_the_unknown_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_merge_attempt(monkeypatch, _merge_consumed_attempt(), _merge_episode())
    error = RuntimeError("an unexpected durable-state invariant failure")

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=GitHubMergeOperation.EXACT_HEAD_MERGE,
            original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
            original_attempt_id=_MERGE_ATTEMPT_ID,
            effect_attempt_id=_MERGE_ATTEMPT_ID,
            phase="merge_retry_send",
        )
        raise error

    with pytest.raises(RuntimeError) as excinfo:
        _coordinate(
            level_one=level_one, triage=triage, expected_status=TaskStatus.WAITING_FOR_OWNER
        )

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.UNKNOWN
    assert excinfo.value is error


def test_a_merge_retry_report_fails_closed_without_the_consumption_stamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_merge_attempt(monkeypatch, _merge_consumed_attempt(consumed_at=None), _merge_episode())
    error = MergeRequestSendUncertainError("the outcome of the merge send is unknown")

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=GitHubMergeOperation.EXACT_HEAD_MERGE,
            original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
            original_attempt_id=_MERGE_ATTEMPT_ID,
            effect_attempt_id=_MERGE_ATTEMPT_ID,
            phase="merge_retry_send",
        )
        raise error

    with pytest.raises(MergeRequestSendUncertainError) as excinfo:
        _coordinate(
            level_one=level_one, triage=triage, expected_status=TaskStatus.WAITING_FOR_OWNER
        )

    # Only the failure of an actually consumed attempt is reportable.
    assert triage.call_count == 0
    assert excinfo.value is error


def test_a_merge_retry_report_fails_closed_on_a_foreign_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_merge_attempt(
        monkeypatch,
        _merge_consumed_attempt(workspace_id=_OTHER_WORKSPACE_ID),
        _merge_episode(),
    )
    error = MergeRequestSendUncertainError("the outcome of the merge send is unknown")

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=GitHubMergeOperation.EXACT_HEAD_MERGE,
            original_attempt_kind=OriginalAttemptKind.MERGE_DECISION_GATE,
            original_attempt_id=_MERGE_ATTEMPT_ID,
            effect_attempt_id=_MERGE_ATTEMPT_ID,
            phase="merge_retry_send",
        )
        raise error

    with pytest.raises(MergeRequestSendUncertainError) as excinfo:
        _coordinate(
            level_one=level_one, triage=triage, expected_status=TaskStatus.WAITING_FOR_OWNER
        )

    assert triage.call_count == 0
    assert excinfo.value is error


# --- F5f: the exact-head PR-authorization presentation family ------------------

_PRESENTATION_EXECUTION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000b1")
_PRESENTATION_EPISODE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000b2")
_PRESENTATION_ATTEMPT_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000b3")


def _transport_uncertain_failure() -> Exception:
    """A B3/B7 read uncertainty carrying the narrow transient-transport cause."""
    error = ExternalOperationUncertainError("the outcome of the GitHub read is unknown")
    error.__cause__ = GitHubTransportUncertainError("the transport failed transiently")
    return error


def _plain_uncertain_failure() -> Exception:
    """A B3/B7 read uncertainty without a transient-transport cause (e.g. a 5xx)."""
    error = ExternalOperationUncertainError("the outcome of the GitHub read is unknown")
    error.__cause__ = GitHubOutcomeUncertainError("the response was not interpretable")
    return error


def _succeeded_execution(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _PRESENTATION_EXECUTION_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "status": ExecutionStatus.SUCCEEDED,
        "review_iteration_id": None,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _pre_gate_task(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _TASK_ID,
        "workspace_id": _WORKSPACE_ID,
        "status": TaskStatus.IMPLEMENTING,
        "current_owner_gate_id": None,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _presentation_episode() -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        id=_PRESENTATION_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=(
            PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION
        ),
        original_attempt_kind=OriginalAttemptKind.EXECUTION,
        original_attempt_id=_PRESENTATION_EXECUTION_ID,
        subject={
            "workspace_id": str(_WORKSPACE_ID),
            "task_id": str(_TASK_ID),
            "execution_id": str(_PRESENTATION_EXECUTION_ID),
        },
        escalated_task_block_id=None,
    )


def _consumed_presentation_attempt(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _PRESENTATION_ATTEMPT_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "episode_id": _PRESENTATION_EPISODE_ID,
        "ordinal": 1,
        "consumed_at": _NOW,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _patch_presentation_reads(
    monkeypatch: pytest.MonkeyPatch,
    *,
    execution: Any = None,
    task: Any = None,
    attempt: Any = None,
    episode: Any = None,
) -> None:
    """Substitute the presentation resolver's focused durable reads with fakes."""
    monkeypatch.setattr(
        coordinator.execution_records,
        "get_execution",
        lambda _pool, *, execution_id: execution if execution_id == execution.id else None,
    )
    monkeypatch.setattr(
        coordinator.task_records,
        "get_task",
        lambda _pool, *, task_id: task if task is not None and task_id == _TASK_ID else None,
    )
    monkeypatch.setattr(
        coordinator.failure_records,
        "get_operational_failure_attempt",
        lambda _pool, *, attempt_id: (
            attempt if attempt is not None and attempt_id == attempt.id else None
        ),
    )
    monkeypatch.setattr(
        coordinator.failure_records,
        "get_operational_failure_episode",
        lambda _pool, *, episode_id: (
            episode if episode is not None and episode_id == episode.id else None
        ),
    )


def _presentation_level_one(error: Exception) -> Any:
    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_PAYLOAD_TOKEN)
        evidence.record_attempt(
            family=PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_PRESENTATION_EXECUTION_ID,
            phase="pr_authorization_presentation",
        )
        raise error

    return level_one


def test_a_presentation_failure_after_a_successful_execution_reaches_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A successful E6 followed by a GitHub transport failure in E7 reports
    truthful E7 evidence through the presentation family — never a false E6
    failure, never a stranded Task."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(monkeypatch, execution=_succeeded_execution(), task=_pre_gate_task())
    error = _transport_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=_presentation_level_one(error), triage=triage)

    assert triage.call_count == 1
    call = triage.calls[0]
    assert call["expected_state_token"] is _PAYLOAD_TOKEN
    assert call["expected_status"] is TaskStatus.IMPLEMENTING
    assert call["expected_current_owner_gate_id"] is None
    operation = call["operation"]
    assert (
        operation.family
        is PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION
    )
    assert operation.original_attempt_kind is OriginalAttemptKind.EXECUTION
    assert operation.original_attempt_id == _PRESENTATION_EXECUTION_ID
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    report = call["report"]
    assert report.reporting_attempt_kind is OperationalFailureSourceKind.ORIGINAL
    assert report.reporting_attempt_id == _PRESENTATION_EXECUTION_ID
    assert report.effect_attempt_id is None
    assert report.error_code is OperationalFailureCode.EXTERNAL_TRANSPORT_UNAVAILABLE
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_a_presentation_failure_with_plain_uncertainty_keeps_the_unsupported_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interpretable-response read uncertainty (e.g. a 5xx) never produces
    the retry-eligible transport code; the report still reaches F4, which
    escalates it."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(monkeypatch, execution=_succeeded_execution(), task=_pre_gate_task())
    error = _plain_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError):
        _coordinate(level_one=_presentation_level_one(error), triage=triage)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_UNCERTAIN
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED


def test_a_presentation_failure_with_a_known_provider_failure_keeps_the_known_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A known provider failure at the B3/B7 reads is a triage-applicable
    known-failure report whose code can never be retry-eligible."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(monkeypatch, execution=_succeeded_execution(), task=_pre_gate_task())
    error = ExternalOperationFailedError("GitHub rejected the source read")

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(level_one=_presentation_level_one(error), triage=triage)

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_FAILED
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED


def test_a_presentation_failure_after_the_effect_applied_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A moved-on Task (the gate installed) means the report no longer
    addresses outstanding pre-gate work: no triage, no episode."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(
        monkeypatch,
        execution=_succeeded_execution(),
        task=_pre_gate_task(status=TaskStatus.WAITING_FOR_OWNER),
    )
    error = _transport_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=_presentation_level_one(error), triage=triage)

    assert triage.call_count == 0
    assert excinfo.value is error


def test_a_presentation_report_on_a_foreign_scope_execution_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(
        monkeypatch,
        execution=_succeeded_execution(workspace_id=_OTHER_WORKSPACE_ID),
        task=_pre_gate_task(),
    )
    error = _transport_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=_presentation_level_one(error), triage=triage)

    assert triage.call_count == 0
    assert excinfo.value is error


def test_an_e6_family_report_over_the_same_succeeded_execution_still_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The execution families' SUCCEEDED-contradiction check stays exactly
    intact: the same successful Execution reported as an E6 failure is still
    rejected, while the presentation family's report over it is accepted."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(monkeypatch, execution=_succeeded_execution(), task=_pre_gate_task())
    error = _transport_uncertain_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_PRESENTATION_EXECUTION_ID,
            phase="authorized_implementation_execution",
        )
        raise error

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=level_one, triage=triage)

    assert triage.call_count == 0
    assert excinfo.value is error


def _presentation_retry_level_one(error: Exception) -> Any:
    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_attempt(
            family=PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=_PRESENTATION_ATTEMPT_ID,
            effect_attempt_id=_PRESENTATION_ATTEMPT_ID,
            phase="pr_authorization_retry_presentation",
        )
        raise error

    return level_one


def test_a_presentation_retry_failure_reports_the_consumed_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A consumed F4-authorized re-presentation's operational failure reports
    the episode's original Execution identity with PRIOR_AUTHORIZED
    provenance through the consumed attempt's own binding."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(
        monkeypatch,
        execution=_succeeded_execution(),
        task=_pre_gate_task(),
        attempt=_consumed_presentation_attempt(),
        episode=_presentation_episode(),
    )
    error = _transport_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=_presentation_retry_level_one(error), triage=triage)

    assert triage.call_count == 1
    operation = triage.calls[0]["operation"]
    report = triage.calls[0]["report"]
    assert (
        operation.family
        is PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION
    )
    assert operation.original_attempt_kind is OriginalAttemptKind.EXECUTION
    assert operation.original_attempt_id == _PRESENTATION_EXECUTION_ID
    assert report.reporting_attempt_kind is OperationalFailureSourceKind.PRIOR_AUTHORIZED
    assert report.reporting_attempt_id == _PRESENTATION_ATTEMPT_ID
    assert report.effect_attempt_id == _PRESENTATION_ATTEMPT_ID
    assert report.error_code is OperationalFailureCode.EXTERNAL_TRANSPORT_UNAVAILABLE
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert dict(report.diagnostic_context)["presentation_retry_attempt_consumed"] is True
    assert excinfo.value is error


def test_a_presentation_retry_failure_without_the_consumption_stamp_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_presentation_reads(
        monkeypatch,
        execution=_succeeded_execution(),
        task=_pre_gate_task(),
        attempt=_consumed_presentation_attempt(consumed_at=None),
        episode=_presentation_episode(),
    )
    error = _transport_uncertain_failure()

    with pytest.raises(ExternalOperationUncertainError) as excinfo:
        _coordinate(level_one=_presentation_retry_level_one(error), triage=triage)

    # Only the failure of an actually consumed attempt is reportable.
    assert triage.call_count == 0
    assert excinfo.value is error


# --- issue #336: the exact-plan implementation-authorization presentation -----

_IMPL_PRESENTATION_ITERATION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-0000000000c1")


def _accepted_clearance_iteration(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _IMPL_PRESENTATION_ITERATION_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "outcome": ReviewOutcome.ACCEPTED,
        "plan_revision_id": _PLAN_REVISION_ID,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _planning_pre_gate_task(**overrides: Any) -> Any:
    from types import SimpleNamespace

    facts: dict[str, Any] = {
        "id": _TASK_ID,
        "workspace_id": _WORKSPACE_ID,
        "status": TaskStatus.PLANNING,
        "current_owner_gate_id": None,
        "current_plan_revision_id": _PLAN_REVISION_ID,
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _patch_implementation_presentation_reads(
    monkeypatch: pytest.MonkeyPatch,
    *,
    iteration: Any = None,
    task: Any = None,
) -> None:
    """Substitute the exact-plan presentation resolver's focused durable reads."""
    monkeypatch.setattr(
        coordinator.review_records,
        "get_review_iteration",
        lambda _pool, *, review_iteration_id: (
            iteration if iteration is not None and review_iteration_id == iteration.id else None
        ),
    )
    monkeypatch.setattr(
        coordinator.task_records,
        "get_task",
        lambda _pool, *, task_id: task if task is not None and task_id == task.id else None,
    )


def _implementation_presentation_level_one(error: Exception) -> Any:
    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_PAYLOAD_TOKEN)
        evidence.record_attempt(
            family=ImplementationAuthorizationPresentationOperation.EXACT_PLAN_IMPLEMENTATION_AUTHORIZATION_PRESENTATION,
            original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
            original_attempt_id=_IMPL_PRESENTATION_ITERATION_ID,
            phase="implementation_authorization_presentation",
        )
        raise error

    return level_one


def test_an_implementation_presentation_failure_reaches_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A detected exact-plan gate-presentation failure after the committed
    accepted review reports truthful evidence through the presentation's own
    family — the accepted iteration is the durable attribution identity, and
    the report is never a silent stranding of the accepted review."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_implementation_presentation_reads(
        monkeypatch, iteration=_accepted_clearance_iteration(), task=_planning_pre_gate_task()
    )
    error = ExternalOperationFailedError("the presentation reconciliation failed")

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=_implementation_presentation_level_one(error),
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    assert triage.call_count == 1
    call = triage.calls[0]
    assert call["expected_state_token"] is _PAYLOAD_TOKEN
    assert call["expected_status"] is TaskStatus.PLANNING
    assert call["expected_current_owner_gate_id"] is None
    operation = call["operation"]
    expected_family = (  # noqa: E501
        ImplementationAuthorizationPresentationOperation.EXACT_PLAN_IMPLEMENTATION_AUTHORIZATION_PRESENTATION
    )
    assert operation.family is expected_family
    assert operation.original_attempt_kind is OriginalAttemptKind.REVIEW_ITERATION
    assert operation.original_attempt_id == _IMPL_PRESENTATION_ITERATION_ID
    # The constructed subject satisfies F4's own canonicalization contract.
    canonical_failure_subject(dict(operation.subject))
    report = call["report"]
    assert report.reporting_attempt_kind is OperationalFailureSourceKind.ORIGINAL
    assert report.reporting_attempt_id == _IMPL_PRESENTATION_ITERATION_ID
    assert report.effect_attempt_id is None
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_an_implementation_presentation_failure_after_the_e3c_settlement_reaches_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #507: the mediated E3c settlement's ``waiting_for_owner``
    pre-gate state with its settled gate's pointer cleared is the report's
    equally current committed evidence — the settlement's accepted iteration
    stays the durable attribution identity and the failure is triaged
    instead of stranding the accepted plan without its next gate."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_implementation_presentation_reads(
        monkeypatch,
        iteration=_accepted_clearance_iteration(),
        task=_planning_pre_gate_task(status=TaskStatus.WAITING_FOR_OWNER),
    )
    error = ExternalOperationFailedError("the presentation reconciliation failed")

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=_implementation_presentation_level_one(error),
            triage=triage,
            expected_status=TaskStatus.WAITING_FOR_OWNER,
        )

    assert triage.call_count == 1
    call = triage.calls[0]
    assert call["expected_state_token"] is _PAYLOAD_TOKEN
    assert call["expected_status"] is TaskStatus.WAITING_FOR_OWNER
    assert call["expected_current_owner_gate_id"] is None
    assert excinfo.value is error


def test_an_implementation_presentation_failure_over_a_changes_requested_iteration_is_never_triaged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The presentation family's episode root is the finalized ACCEPTED
    iteration only: an incoherent recorded identity fails closed without
    triaging — the review family's own checks stay exactly intact."""
    triage = RecordingTriage(result=_blocked_disposition())
    _patch_implementation_presentation_reads(
        monkeypatch,
        iteration=_accepted_clearance_iteration(outcome=ReviewOutcome.CHANGES_REQUESTED),
        task=_planning_pre_gate_task(),
    )
    error = ExternalOperationFailedError("the presentation reconciliation failed")

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=_implementation_presentation_level_one(error),
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    assert triage.call_count == 0
    assert excinfo.value is error


# --- the session-resume dispatch family (F8g, issues #292/#509) ------------------


_RESUME_RECORD_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000e")


def _fake_resume_record(**overrides: Any) -> Any:
    from types import SimpleNamespace

    from openorc.domain.intents import TaskResumeIntentStatus

    facts: dict[str, Any] = {
        "id": _RESUME_RECORD_ID,
        "workspace_id": _WORKSPACE_ID,
        "task_id": _TASK_ID,
        "task_agent_session_id": UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000f"),
        "status": TaskResumeIntentStatus.NON_DELIVERED,
        "routing": {"operation": "implementation_execution"},
    }
    facts.update(overrides)
    return SimpleNamespace(**facts)


def _patch_resume_record(monkeypatch: pytest.MonkeyPatch, record: Any) -> None:
    monkeypatch.setattr(
        coordinator.intent_records,
        "get_task_resume_intent",
        lambda _pool, *, task_resume_intent_id: record,
    )


def _session_resume_level_one(error: BaseException) -> Any:
    from openorc.domain.intents import TaskResumeIntentStatus  # noqa: F401 - parity with service

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_PAYLOAD_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.SESSION_RESUME,
            original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
            original_attempt_id=_RESUME_RECORD_ID,
            phase="session_resume_dispatch",
        )
        raise error

    return level_one


def test_a_session_resume_non_delivery_reaches_triage(monkeypatch: pytest.MonkeyPatch) -> None:
    """A proven pre-effect resume-dispatch refusal reports under the record's
    own SESSION_RESUME family with the committed non-delivery evidence — the
    omitted family is wired (issue #509) and escalates through F4's standard
    fallback."""
    from openorc.domain.intents import TaskResumeIntentStatus

    record = _fake_resume_record(status=TaskResumeIntentStatus.NON_DELIVERED)
    _patch_resume_record(monkeypatch, record)
    triage = RecordingTriage(result=_blocked_disposition())
    error = ExternalOperationFailedError(
        "the session-resume observation registration was refused before any admission"
    )

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _coordinate(
            level_one=_session_resume_level_one(error),
            triage=triage,
            expected_status=TaskStatus.IMPLEMENTING,
        )

    assert triage.call_count == 1
    call = triage.calls[0]
    assert call["expected_state_token"] is _PAYLOAD_TOKEN
    assert call["expected_status"] is TaskStatus.IMPLEMENTING
    operation = call["operation"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.SESSION_RESUME
    assert operation.original_attempt_kind is OriginalAttemptKind.OWNER_CONTROL_INTENT
    assert operation.original_attempt_id == record.id
    canonical_failure_subject(dict(operation.subject))
    report = call["report"]
    assert report.reporting_attempt_kind is OperationalFailureSourceKind.ORIGINAL
    assert report.reporting_attempt_id == record.id
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_FAILED
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED
    assert excinfo.value is error


def test_an_uncertain_resume_admission_stays_effect_unclassified(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An uncertain admission leaves the record conservatively dispatched:
    the report keeps the truthful unclassified evidence and the uncertain
    code, and F4 escalates it."""
    from openorc.domain.intents import TaskResumeIntentStatus

    record = _fake_resume_record(status=TaskResumeIntentStatus.DISPATCHED)
    _patch_resume_record(monkeypatch, record)
    triage = RecordingTriage(result=_blocked_disposition())
    error = ExternalOperationUncertainError(
        "the outcome of the session-resume admission is unknown"
    )

    with pytest.raises(ExternalOperationUncertainError):
        _coordinate(
            level_one=_session_resume_level_one(error),
            triage=triage,
            expected_status=TaskStatus.IMPLEMENTING,
        )

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_UNCERTAIN
    assert report.effect_evidence is FailureEffectEvidence.EFFECT_UNCLASSIFIED


def test_a_terminal_resumed_turn_failure_reports_known_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A record whose resumed run already reached its truthful terminal
    ``failed`` outcome reports post-effect ``KNOWN_FAILED`` evidence."""
    from openorc.domain.intents import TaskResumeIntentStatus

    record = _fake_resume_record(status=TaskResumeIntentStatus.FAILED)
    _patch_resume_record(monkeypatch, record)
    triage = RecordingTriage(result=_blocked_disposition())
    error = ExternalOperationFailedError("the session-resume admission was refused")

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(
            level_one=_session_resume_level_one(error),
            triage=triage,
            expected_status=TaskStatus.IMPLEMENTING,
        )

    assert triage.call_count == 1
    report = triage.calls[0]["report"]
    assert report.effect_evidence is FailureEffectEvidence.KNOWN_FAILED


def test_a_settled_resume_record_fails_closed_without_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settled record means the resumed turn's result was durably
    processed by its original workflow owner: no failure report about the
    dispatch is current, so the evidence resolution fails closed."""
    from openorc.domain.intents import TaskResumeIntentStatus

    record = _fake_resume_record(status=TaskResumeIntentStatus.SETTLED)
    _patch_resume_record(monkeypatch, record)
    triage = RecordingTriage(result=_blocked_disposition())
    error = ExternalOperationFailedError("the session-resume admission was refused")

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(
            level_one=_session_resume_level_one(error),
            triage=triage,
            expected_status=TaskStatus.IMPLEMENTING,
        )

    assert triage.call_count == 0


def test_a_foreign_scope_resume_record_fails_closed_without_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openorc.domain.intents import TaskResumeIntentStatus

    record = _fake_resume_record(
        status=TaskResumeIntentStatus.NON_DELIVERED,
        workspace_id=UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000010"),
    )
    _patch_resume_record(monkeypatch, record)
    triage = RecordingTriage(result=_blocked_disposition())
    error = ExternalOperationFailedError("the session-resume admission was refused")

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(
            level_one=_session_resume_level_one(error),
            triage=triage,
            expected_status=TaskStatus.IMPLEMENTING,
        )

    assert triage.call_count == 0


# --- bounded runtime-failure diagnostics on the shared handoff (issue #612) ----


def _runtime_failure_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if "task_workflow_runtime_failure" in record.getMessage()
    ]


def _detailed_handoff_failure() -> Exception:
    return _runtime_failure(
        AgentRuntimeUnavailableError(
            "unavailable before any effect",
            failure_detail=AgentRuntimeFailureDetail(
                operation="connect",
                reason="connect_failed",
                elapsed_ms=812.4,
                diagnostic_owner="task_workflow_handoff",
            ),
        ),
        ExternalOperationFailedError,
    )


def _detailed_admission_owned_failure() -> Exception:
    return _runtime_failure(
        AgentRuntimeDeliveryUncertainError(
            "the enqueue outcome is unknown whether it took effect",
            failure_detail=AgentRuntimeFailureDetail(
                operation="command_pending",
                reason="connect_timeout",
                elapsed_ms=95,
                diagnostic_owner="runtime_admission_warning",
            ),
        ),
        ExternalOperationUncertainError,
    )


def _bootstrap_level_one(error: Exception) -> Any:
    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_POST_CLAIM_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_prepare",
        )
        raise error

    return level_one


def test_the_shared_warning_carries_identifiers_and_handoff_owned_detail(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A verified bootstrap-prepare failure carries the exact identifiers, the
    failing call's role/initialization annotations, and the handoff-owned
    detail — in the warning AND the TaskBlock diagnostic context."""
    caplog.set_level(logging.WARNING)
    from types import SimpleNamespace

    monkeypatch.setattr(
        coordinator.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda _pool, *, task_id: SimpleNamespace(claim_token=_CLAIM_TOKEN, stage=None),
    )
    triage = RecordingTriage(result=_blocked_disposition())
    error = _detailed_handoff_failure()

    def level_one(evidence: InvocationAttemptEvidence) -> None:
        evidence.record_task_token(_POST_CLAIM_TOKEN)
        evidence.record_attempt(
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=_CLAIM_TOKEN,
            phase="planning_bootstrap_prepare",
        )
        # The exact failing call's annotations are bound at the call
        # boundary and snapshot for the escaping failure.
        with evidence.runtime_establishment_scope(
            role=WorkflowRole.REVIEWER, runtime_context="session_initialization"
        ):
            raise error

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(level_one=level_one, triage=triage, expected_status=TaskStatus.PLANNING)

    assert triage.call_count == 1
    warnings = _runtime_failure_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "task_workflow_runtime_failure" in message
    assert f"workspace_id={_WORKSPACE_ID}" in message
    assert f"task_id={_TASK_ID}" in message
    assert "operation=planning_bootstrap_prepare" in message
    assert "attempt_kind=planning_bootstrap_claim" in message
    assert f"attempt_id={_CLAIM_TOKEN}" in message
    assert "workflow_role=reviewer" in message
    assert "runtime_context=session_initialization" in message
    assert "runtime_stage=connect" in message
    assert "runtime_reason=connect_failed" in message
    assert "runtime_elapsed_ms=812" in message
    record = warnings[0]
    assert record.__dict__["openorc.workspace_id"] == str(_WORKSPACE_ID)
    assert record.__dict__["openorc.original_attempt_kind"] == "planning_bootstrap_claim"
    assert record.__dict__["openorc.workflow_role"] == "reviewer"
    assert record.__dict__["openorc.runtime_context"] == "session_initialization"
    assert record.__dict__["openorc.runtime_failure_stage"] == "connect"
    assert record.__dict__["openorc.runtime_failure_reason"] == "connect_failed"
    assert record.__dict__["openorc.runtime_failure_elapsed_ms"] == 812
    # The report's diagnostic context carries the same bounded fields.
    context = dict(triage.calls[0]["report"].diagnostic_context)
    assert context["runtime_stage"] == "connect"
    assert context["runtime_reason"] == "connect_failed"
    assert context["runtime_elapsed_ms"] == 812
    assert context["workflow_role"] == "reviewer"
    assert context["runtime_context"] == "session_initialization"
    assert context["phase"] == "planning_bootstrap_prepare"


def test_admission_owned_detail_stays_in_the_block_but_not_in_the_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """When the #564 admission warning already owns the evidence, the shared
    warning stays identifiers-only while the TaskBlock still carries the
    detail — the same stage/reason is never logged twice."""
    caplog.set_level(logging.WARNING)
    from types import SimpleNamespace

    monkeypatch.setattr(
        coordinator.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda _pool, *, task_id: SimpleNamespace(claim_token=_CLAIM_TOKEN, stage=None),
    )
    triage = RecordingTriage(result=_blocked_disposition())
    error = _detailed_admission_owned_failure()

    with pytest.raises(ExternalOperationUncertainError):
        _coordinate(
            level_one=_bootstrap_level_one(error),
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    warnings = _runtime_failure_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert f"workspace_id={_WORKSPACE_ID}" in message
    assert f"task_id={_TASK_ID}" in message
    assert "runtime_stage" not in message
    assert "runtime_reason" not in message
    assert "runtime_elapsed_ms" not in message
    context = dict(triage.calls[0]["report"].diagnostic_context)
    assert context["runtime_stage"] == "command_pending"
    assert context["runtime_reason"] == "connect_timeout"
    assert context["runtime_elapsed_ms"] == 95


def test_unknown_detail_and_absent_annotations_degrade_to_identifiers(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A runtime failure with no positive detail and no recorded annotations
    produces the identifiers-only warning and the historical context shape."""
    caplog.set_level(logging.WARNING)
    from types import SimpleNamespace

    monkeypatch.setattr(
        coordinator.task_records,
        "get_task_planning_bootstrap_evidence",
        lambda _pool, *, task_id: SimpleNamespace(claim_token=_CLAIM_TOKEN, stage=None),
    )
    triage = RecordingTriage(result=_blocked_disposition())
    error = _unavailable_failure()

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(
            level_one=_bootstrap_level_one(error),
            triage=triage,
            expected_status=TaskStatus.PLANNING,
        )

    warnings = _runtime_failure_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert f"workspace_id={_WORKSPACE_ID}" in message
    assert "runtime_stage" not in message
    assert "runtime_reason" not in message
    assert "workflow_role" not in message
    context = dict(triage.calls[0]["report"].diagnostic_context)
    assert set(context) == {"error_type", "phase"}


def test_an_unverified_identity_never_emits_the_shared_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    _patch_persistence(monkeypatch, bootstrap_evidence=None, with_bootstrap=True)
    triage = RecordingTriage(result=_blocked_disposition())
    error = _detailed_handoff_failure()

    with pytest.raises(ExternalOperationFailedError):
        _coordinate(level_one=_bootstrap_level_one(error), triage=triage)

    assert triage.call_count == 0
    assert _runtime_failure_warnings(caplog) == []


# --- the establishment-scope annotation snapshot (issue #612) -----------------


def test_the_failing_call_annotations_survive_scope_cleanup_once() -> None:
    evidence = InvocationAttemptEvidence()
    with (
        pytest.raises(RuntimeError),
        evidence.runtime_establishment_scope(
            role=WorkflowRole.REVIEWER, runtime_context="session_initialization"
        ),
    ):
        raise RuntimeError("the establishment failed")
    annotations = evidence.consume_failure_annotations()
    assert annotations.workflow_role is WorkflowRole.REVIEWER
    assert annotations.runtime_context == "session_initialization"
    # Consumed at most once: the slot is cleared on read.
    assert evidence.consume_failure_annotations() == RuntimeFailureAnnotations()


def test_a_later_failing_call_replaces_and_never_inherits_annotations() -> None:
    evidence = InvocationAttemptEvidence()
    with (
        pytest.raises(RuntimeError),
        evidence.runtime_establishment_scope(
            role=WorkflowRole.REVIEWER, runtime_context="session_initialization"
        ),
    ):
        raise RuntimeError("the reviewer establishment failed")
    # A later Producer-only workspace-preparation call binds its own scope:
    # the role is recorded without the initialization label, and its
    # failure replaces — never inherits — the pending annotations.
    with (
        pytest.raises(RuntimeError),
        evidence.runtime_establishment_scope(role=WorkflowRole.PRODUCER),
    ):
        raise RuntimeError("the workspace preparation failed")
    annotations = evidence.consume_failure_annotations()
    assert annotations.workflow_role is WorkflowRole.PRODUCER
    assert annotations.runtime_context is None
    assert evidence.consume_failure_annotations() == RuntimeFailureAnnotations()


def test_a_normal_scope_exit_snapshots_nothing() -> None:
    evidence = InvocationAttemptEvidence()
    with evidence.runtime_establishment_scope(role=WorkflowRole.PRODUCER):
        pass
    assert evidence.consume_failure_annotations() == RuntimeFailureAnnotations()


def test_malformed_scope_inputs_fail_closed() -> None:
    evidence = InvocationAttemptEvidence()
    with (
        pytest.raises(TypeError),
        evidence.runtime_establishment_scope(
            role="producer"  # type: ignore[arg-type]
        ),
    ):
        pass
    with (
        pytest.raises(TypeError),
        evidence.runtime_establishment_scope(
            role=WorkflowRole.PRODUCER, runtime_context="EVIL-CONTEXT-SENTINEL"
        ),
    ):
        pass


def test_a_suppressed_observation_context_never_changes_the_classification() -> None:
    """The observation-refusal path deliberately severs its chain (``raise
    ... from None`` inside its handler): the honored suppression keeps the
    classified runtime error out of the workflow walk, so the prior
    ``external_operation_failed`` code and ``effect_unclassified`` evidence
    are preserved — while the safe observation detail rides the observation
    seam's own warning (issue #612)."""
    normalized = AgentRuntimeUnavailableError(
        "unavailable before any effect",
        failure_detail=AgentRuntimeFailureDetail(
            operation="connect",
            reason="connect_failed",
            elapsed_ms=12,
            diagnostic_owner="task_workflow_handoff",
        ),
    )
    source_error = DetachedTurnObservationSourceError(
        DetachedTurnObservationSourceError.ATTACHMENT_FAILED
    )
    # The pre-fix reachable shape: the normalized error sits in the implicit
    # context of a ``from None`` raise.
    source_error.__cause__ = None
    source_error.__suppress_context__ = True
    source_error.__context__ = normalized
    refusal = ExternalOperationFailedError("the observation registration was refused")
    refusal.__cause__ = source_error
    bootstrap_error = ExternalOperationFailedError("the workspace-preparation dispatch failed")
    bootstrap_error.__cause__ = refusal

    assert (
        coordinator._classify_failure_code(bootstrap_error)
        is OperationalFailureCode.EXTERNAL_OPERATION_FAILED
    )
    assert (
        coordinator._bootstrap_effect_evidence(bootstrap_error)
        is FailureEffectEvidence.EFFECT_UNCLASSIFIED
    )
