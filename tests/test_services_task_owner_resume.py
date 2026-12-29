"""Focused F8g Owner Resume tests (issue #292).

The authorization boundary's guard/refusal behavior and atomic composition,
the continuation's one-shot claim and proven pre-dispatch supersession, the
dispatch outcome classifications (definite non-delivery, interrupted turn,
uncertainty), and the representative implementation routing. Database
constraint behavior is proven by the integration-marked suite.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest

from openorc.adapters.agent_runtime.detached import AgentTurnAdmission
from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeError,
    AgentRuntimeInterruptedTurnError,
    AgentRuntimeUncertainOutcomeError,
    AgentSessionNotFoundError,
)
from openorc.adapters.agent_runtime.instructions import RESUMPTION_INSTRUCTION
from openorc.domain.blocks import TaskBlock, TaskBlockReason
from openorc.domain.connections import WorkflowRole
from openorc.domain.detached_turns import (
    SETTLEMENT_INTERRUPTED_TURN,
    SETTLEMENT_OUTCOME_LABEL_KEY,
    SETTLEMENT_OUTCOME_SEQUENCE_KEY,
    SETTLEMENT_VALIDATED_RESULT,
    TaskDetachedTurnReceipt,
    TaskDetachedTurnReceiptStatus,
)
from openorc.domain.executions import Execution, ExecutionStatus
from openorc.domain.gates import OwnerGate, OwnerGateStatus, OwnerGateType
from openorc.domain.intents import (
    TaskInterruptIntent,
    TaskInterruptIntentStatus,
    TaskResumeIntent,
    TaskResumeIntentStatus,
)
from openorc.domain.operational_failures import OriginalAttemptKind
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.reviews import (
    ReviewIteration,
    ReviewLoop,
    ReviewLoopPurpose,
    ReviewLoopStatus,
)
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.domain.tasks import Task, TaskPlanningBootstrapStage, TaskStatus
from openorc.persistence.gates import OwnerGateResolution, OwnerGateResolutionOutcome
from openorc.persistence.pool import DatabasePool
from openorc.services import task_owner_resume as resume_module
from openorc.services.errors import (
    ConflictError,
    ObservationRegistrationRefusedError,
    StaleOperationError,
)
from openorc.services.task_owner_resume import (
    SessionResumeOutcomeKind,
    dispatch_authorized_task_resume,
    dispose_refused_resume_submission,
    resume_task_after_abort,
)

_WORKSPACE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_SESSION_ID = uuid.uuid4()
_EXTERNAL_SESSION_ID = "cline-session-1"
_BLOCK_ID = uuid.uuid4()
_GATE_ID = uuid.uuid4()
_OWNER_PROFILE_ID = uuid.uuid4()
_STATE_TOKEN = uuid.uuid4()
_EXECUTION_ID = uuid.uuid4()

_NOW = datetime(2026, 11, 9, 12, 0, 0, tzinfo=UTC)
_POOL = cast(DatabasePool, None)


def _task(*, status: TaskStatus = TaskStatus.BLOCKED, token: Any = _STATE_TOKEN) -> Task:
    return Task(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=uuid.uuid4(),
        github_issue_id=123,
        github_issue_number=7,
        status=status,
        archived_at=None,
        queued_at=None,
        canonical_feature_branch=None,
        state_token=token,
        current_plan_revision_id=None,
        current_owner_gate_id=None,
        source_requirements_fingerprint="a" * 64,
        created_at=_NOW,
        updated_at=_NOW,
    )


def _session() -> TaskAgentSession:
    return TaskAgentSession(
        id=_SESSION_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        role=WorkflowRole.PRODUCER,
        connection_id=uuid.uuid4(),
        external_session_id=_EXTERNAL_SESSION_ID,
        lifecycle_status=TaskSessionLifecycleStatus.READY,
        effective_config_snapshot={"repository_base": "/repo/base"},
        reported_provider=None,
        reported_model=None,
        reported_runtime_version=None,
        initialized_at=_NOW,
        ended_at=None,
        created_at=_NOW,
        updated_at=_NOW,
    )


def _gate() -> OwnerGate:
    return OwnerGate(
        id=_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        gate_type=OwnerGateType.OWNER_ABORT,
        status=OwnerGateStatus.PENDING,
        plan_revision_id=None,
        subject_head_sha=None,
        task_pull_request_id=None,
        task_block_id=_BLOCK_ID,
        decided_at=None,
        created_at=_NOW,
    )


def _block() -> TaskBlock:
    return TaskBlock(
        id=_BLOCK_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason=TaskBlockReason.OWNER_ACTION_REQUIRED,
        context={
            "control": "owner_abort",
            "target_roles": [WorkflowRole.PRODUCER.value],
            "task_agent_session_ids": [str(_SESSION_ID)],
        },
        resolved_at=None,
        created_at=_NOW,
    )


def _settled_intent() -> TaskInterruptIntent:
    return TaskInterruptIntent(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=_SESSION_ID,
        task_block_id=_BLOCK_ID,
        workflow_role=WorkflowRole.PRODUCER,
        external_session_id=_EXTERNAL_SESSION_ID,
        requested_by_profile_id=_OWNER_PROFILE_ID,
        status=TaskInterruptIntentStatus.SETTLED,
        outcome={},
        created_at=_NOW,
        updated_at=_NOW,
    )


def _running_execution() -> Execution:
    return Execution(
        id=_EXECUTION_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        producer_session_id=_SESSION_ID,
        execution_number=1,
        status=ExecutionStatus.RUNNING,
        created_at=_NOW,
        updated_at=_NOW,
    )


def _resume_record(status: TaskResumeIntentStatus) -> TaskResumeIntent:
    return TaskResumeIntent(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=_SESSION_ID,
        task_block_id=_BLOCK_ID,
        workflow_role=WorkflowRole.PRODUCER,
        external_session_id=_EXTERNAL_SESSION_ID,
        requested_by_profile_id=_OWNER_PROFILE_ID,
        status=status,
        routing={
            "control": "owner_resume",
            "operation": "implementation_execution",
            "expected_response_family": "implementation_result",
            "subject_kind": "execution",
            "subject_id": str(_EXECUTION_ID),
            "restored_status": TaskStatus.IMPLEMENTING.value,
            "authorized_state_token": str(_STATE_TOKEN),
        },
        outcome={},
        created_at=_NOW,
        updated_at=_NOW,
    )


class _RecordingCalls:
    def __init__(self) -> None:
        self.resolve: dict[str, Any] | None = None
        self.restored: dict[str, Any] | None = None
        self.created: dict[str, Any] | None = None
        self.superseded: dict[str, Any] | None = None
        self.claimed: dict[str, Any] | None = None
        self.outcomes: list[dict[str, Any]] = []
        self.record_created_record: TaskResumeIntent | None = None
        self.dispatch_factory: Any = None
        self.record_receipts: list[dict[str, Any]] = []
        self.refusals: list[dict[str, Any]] = []
        self.attaches: list[dict[str, Any]] = []


def _wire_authorization(monkeypatch: pytest.MonkeyPatch, calls: _RecordingCalls) -> None:
    from contextlib import contextmanager

    @contextmanager
    def _fake_tx(pool):
        yield pool

    monkeypatch.setattr(resume_module, "composed_transaction", _fake_tx)
    task = _task()
    monkeypatch.setattr(
        resume_module, "require_account_operational", lambda pool, *, profile_id: None
    )
    monkeypatch.setattr(
        resume_module,
        "require_workspace_task",
        lambda pool, *, profile_id, workspace_id, task_id: None,
    )
    monkeypatch.setattr(
        resume_module.task_records,
        "get_task_for_update",
        lambda pool, task_id: task if task_id == _TASK_ID else None,
    )
    monkeypatch.setattr(
        resume_module,
        "require_current_task",
        lambda pool, *, workspace_id, task_id, expected_state_token: task,
    )
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: _gate(),
    )
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _block(),
    )
    monkeypatch.setattr(
        resume_module.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: _session(),
    )
    monkeypatch.setattr(
        resume_module,
        "get_task_pull_request_for_task",
        lambda pool, *, task_id: None,
    )
    monkeypatch.setattr(
        resume_module,
        "list_task_interrupt_intents",
        lambda pool, *, task_id: [_settled_intent()],
    )
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [_running_execution()],
    )
    monkeypatch.setattr(
        resume_module.send_claim_records,
        "list_task_runtime_send_claims",
        lambda pool, *, task_id: [],
    )
    monkeypatch.setattr(
        resume_module,
        "get_task_planning_bootstrap_evidence",
        lambda pool, *, task_id: None,
    )
    monkeypatch.setattr(
        resume_module.review_records,
        "list_task_review_loops",
        lambda pool, *, task_id, status: [],
    )

    def _resolve(pool, *, owner_gate_id, outcome, expected_task_state_token):
        calls.resolve = {
            "owner_gate_id": owner_gate_id,
            "outcome": outcome,
            "expected_task_state_token": expected_task_state_token,
        }
        restored_task = _task(status=TaskStatus.IMPLEMENTING, token=uuid.uuid4())
        return OwnerGateResolution(
            outcome=OwnerGateResolutionOutcome.RESOLVED,
            gate=_gate(),
            task=restored_task,
        )

    monkeypatch.setattr(resume_module, "resolve_gate_records", _resolve)
    monkeypatch.setattr(
        resume_module,
        "require_resolution_applied",
        lambda resolution: (resolution.gate, resolution.task),
    )

    def _restore(pool, task_id, *, expected_state_token, restored_status):
        calls.restored = {
            "expected_state_token": expected_state_token,
            "restored_status": restored_status,
        }
        return _task(status=restored_status, token=uuid.uuid4())

    monkeypatch.setattr(resume_module.task_records, "restore_blocked_task_status", _restore)
    monkeypatch.setattr(
        resume_module.block_records,
        "resolve_task_block",
        lambda pool, *, task_block_id: _block(),
    )
    monkeypatch.setattr(
        resume_module.event_coordination,
        "record_owner_gate_resolved_event",
        lambda pool, **kwargs: None,
    )

    def _create(pool, **kwargs):
        calls.created = dict(kwargs)
        record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
        calls.record_created_record = record
        return record

    monkeypatch.setattr(resume_module, "create_task_resume_intent", _create)


def test_a_block_resolution_interruption_resume_authorizes_the_retained_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #537 Resume at a current BLOCK_RESOLUTION gate: the block's own
    positive exact-turn interruption evidence — no Owner Interrupt intent —
    authorizes the same guarded continuation of the retained RUNNING
    Execution through the shared prologue and composition."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    outcome = resume_task_after_abort(
        _POOL,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_ID,
        expected_state_token=_STATE_TOKEN,
    )
    assert outcome.task.status is TaskStatus.IMPLEMENTING
    assert outcome.resolved_owner_gate.id == _GATE_ID
    assert outcome.resolved_task_block.id == _BLOCK_ID
    assert calls.resolve is not None
    assert calls.resolve["outcome"] is OwnerGateStatus.APPROVED
    assert calls.restored is not None
    assert calls.restored["restored_status"] is TaskStatus.IMPLEMENTING
    assert calls.created is not None
    assert calls.created["task_agent_session_id"] == _SESSION_ID
    routing = calls.created["routing"]
    assert routing["operation"] == "implementation_execution"
    assert routing["subject_kind"] == "execution"
    assert uuid.UUID(routing["subject_id"]) == _EXECUTION_ID


def test_a_block_resolution_resume_refuses_without_positive_interruption_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A displayed Resume is an opportunity to ask, never continuation
    authority: a block whose evidence cannot positively prove the exact
    admitted turn's settled interruption refuses the whole action — nothing
    is applied, the gate stays pending, and the Task stays blocked."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: None,
    )
    with pytest.raises(ConflictError, match="does not positively prove"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None
    assert calls.created is None


def test_a_block_resolution_resume_refuses_a_foreign_interruption_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The interruption evidence is session-exact: a settled interrupted_turn
    receipt for another session never authorizes this block's continuation."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: _settled_interruption_receipt(session_id=uuid.uuid4()),
    )
    with pytest.raises(ConflictError, match="does not positively prove"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None


def test_a_block_resolution_resume_authorizes_a_non_execution_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A representative non-Execution formal family: an interrupted Reviewer
    review turn's retained unfinalized iteration resumes with the review
    result family and the guarded pre-block PLANNING status."""
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    session_id = uuid.uuid4()
    iteration_id = uuid.uuid4()
    iteration_revision_id = uuid.uuid4()
    planning_task = _task()
    object.__setattr__(planning_task, "current_plan_revision_id", iteration_revision_id)
    monkeypatch.setattr(
        resume_module,
        "require_current_task",
        lambda pool, *, workspace_id, task_id, expected_state_token: planning_task,
    )
    reviewer_session = _session()
    object.__setattr__(reviewer_session, "role", WorkflowRole.REVIEWER)
    object.__setattr__(reviewer_session, "id", session_id)
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: _block_resolution_gate(),
    )
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _interruption_block(
            session_id=session_id,
            operation_family="reviewer_review",
            original_attempt_kind="review_iteration",
            original_attempt_id=iteration_id,
            expected_family="review_result",
        ),
    )
    monkeypatch.setattr(
        resume_module.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: reviewer_session,
    )
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: (
            _settled_interruption_receipt(
                session_id=session_id,
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
                original_attempt_id=iteration_id,
                expected_family="review_result",
            )
            if receipt_id == _INTERRUPTION_RECEIPT_ID
            else None
        ),
    )
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [],
    )
    loop = ReviewLoop(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PLANNING,
        iteration_limit=3,
        status=ReviewLoopStatus.OPEN,
        closed_at=None,
        created_at=_NOW,
    )
    iteration = ReviewIteration(
        id=iteration_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=iteration_revision_id,
        task_pull_request_id=None,
        reviewed_head_sha=None,
        outcome=None,
        summary=None,
        findings=None,
        decided_at=None,
        created_at=_NOW,
    )
    monkeypatch.setattr(
        resume_module.review_records,
        "list_task_review_loops",
        lambda pool, *, task_id, status: [loop],
    )
    monkeypatch.setattr(
        resume_module.review_records,
        "list_review_loop_iterations",
        lambda pool, *, review_loop_id: [iteration],
    )
    outcome = resume_task_after_abort(
        _POOL,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_ID,
        expected_state_token=_STATE_TOKEN,
    )
    assert outcome.task.status is TaskStatus.PLANNING
    assert calls.restored is not None
    assert calls.restored["restored_status"] is TaskStatus.PLANNING
    assert calls.created is not None
    routing = calls.created["routing"]
    assert routing["operation"] == "reviewer_review"
    assert routing["expected_response_family"] == "review_result"
    assert uuid.UUID(routing["subject_id"]) == iteration_id


def test_a_block_resolution_resume_refuses_a_stale_pr_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The GitHub-authority mismatch refusal (issue #537): an interrupted PR
    review for head A after the canonical PR's reconciliation has advanced
    to head B is superseded authority — the retained iteration's
    interruption evidence may be perfectly coherent, and the Resume is
    still refused without resolving the gate, committing a record, or
    dispatching any continuation."""
    calls = _wire_stale_pr_interruption(monkeypatch)
    with pytest.raises(ConflictError, match="no durably identifiable"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None
    assert calls.created is None


def test_a_block_resolution_resume_refuses_a_congruent_evidence_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The evidence is subject-exact in both directions: a settled
    interrupted_turn receipt whose original operation facts do not name the
    block context's subject (here an implementation receipt against a
    review-iteration block) never authorizes the continuation — nothing is
    applied, dispatched, or resolved."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _interruption_block(
            operation_family="reviewer_review",
            original_attempt_kind="review_iteration",
            original_attempt_id=uuid.uuid4(),
            expected_family="review_result",
        ),
    )
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: _settled_interruption_receipt(),
    )
    with pytest.raises(ConflictError, match="does not congruently name"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None
    assert calls.created is None


def test_a_block_resolution_resume_authorizes_the_dispatched_bootstrap_prepare(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real durable PREPARE dispatch stage (issue #537): the detached
    dispatch commits ``prepare_dispatched`` before recording and admitting
    the turn, so a positively interrupted PREPARE turn carries that exact
    stage — the continuation derives its existing bootstrap-prepare route
    from it without resetting the stage or replaying PREPARE."""
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: _block_resolution_gate(),
    )
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _interruption_block(
            operation_family="planning_bootstrap_prepare",
            original_attempt_kind="planning_bootstrap_claim",
            original_attempt_id=_BOOTSTRAP_CLAIM_TOKEN,
            expected_family="workspace_result",
        ),
    )
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: (
            _settled_interruption_receipt(
                operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
                original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
                original_attempt_id=_BOOTSTRAP_CLAIM_TOKEN,
                expected_family="workspace_result",
            )
            if receipt_id == _INTERRUPTION_RECEIPT_ID
            else None
        ),
    )
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [],
    )
    monkeypatch.setattr(
        resume_module,
        "get_task_planning_bootstrap_evidence",
        lambda pool, *, task_id: SimpleNamespace(
            claim_token=_BOOTSTRAP_CLAIM_TOKEN,
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED,
        ),
    )
    outcome = resume_task_after_abort(
        _POOL,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_ID,
        expected_state_token=_STATE_TOKEN,
    )
    assert outcome.task.status is TaskStatus.PLANNING
    assert calls.restored is not None
    assert calls.restored["restored_status"] is TaskStatus.PLANNING
    assert calls.created is not None
    routing = calls.created["routing"]
    assert routing["operation"] == "planning_bootstrap_prepare"
    assert routing["expected_response_family"] == "workspace_result"
    assert routing["subject_kind"] == "planning_bootstrap_claim"
    assert uuid.UUID(routing["subject_id"]) == _BOOTSTRAP_CLAIM_TOKEN


def test_the_authorization_resolves_the_episode_and_commits_the_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    outcome = resume_task_after_abort(
        _POOL,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_ID,
        expected_state_token=_STATE_TOKEN,
    )
    assert outcome.task.status is TaskStatus.IMPLEMENTING
    assert outcome.resolved_owner_gate.id == _GATE_ID
    assert outcome.resolved_task_block.id == _BLOCK_ID
    assert calls.resolve is not None
    assert calls.resolve["outcome"] is OwnerGateStatus.APPROVED
    assert calls.resolve["expected_task_state_token"] == _STATE_TOKEN
    assert calls.restored is not None
    assert calls.restored["restored_status"] is TaskStatus.IMPLEMENTING
    assert calls.created is not None
    assert calls.created["task_agent_session_id"] == _SESSION_ID
    assert calls.created["task_block_id"] == _BLOCK_ID
    routing = calls.created["routing"]
    assert routing["operation"] == "implementation_execution"
    assert routing["expected_response_family"] == "implementation_result"
    assert routing["subject_kind"] == "execution"
    assert uuid.UUID(routing["subject_id"]) == _EXECUTION_ID
    assert routing["restored_status"] == TaskStatus.IMPLEMENTING.value
    assert uuid.UUID(routing["authorized_state_token"]) == outcome.task.state_token


def test_a_non_blocked_task_refuses_the_resume_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_current_task",
        lambda pool, *, workspace_id, task_id, expected_state_token: _task(
            status=TaskStatus.PLANNING
        ),
    )
    with pytest.raises(ConflictError, match="not blocked"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None
    assert calls.created is None


def test_a_non_owner_abort_gate_refuses_the_resume_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    gate = _gate()
    object.__setattr__(gate, "gate_type", OwnerGateType.COST_LIMIT)
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: gate,
    )
    with pytest.raises(ConflictError, match="owner_abort"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None


def test_an_unsettled_episode_interruption_refuses_the_resume_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    intent = _settled_intent()
    object.__setattr__(intent, "status", TaskInterruptIntentStatus.UNSETTLED)
    monkeypatch.setattr(
        resume_module,
        "list_task_interrupt_intents",
        lambda pool, *, task_id: [intent],
    )
    with pytest.raises(ConflictError, match="not positively settled"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None


def test_an_unclassifiable_subject_refuses_the_resume_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [],
    )
    with pytest.raises(ConflictError, match="no durably identifiable"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None


def test_a_stale_token_refuses_the_resume_action(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_current_task",
        lambda pool, *, workspace_id, task_id, expected_state_token: (_ for _ in ()).throw(
            StaleOperationError("stale")
        ),
    )
    with pytest.raises(StaleOperationError):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )
    assert calls.resolve is None


# --- the BLOCK_RESOLUTION gate's Resume after an unexpected interruption (#537) --

_INTERRUPTION_RECEIPT_ID = uuid.uuid4()
_BOOTSTRAP_CLAIM_TOKEN = uuid.uuid4()


def _block_resolution_gate() -> OwnerGate:
    gate = _gate()
    object.__setattr__(gate, "gate_type", OwnerGateType.BLOCK_RESOLUTION)
    return gate


def _interruption_block(
    *,
    session_id: Any = _SESSION_ID,
    operation_family: str = "implementation_execution",
    original_attempt_kind: str = "execution",
    original_attempt_id: Any = _EXECUTION_ID,
    expected_family: str = "implementation_result",
) -> TaskBlock:
    return TaskBlock(
        id=_BLOCK_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason=TaskBlockReason.RUNTIME_FAILURE,
        context={
            "control": "unexpected_turn_interruption",
            "target_roles": [WorkflowRole.PRODUCER.value],
            "task_agent_session_ids": [str(session_id)],
            "operation_family": operation_family,
            "original_attempt_kind": original_attempt_kind,
            "original_attempt_id": str(original_attempt_id),
            "expected_formal_family": expected_family,
            "interrupted_turn_receipt_id": str(_INTERRUPTION_RECEIPT_ID),
        },
        resolved_at=None,
        created_at=_NOW,
    )


def _settled_interruption_receipt(
    *,
    session_id: Any = _SESSION_ID,
    status: TaskDetachedTurnReceiptStatus = TaskDetachedTurnReceiptStatus.SETTLED,
    operation: PendingTaskRuntimeInteractionOperation = (
        PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
    ),
    original_attempt_kind: OriginalAttemptKind = OriginalAttemptKind.EXECUTION,
    original_attempt_id: Any = _EXECUTION_ID,
    expected_family: str = "implementation_result",
) -> TaskDetachedTurnReceipt:
    return TaskDetachedTurnReceipt(
        id=_INTERRUPTION_RECEIPT_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=session_id,
        operation=operation,
        original_attempt_kind=original_attempt_kind,
        original_attempt_id=original_attempt_id,
        expected_formal_family=expected_family,
        admitted_turn_reference="turn-1",
        status=status,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        contradicted_at=None,
        claimed_at=_NOW,
        admitted_at=_NOW,
        settled_at=_NOW,
        updated_at=_NOW,
    )


def _wire_block_resolution_authorization(
    monkeypatch: pytest.MonkeyPatch, calls: _RecordingCalls
) -> None:
    _wire_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: _block_resolution_gate(),
    )
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _interruption_block(),
    )
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: (
            _settled_interruption_receipt() if receipt_id == _INTERRUPTION_RECEIPT_ID else None
        ),
    )


def _wire_stale_pr_interruption(monkeypatch: pytest.MonkeyPatch) -> _RecordingCalls:
    """The #537 GitHub-authority mismatch wiring: an interrupted PR review
    for head A after the canonical PR's reconciliation advanced to head B —
    coherent interruption evidence over a superseded subject, shared by the
    command and the read-projection predicate tests."""
    session_id = uuid.uuid4()
    iteration_id = uuid.uuid4()
    pr_id = uuid.uuid4()
    stale_head = "a" * 40
    current_head = "b" * 40
    calls = _RecordingCalls()
    _wire_authorization(monkeypatch, calls)
    reviewer_session = _session()
    object.__setattr__(reviewer_session, "role", WorkflowRole.REVIEWER)
    object.__setattr__(reviewer_session, "id", session_id)
    monkeypatch.setattr(
        resume_module,
        "require_current_owner_gate",
        lambda pool, *, task, owner_gate_id: _block_resolution_gate(),
    )
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _interruption_block(
            session_id=session_id,
            operation_family="reviewer_review",
            original_attempt_kind="review_iteration",
            original_attempt_id=iteration_id,
            expected_family="review_result",
        ),
    )
    monkeypatch.setattr(
        resume_module.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: reviewer_session,
    )
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: (
            _settled_interruption_receipt(
                session_id=session_id,
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
                original_attempt_id=iteration_id,
                expected_family="review_result",
            )
            if receipt_id == _INTERRUPTION_RECEIPT_ID
            else None
        ),
    )
    monkeypatch.setattr(
        resume_module,
        "get_task_pull_request_for_task",
        lambda pool, *, task_id: SimpleNamespace(id=pr_id, head_sha=current_head),
    )
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [],
    )
    loop = ReviewLoop(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=3,
        status=ReviewLoopStatus.OPEN,
        closed_at=None,
        created_at=_NOW,
    )
    iteration = ReviewIteration(
        id=iteration_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=None,
        task_pull_request_id=pr_id,
        reviewed_head_sha=stale_head,
        outcome=None,
        summary=None,
        findings=None,
        decided_at=None,
        created_at=_NOW,
    )
    monkeypatch.setattr(
        resume_module.review_records,
        "list_task_review_loops",
        lambda pool, *, task_id, status: [loop],
    )
    monkeypatch.setattr(
        resume_module.review_records,
        "list_review_loop_iterations",
        lambda pool, *, review_loop_id: [iteration],
    )
    return calls


# --- the shared durable offer predicate (issue #602) ---------------------------


def test_the_shared_offer_predicate_offers_the_eligible_interruption_and_agrees_with_the_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One eligibility policy: a BLOCK_RESOLUTION block whose evidence
    positively proves the exact admitted turn's settled interruption — no
    Owner Interrupt intent required — is offered by the read projection's
    predicate, and the same wiring authorizes the real command."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    gate = _block_resolution_gate()
    assert (
        resume_module.blocked_continuation_durably_offered(_POOL, task=_task(), gate=gate) is True
    )
    outcome = resume_task_after_abort(
        _POOL,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_ID,
        expected_state_token=_STATE_TOKEN,
    )
    assert outcome.task.status is TaskStatus.IMPLEMENTING


def test_the_shared_offer_predicate_refuses_missing_interruption_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A broad block without positive interruption evidence is never offered
    (issue #602) and the command agrees: both the predicate's False and the
    command's typed refusal come from the same shared guards."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module.turn_records,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: None,
    )
    gate = _block_resolution_gate()
    assert (
        resume_module.blocked_continuation_durably_offered(_POOL, task=_task(), gate=gate) is False
    )
    with pytest.raises(ConflictError, match="does not positively prove"):
        resume_task_after_abort(
            _POOL,
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_ID,
            expected_state_token=_STATE_TOKEN,
        )


def test_the_shared_offer_predicate_refuses_a_non_interruption_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retained idle session behind an ordinary failure block carries no
    unexpected-turn-interruption evidence: the BLOCK_RESOLUTION predicate
    refuses it — never an offered Resume for a non-interrupted block."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    monkeypatch.setattr(
        resume_module,
        "require_owner_gate_unresolved_block_subject",
        lambda pool, *, task, gate: _block(),
    )
    assert (
        resume_module.blocked_continuation_durably_offered(
            _POOL, task=_task(), gate=_block_resolution_gate()
        )
        is False
    )


def test_the_shared_offer_predicate_refuses_a_stale_pr_subject(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stale GitHub authority shape: perfectly coherent interruption
    evidence over a superseded PR head is never offered (issue #602) — the
    read omits Resume exactly where the command's subject guard refuses."""
    _wire_stale_pr_interruption(monkeypatch)
    assert (
        resume_module.blocked_continuation_durably_offered(
            _POOL, task=_task(), gate=_block_resolution_gate()
        )
        is False
    )


def test_the_shared_offer_predicate_refuses_independently_outstanding_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An eligible interruption with independently outstanding or uncertain
    runtime work beyond the derived subject is not offered — the shared
    safety guard holds on the read side exactly as at the command."""
    calls = _RecordingCalls()
    _wire_block_resolution_authorization(monkeypatch, calls)
    other = _running_execution()
    object.__setattr__(other, "id", uuid.uuid4())
    object.__setattr__(other, "producer_session_id", uuid.uuid4())
    monkeypatch.setattr(
        resume_module.execution_records,
        "list_task_executions",
        lambda pool, *, task_id: [_running_execution(), other],
    )
    assert (
        resume_module.blocked_continuation_durably_offered(
            _POOL, task=_task(), gate=_block_resolution_gate()
        )
        is False
    )


class _FakeAdapter:
    def __init__(self, outcome: str) -> None:
        self._outcome = outcome
        self.calls: list[tuple[str, str | None]] = []

    def resume_activity(self, session_id: str, *, expected_family: str | None = None):
        self.calls.append((session_id, expected_family))
        if self._outcome == "non_delivered":
            raise AgentSessionNotFoundError("the addressed session is not live")
        if self._outcome == "interrupted":
            raise AgentRuntimeInterruptedTurnError("the turn was interrupted")
        if self._outcome == "uncertain":
            raise AgentRuntimeUncertainOutcomeError("unknown")
        from openorc.protocol.models import ImplementationResult

        return ImplementationResult(
            status="succeeded",
            branch="repo/feature",
            summary="s",
            changes=(),
            validation=(),
            notes=None,
        )


def _wire_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    calls: _RecordingCalls,
    *,
    record: TaskResumeIntent,
    task: Task,
    adapter: _FakeAdapter | _FakeDetachedAdapter,
) -> None:
    from contextlib import contextmanager

    @contextmanager
    def _fake_tx(pool):
        yield pool

    monkeypatch.setattr(resume_module, "composed_transaction", _fake_tx)
    monkeypatch.setattr(
        resume_module.task_records,
        "get_task_for_update",
        lambda pool, task_id: task if task_id == _TASK_ID else None,
    )
    monkeypatch.setattr(
        resume_module,
        "get_task_resume_intent",
        lambda pool, *, task_resume_intent_id: record,
    )

    def _claim(pool, *, task_resume_intent_id):
        calls.claimed = {"task_resume_intent_id": task_resume_intent_id}
        claimed = _resume_record(TaskResumeIntentStatus.DISPATCHED)
        object.__setattr__(claimed, "id", record.id)
        return claimed

    monkeypatch.setattr(resume_module, "claim_task_resume_dispatch", _claim)

    def _supersede(pool, *, task_resume_intent_id, outcome):
        calls.superseded = {
            "task_resume_intent_id": task_resume_intent_id,
            "outcome": dict(outcome),
        }
        superseded = _resume_record(TaskResumeIntentStatus.SUPERSEDED)
        object.__setattr__(superseded, "id", record.id)
        return superseded

    monkeypatch.setattr(resume_module, "supersede_task_resume_intent", _supersede)

    def _outcome(pool, *, task_resume_intent_id, status, outcome):
        calls.outcomes.append(
            {
                "task_resume_intent_id": task_resume_intent_id,
                "status": status,
                "outcome": dict(outcome),
            }
        )
        recorded = _resume_record(status)
        object.__setattr__(recorded, "id", task_resume_intent_id)
        return recorded

    monkeypatch.setattr(resume_module, "record_task_resume_intent_outcome", _outcome)

    class _CM:
        def __enter__(self):
            return adapter

        def __exit__(self, *args: Any) -> None:
            return None

    monkeypatch.setattr(
        resume_module,
        "producer_runtime_factory",
        lambda: _CM(),
        raising=False,
    )

    def _factory():
        return _CM()

    calls.dispatch_factory = _factory


def test_a_pre_dispatch_supersession_records_proven_non_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    moved_token = uuid.uuid4()
    adapter = _FakeAdapter("completed")
    _wire_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.BLOCKED, token=moved_token),
        adapter=adapter,
    )
    outcome = dispatch_authorized_task_resume(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        producer_runtime_factory=calls.dispatch_factory,
        reviewer_runtime_factory=cast(Any, None),
    )
    assert outcome.kind is SessionResumeOutcomeKind.SUPERSEDED
    assert outcome.resume.status is TaskResumeIntentStatus.SUPERSEDED
    assert calls.superseded is not None
    assert calls.superseded["outcome"] == {"supersession": "pre_dispatch"}
    assert adapter.calls == []


def test_a_dispatched_record_refuses_the_one_shot_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.DISPATCHED)
    adapter = _FakeAdapter("completed")
    _wire_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
    )
    with pytest.raises(ConflictError, match="one-shot dispatch"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
        )
    assert adapter.calls == []


# --- the detached Owner-authorized same-session Resume dispatch (issue #343) ----


class _FakeDetachedAdapter:
    """A runtime fake exposing ONLY the detached-turn capability: the
    detached Resume dispatch must never fall back to a blocking send."""

    def __init__(self, outcome: str) -> None:
        self._outcome = outcome
        self.admissions: list[tuple[str, str]] = []

    def admit_detached_turn(self, session_id: str, content: str) -> AgentTurnAdmission:
        self.admissions.append((session_id, content))
        if self._outcome == "uncertain":
            raise AgentRuntimeUncertainOutcomeError("unknown admission outcome")
        if self._outcome == "refused":
            raise AgentRuntimeError("the runtime refused the admission")
        return AgentTurnAdmission(turn_reference="fake-run-343")


class _FakeRegistrar:
    def __init__(self, *, refuse: bool = False) -> None:
        self.refuse = refuse
        self.registered: list[dict[str, Any]] = []

    def register_session(
        self,
        *,
        workspace_id: uuid.UUID,
        task_id: uuid.UUID,
        task_agent_session_id: uuid.UUID,
        connection_id: uuid.UUID,
        external_session_id: str,
    ) -> None:
        self.registered.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "task_agent_session_id": task_agent_session_id,
                "connection_id": connection_id,
                "external_session_id": external_session_id,
            }
        )
        if self.refuse:
            raise ObservationRegistrationRefusedError(
                "registration refused",
                reason="fixture_refused",
            )


class _FakeHandoff:
    def __init__(self) -> None:
        self.completions: list[dict[str, Any]] = []
        self.interrupts: list[dict[str, Any]] = []

    def handoff_settled_completion(
        self,
        *,
        workspace_id: uuid.UUID,
        task_id: uuid.UUID,
        operation: Any,
        validated_result: Any = None,
    ) -> None:
        self.completions.append(
            {"workspace_id": workspace_id, "task_id": task_id, "operation": operation}
        )

    def handoff_settled_interrupt(
        self,
        *,
        workspace_id: uuid.UUID,
        task_id: uuid.UUID,
        task_agent_session_id: uuid.UUID,
        external_session_id: str,
    ) -> None:
        self.interrupts.append({"task_agent_session_id": task_agent_session_id})


def _detached_receipt() -> TaskDetachedTurnReceipt:
    return TaskDetachedTurnReceipt(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=_SESSION_ID,
        operation=PendingTaskRuntimeInteractionOperation.SESSION_RESUME,
        original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
        original_attempt_id=uuid.uuid4(),
        expected_formal_family="implementation_result",
        admitted_turn_reference=None,
        status=TaskDetachedTurnReceiptStatus.CLAIMED,
        outcome={},
        contradicted_at=None,
        claimed_at=_NOW,
        admitted_at=None,
        settled_at=None,
        updated_at=_NOW,
    )


def _wire_detached_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    calls: _RecordingCalls,
    *,
    record: TaskResumeIntent,
    task: Task,
    adapter: _FakeAdapter | _FakeDetachedAdapter,
    registrar: _FakeRegistrar,
    handoff: _FakeHandoff,
    attach_outcome: Any,
) -> TaskDetachedTurnReceipt:
    """The blocking-dispatch wiring plus the detached-turn seams."""
    _wire_dispatch(monkeypatch, calls, record=record, task=task, adapter=adapter)
    receipt = _detached_receipt()
    # The record read is stateful: the claim flips the durable row to
    # ``dispatched``, so the dispatch-tail reload sees the claimed record.
    state: dict[str, TaskResumeIntent] = {"record": record}
    monkeypatch.setattr(
        resume_module,
        "get_task_resume_intent",
        lambda pool, *, task_resume_intent_id: state["record"],
    )

    blocking_claim = resume_module.claim_task_resume_dispatch

    def _claim_and_flip(pool, *, task_resume_intent_id):
        claimed = blocking_claim(pool, task_resume_intent_id=task_resume_intent_id)
        if claimed is None:  # pragma: no cover - the wired claim never refuses
            raise AssertionError("the wired resume claim could not claim the record")
        state["record"] = claimed
        return claimed

    monkeypatch.setattr(resume_module, "claim_task_resume_dispatch", _claim_and_flip)

    def _record_receipt(transaction_pool, **kwargs: Any) -> TaskDetachedTurnReceipt:
        calls.record_receipts.append(dict(kwargs))
        return receipt

    monkeypatch.setattr(
        resume_module.turn_correlation, "record_task_detached_turn_receipt", _record_receipt
    )

    def _refuse(pool, *, receipt_id: Any, task_id: Any, workspace_id: Any, refusal_kind: str):
        calls.refusals.append({"receipt_id": receipt_id, "refusal_kind": refusal_kind})
        return receipt

    monkeypatch.setattr(resume_module, "refuse_task_detached_turn_receipt", _refuse)

    def _attach(
        pool, *, workspace_id: Any, task_id: Any, receipt_id: Any, admitted_turn_reference: str
    ):
        calls.attaches.append(
            {"receipt_id": receipt_id, "admitted_turn_reference": admitted_turn_reference}
        )
        return attach_outcome

    monkeypatch.setattr(resume_module.turn_correlation, "attach_acknowledged_turn", _attach)

    session = _session()
    monkeypatch.setattr(
        resume_module.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: session if role is WorkflowRole.PRODUCER else None,
    )
    return receipt


def test_a_detached_resume_admits_the_fixed_instruction_and_returns_admitted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The regular-mode dispatch claims the record, commits its receipt
    companion in the SAME one-shot claim transaction, registers the exact
    original session, admits the fixed authorized resume instruction
    verbatim as one detached turn — never a blocking send, never the
    original workflow prompt — and returns ``admitted`` with no in-process
    result routing."""
    from openorc.services.task_detached_turn_correlation import (
        TurnSettlementKind,
        TurnSettlementOutcome,
    )

    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    adapter = _FakeDetachedAdapter("ok")
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
        registrar=registrar,
        handoff=handoff,
        attach_outcome=TurnSettlementOutcome(kind=TurnSettlementKind.ADMITTED, receipt=None),
    )
    outcome = dispatch_authorized_task_resume(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        producer_runtime_factory=calls.dispatch_factory,
        reviewer_runtime_factory=cast(Any, None),
        observation_registrar=registrar,
        completion_handoff=handoff,
    )
    assert outcome.kind is SessionResumeOutcomeKind.ADMITTED
    assert outcome.resume.status is TaskResumeIntentStatus.DISPATCHED
    # The receipt companion roots at the record's own identity with the
    # ORIGINAL workflow family.
    assert len(calls.record_receipts) == 1
    receipt_kwargs = calls.record_receipts[0]
    assert receipt_kwargs["operation"] is PendingTaskRuntimeInteractionOperation.SESSION_RESUME
    assert receipt_kwargs["original_attempt_kind"] is OriginalAttemptKind.OWNER_CONTROL_INTENT
    assert receipt_kwargs["original_attempt_id"] == record.id
    assert receipt_kwargs["expected_formal_family"] == "implementation_result"
    assert receipt_kwargs["task_agent_session_id"] == _SESSION_ID
    # The positive pre-admission registration addresses the exact binding.
    assert registrar.registered == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "task_agent_session_id": _SESSION_ID,
            "connection_id": registrar.registered[0]["connection_id"],
            "external_session_id": _EXTERNAL_SESSION_ID,
        }
    ]
    # The admission carries exactly the fixed authorized resume instruction.
    assert adapter.admissions == [(_EXTERNAL_SESSION_ID, RESUMPTION_INSTRUCTION)]
    assert calls.attaches == [{"receipt_id": receipt.id, "admitted_turn_reference": "fake-run-343"}]
    # No staged completion: no handoff, and the blocking send never ran.
    assert handoff.completions == []
    assert handoff.interrupts == []
    assert calls.outcomes == []


def test_a_detached_resume_observation_refusal_records_non_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A refused observation registration is a proven pre-effect failure: the
    receipt is refused, the record carries its terminal ``non_delivered``
    outcome, and nothing is ever admitted."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    adapter = _FakeDetachedAdapter("ok")
    registrar = _FakeRegistrar(refuse=True)
    handoff = _FakeHandoff()
    _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )
    with pytest.raises(Exception, match="registration was refused"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
            observation_registrar=registrar,
            completion_handoff=handoff,
        )
    assert adapter.admissions == []
    assert len(calls.refusals) == 1
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED


def test_an_uncertain_detached_resume_admission_keeps_the_record_dispatched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An uncertain admission leaves the receipt conservatively claimed and
    the record ``dispatched`` — never re-dispatched, never refused."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    adapter = _FakeDetachedAdapter("uncertain")
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )
    with pytest.raises(Exception, match="unknown"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
            observation_registrar=registrar,
            completion_handoff=handoff,
        )
    assert len(adapter.admissions) == 1
    assert calls.refusals == []
    assert calls.outcomes == []


def test_a_detached_resume_admission_refusal_records_non_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A positively refused admission is a proven pre-effect failure: the
    receipt is refused and the record carries its terminal ``non_delivered``
    outcome."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    adapter = _FakeDetachedAdapter("refused")
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )
    with pytest.raises(Exception, match="refused before any effect"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
            observation_registrar=registrar,
            completion_handoff=handoff,
        )
    assert len(calls.refusals) == 1
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED


def test_a_staged_resumed_completion_hands_off_by_the_original_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A staged early completion consumed by the acknowledgement attach hands
    the ONE post-commit completion handoff the ORIGINAL operation family the
    settlement carries — never ``session_resume`` (issue #343)."""
    from openorc.services.task_detached_turn_correlation import (
        TurnSettlementKind,
        TurnSettlementOutcome,
    )

    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    adapter = _FakeDetachedAdapter("ok")
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=adapter,
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )
    settled_receipt = replace(
        receipt,
        status=TaskDetachedTurnReceiptStatus.SETTLED,
        admitted_turn_reference="fake-run-343",
        admitted_at=_NOW,
        settled_at=_NOW,
        outcome={
            SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_VALIDATED_RESULT,
            SETTLEMENT_OUTCOME_SEQUENCE_KEY: 41,
        },
    )
    _wire_receipt = resume_module.turn_correlation.attach_acknowledged_turn

    def _attach_with_settlement(
        pool, *, workspace_id, task_id, receipt_id, admitted_turn_reference
    ):
        calls.attaches.append(
            {"receipt_id": receipt_id, "admitted_turn_reference": admitted_turn_reference}
        )
        return TurnSettlementOutcome(
            kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT,
            receipt=settled_receipt,
            handoff_operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        )

    monkeypatch.setattr(
        resume_module.turn_correlation, "attach_acknowledged_turn", _attach_with_settlement
    )
    outcome = dispatch_authorized_task_resume(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        producer_runtime_factory=calls.dispatch_factory,
        reviewer_runtime_factory=cast(Any, None),
        observation_registrar=registrar,
        completion_handoff=handoff,
    )
    assert outcome.kind is SessionResumeOutcomeKind.ADMITTED
    assert handoff.completions == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "operation": PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        }
    ]
    assert handoff.interrupts == []


def test_a_failed_runtime_attachment_refuses_the_receipt_and_records_non_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A runtime attachment that fails to construct AFTER the one-shot claim
    is a positively proven pre-effect non-delivery (issue #343 review): the
    receipt is refused and the record carries its terminal ``non_delivered``
    outcome before the classified failure propagates — a stranded
    ``dispatched`` record with a ``claimed`` receipt and no native turn would
    otherwise permanently veto the Owner Cancel action behind the Type B
    escalation's blocking gate."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=_FakeDetachedAdapter("ok"),
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )

    class _BrokenAttachment:
        def __enter__(self):
            raise RuntimeError("the bridge process failed to start")

        def __exit__(self, *args: Any) -> None:
            return None

    calls.dispatch_factory = lambda: _BrokenAttachment()
    with pytest.raises(Exception, match="runtime attachment failed"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
            observation_registrar=registrar,
            completion_handoff=handoff,
        )
    assert calls.refusals == [
        {"receipt_id": receipt.id, "refusal_kind": "runtime_attachment_failed"}
    ]
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED
    assert calls.outcomes[-1]["outcome"]["refusal"] == "runtime_attachment_failed"


def test_a_capability_less_runtime_refuses_the_receipt_and_records_non_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The capability refusal's complete receipt lifecycle (issue #343
    review): the duck-typed fail-closed check refuses the claimed receipt AND
    records the record's terminal ``non_delivered`` outcome — the
    never-admitted turn holds neither the session's single-outstanding slot
    nor the record's authorization."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        # The blocking-path fake exposes no detached capability at all.
        adapter=_FakeAdapter("ok"),
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )
    with pytest.raises(Exception, match="detached turn capability"):
        dispatch_authorized_task_resume(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_resume_intent_id=record.id,
            profile_id=_OWNER_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            producer_runtime_factory=calls.dispatch_factory,
            reviewer_runtime_factory=cast(Any, None),
            observation_registrar=registrar,
            completion_handoff=handoff,
        )
    assert calls.refusals == [{"receipt_id": receipt.id, "refusal_kind": "no_detached_capability"}]
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED
    assert calls.outcomes[-1]["outcome"]["refusal"] == "no_detached_capability"


# --- the F5b coordinator's Level 2 enrollment of the resume dispatch (#509) -----


def _dispatch_resume_for_coordination(
    *,
    calls: _RecordingCalls,
    record: TaskResumeIntent,
    registrar: _FakeRegistrar,
    handoff: _FakeHandoff,
    evidence: Any,
) -> None:
    """The coordinator's Level 1 invocation: the outcome is discarded."""
    dispatch_authorized_task_resume(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        producer_runtime_factory=calls.dispatch_factory,
        reviewer_runtime_factory=cast(Any, None),
        attempt_evidence=evidence,
        observation_registrar=registrar,
        completion_handoff=handoff,
    )


def _coordinate_resume_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    calls: _RecordingCalls,
    record: TaskResumeIntent,
    registrar: _FakeRegistrar,
    handoff: _FakeHandoff,
    triage: Any,
) -> None:
    """Run the failing resume dispatch under the real F5b coordinator with a
    recording triage double standing in for F4."""
    from types import SimpleNamespace

    from openorc.services import task_workflow_operation_coordinator as coordinator_module
    from openorc.services.task_operational_failure_triage import DispositionKind
    from openorc.services.task_workflow_operation_coordinator import (
        coordinate_task_workflow_operation,
    )

    def recording_triage(_pool: Any, **kwargs: Any) -> Any:
        triage.append(kwargs)
        return SimpleNamespace(kind=DispositionKind.BLOCKED, retry_attempt=None)

    # The committed durable record at report time carries the terminal status
    # the dispatch path just wrote (the harness's in-memory record stays at
    # its claim-time state), so the read resolves lazily at report time.
    monkeypatch.setattr(
        coordinator_module.intent_records,
        "get_task_resume_intent",
        lambda _pool, *, task_resume_intent_id: replace(
            record,
            status=calls.outcomes[-1]["status"],
            outcome=calls.outcomes[-1]["outcome"],
        ),
    )
    coordinate_task_workflow_operation(
        _POOL,
        expected_status=TaskStatus.IMPLEMENTING,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        invoke_level_one=lambda evidence: _dispatch_resume_for_coordination(
            calls=calls,
            record=record,
            registrar=registrar,
            handoff=handoff,
            evidence=evidence,
        ),
        triage=recording_triage,
    )


def test_a_refused_attachment_triages_under_the_record_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The attachment boundary's positively attributed operational refusal
    (an attachability ConflictError) is normalized into the typed operational
    class at the Level 1 boundary — never a genuine authority or stale
    refusal — so the F5b coordinator reports it under the record's own
    SESSION_RESUME family with the proven non-delivery evidence and F4
    escalates it (issue #509)."""
    from openorc.domain.operational_failures import (
        FailureEffectEvidence,
        OperationalFailureCode,
    )

    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=_FakeDetachedAdapter("ok"),
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )

    class _RefusingAttachment:
        def __enter__(self) -> Any:
            raise ConflictError(
                "the connection routed for this task/role is not an enabled Cline connection"
            )

        def __exit__(self, *args: Any) -> None:
            return None

    calls.dispatch_factory = lambda: _RefusingAttachment()
    triage_calls: list[dict[str, Any]] = []
    with pytest.raises(Exception, match="runtime attachment was refused"):
        _coordinate_resume_dispatch(
            monkeypatch,
            calls=calls,
            record=record,
            registrar=registrar,
            handoff=handoff,
            triage=triage_calls,
        )
    # The receipt is refused and the record carries its terminal
    # non-delivery, exactly as before the normalization.
    assert calls.refusals == [
        {"receipt_id": receipt.id, "refusal_kind": "runtime_attachment_failed"}
    ]
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED
    assert calls.outcomes[-1]["outcome"]["refusal"] == "runtime_attachment_failed"
    # And the coordinator triaged it under the record's own family.
    assert len(triage_calls) == 1
    operation = triage_calls[0]["operation"]
    report = triage_calls[0]["report"]
    assert operation.family is PendingTaskRuntimeInteractionOperation.SESSION_RESUME
    assert operation.original_attempt_kind is OriginalAttemptKind.OWNER_CONTROL_INTENT
    assert operation.original_attempt_id == record.id
    assert report.error_code is OperationalFailureCode.EXTERNAL_OPERATION_FAILED
    assert report.effect_evidence is FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED


def test_an_authority_refusal_propagates_without_triage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A genuine authority refusal at the attachment boundary propagates
    unchanged — never normalized, never triaged — after the receipt refusal
    and the record's terminal non-delivery are still recorded (issue #509)."""
    from openorc.services.errors import AuthorizationError

    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    registrar = _FakeRegistrar()
    handoff = _FakeHandoff()
    receipt = _wire_detached_dispatch(
        monkeypatch,
        calls,
        record=record,
        task=_task(status=TaskStatus.IMPLEMENTING),
        adapter=_FakeDetachedAdapter("ok"),
        registrar=registrar,
        handoff=handoff,
        attach_outcome=None,
    )

    class _AuthorityRefusingAttachment:
        def __enter__(self) -> Any:
            raise AuthorizationError("the caller is not permitted to attach this connection")

        def __exit__(self, *args: Any) -> None:
            return None

    calls.dispatch_factory = lambda: _AuthorityRefusingAttachment()
    triage_calls: list[dict[str, Any]] = []
    with pytest.raises(AuthorizationError):
        _coordinate_resume_dispatch(
            monkeypatch,
            calls=calls,
            record=record,
            registrar=registrar,
            handoff=handoff,
            triage=triage_calls,
        )
    assert calls.refusals == [
        {"receipt_id": receipt.id, "refusal_kind": "runtime_attachment_failed"}
    ]
    assert calls.outcomes[-1]["status"] is TaskResumeIntentStatus.NON_DELIVERED
    assert triage_calls == []


# --- the refused-submission disposition (issue #513) -------------------------


def _wire_refused_submission_disposition(
    monkeypatch: pytest.MonkeyPatch,
    calls: _RecordingCalls,
    *,
    record: TaskResumeIntent,
    task: Task,
) -> None:
    """Wire the guarded unclaimed-record settlement over recording fakes and
    point the report-time durable reads at the settled record."""
    from contextlib import contextmanager

    from openorc.persistence import intents as intents_module

    @contextmanager
    def _fake_tx(pool: Any) -> Any:
        yield pool

    monkeypatch.setattr(resume_module, "composed_transaction", _fake_tx)
    monkeypatch.setattr(
        resume_module.task_records,
        "get_task_for_update",
        lambda pool, task_id: task if task_id == _TASK_ID else None,
    )
    # The settlement guard reads the pre-settlement record.
    monkeypatch.setattr(
        resume_module, "get_task_resume_intent", lambda pool, *, task_resume_intent_id: record
    )

    def _record_outcome(pool: Any, *, task_resume_intent_id: Any, status: Any, outcome: Any) -> Any:
        calls.outcomes.append({"id": task_resume_intent_id, "status": status, "outcome": outcome})
        return replace(record, status=status, outcome=dict(outcome))

    monkeypatch.setattr(resume_module, "record_task_resume_intent_outcome", _record_outcome)

    # The report-time reads (the coordinator's evidence resolution, the F4
    # family verification, and the cancellation lineage) observe the record's
    # settled state lazily, exactly as the dispatch-path harness does.
    def _settled_read(_pool: Any, *, task_resume_intent_id: Any) -> Any:
        if not calls.outcomes:
            return record
        latest = calls.outcomes[-1]
        return replace(record, status=latest["status"], outcome=latest["outcome"])

    monkeypatch.setattr(intents_module, "get_task_resume_intent", _settled_read)


def _wire_real_triage_escalation(
    monkeypatch: pytest.MonkeyPatch,
    calls: dict[str, Any],
    *,
    task: Task,
    original_attempt_id: Any,
) -> None:
    """Wire the real Level 2 triage escalation's durable seams over recording
    fakes so the disposition runs the actual disposition composition."""
    from contextlib import contextmanager as _cm

    from openorc.services import task_operational_failure_triage as triage_module

    @_cm
    def _fake_triage_tx(pool: Any) -> Any:
        yield pool

    # The real triage composition opens its own composed transaction through
    # its own module binding; the fake pool view serves it.
    monkeypatch.setattr(triage_module, "composed_transaction", _fake_triage_tx)
    episode = SimpleNamespace(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=PendingTaskRuntimeInteractionOperation.SESSION_RESUME,
        original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
        original_attempt_id=original_attempt_id,
        subject={
            "workspace_id": str(_WORKSPACE_ID),
            "task_id": str(_TASK_ID),
            "task_resume_intent_id": str(original_attempt_id),
            "task_agent_session_id": str(_SESSION_ID),
        },
    )
    monkeypatch.setattr(
        triage_module.task_records,
        "get_task_for_update",
        lambda pool, task_id: task if task_id == _TASK_ID else None,
    )
    monkeypatch.setattr(
        triage_module.session_records,
        "get_task_agent_session_for_update",
        lambda pool, *, task_id, role: _session(),
    )
    monkeypatch.setattr(
        triage_module.failure_records,
        "get_operational_failure_episode_by_original_attempt",
        lambda pool, *, original_attempt_kind, original_attempt_id: None,
    )
    monkeypatch.setattr(
        triage_module.failure_records,
        "get_operational_failure_attempt_by_source",
        lambda pool, *, source_kind, source_attempt_id: None,
    )
    monkeypatch.setattr(
        triage_module.failure_records,
        "list_operational_failure_attempts",
        lambda pool, *, episode_id: [],
    )

    def _create_episode(pool: Any, **kwargs: Any) -> Any:
        calls["episode"] = kwargs
        return episode

    monkeypatch.setattr(
        triage_module.failure_records, "create_operational_failure_episode", _create_episode
    )

    def _install(pool: Any, **kwargs: Any) -> Any:
        calls["install"] = kwargs
        blocked = replace(task, status=TaskStatus.BLOCKED, state_token=uuid.uuid4())
        return SimpleNamespace(
            task=blocked,
            task_block=SimpleNamespace(id=_ESCALATED_BLOCK_ID),
            owner_gate=SimpleNamespace(id=_ESCALATED_GATE_ID),
        )

    monkeypatch.setattr(triage_module, "install_exceptional_block_gate", _install)

    def _mark(
        pool: Any,
        *,
        episode_id: Any,
        task_id: Any,
        workspace_id: Any,
        escalated_task_block_id: Any,
    ) -> Any:
        calls["escalated"] = {
            "episode_id": episode_id,
            "escalated_task_block_id": escalated_task_block_id,
        }
        return episode

    monkeypatch.setattr(triage_module.failure_records, "mark_episode_escalated", _mark)


_ESCALATED_BLOCK_ID = uuid.uuid4()
_ESCALATED_GATE_ID = uuid.uuid4()


def test_a_refused_resume_submission_settles_the_record_and_escalates_for_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #513: a definitively refused Resume/Continue submission settles
    the still-unclaimed record to its truthful terminal non-delivery and
    escalates through the existing Level 2/3 composition — the durable shape
    the Owner Cancel action's resume-lineage accounting consumes, so the
    blocked Task stays cancellable when all other safety conditions hold."""
    from openorc.services import task_cancellation

    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    task = _task(status=TaskStatus.IMPLEMENTING)
    _wire_refused_submission_disposition(monkeypatch, calls, record=record, task=task)
    escalation_calls: dict[str, Any] = {}
    _wire_real_triage_escalation(
        monkeypatch, escalation_calls, task=task, original_attempt_id=record.id
    )

    dispose_refused_resume_submission(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        restored_status=TaskStatus.IMPLEMENTING,
        refusal_reason="queue_unavailable",
    )

    # The unclaimed record settled truthfully: a submission-seam refusal with
    # its own provenance, never a fabricated dispatch outcome.
    assert calls.outcomes == [
        {
            "id": record.id,
            "status": TaskResumeIntentStatus.NON_DELIVERED,
            "outcome": {"submission": "non_delivered", "refusal": "queue_unavailable"},
        }
    ]
    # The escalation ran the real Level 2 triage under the record's own
    # family with the proven pre-effect evidence, and installed the Type B
    # diagnostic block stamped to the failure episode.
    install = escalation_calls["install"]
    assert install["gate_type"] is OwnerGateType.BLOCK_RESOLUTION
    assert install["block_reason"] is TaskBlockReason.UNKNOWN
    context = install["block_context"]
    assert context["operation_family"] == "session_resume"
    assert context["original_attempt_kind"] == "owner_control_intent"
    assert context["original_attempt_id"] == str(record.id)
    assert context["effect_evidence"] == "pre_effect_not_applied"
    assert escalation_calls["escalated"]["escalated_task_block_id"] == _ESCALATED_BLOCK_ID
    # The Owner Cancel accounting's resume lineage resolves the interrupted
    # session from exactly this durable shape — the terminal non-delivered
    # record plus its escalated block — so Cancel stays reachable.
    block = TaskBlock(
        id=_ESCALATED_BLOCK_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason=TaskBlockReason.UNKNOWN,
        context=dict(context),
        resolved_at=None,
        created_at=_NOW,
    )
    sessions = task_cancellation._resume_episode_lineage_sessions(
        _POOL, task=_task(), current_block=block, intents=[_settled_intent()]
    )
    assert sessions == {_SESSION_ID}


def test_a_moved_on_task_applies_no_resume_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale refusal owns nothing: a Task that moved past the authorization's
    restored status or token settles nothing and reports nothing."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.AUTHORIZED)
    moved_task = _task(status=TaskStatus.PLANNING, token=uuid.uuid4())
    _wire_refused_submission_disposition(monkeypatch, calls, record=record, task=moved_task)
    escalation_calls: dict[str, Any] = {}
    _wire_real_triage_escalation(
        monkeypatch, escalation_calls, task=moved_task, original_attempt_id=record.id
    )

    dispose_refused_resume_submission(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        restored_status=TaskStatus.IMPLEMENTING,
        refusal_reason="queue_unavailable",
    )

    assert calls.outcomes == []
    assert escalation_calls == {}


def test_a_concurrently_claimed_record_is_never_disposed_by_the_submission_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A record a concurrent dispatch already claimed belongs to that
    invocation's own machinery: the submission refusal settles nothing and
    reports nothing about it."""
    calls = _RecordingCalls()
    record = _resume_record(TaskResumeIntentStatus.DISPATCHED)
    task = _task(status=TaskStatus.IMPLEMENTING)
    _wire_refused_submission_disposition(monkeypatch, calls, record=record, task=task)
    escalation_calls: dict[str, Any] = {}
    _wire_real_triage_escalation(
        monkeypatch, escalation_calls, task=task, original_attempt_id=record.id
    )

    dispose_refused_resume_submission(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_resume_intent_id=record.id,
        profile_id=_OWNER_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        restored_status=TaskStatus.IMPLEMENTING,
        refusal_reason="queue_unavailable",
    )

    assert calls.outcomes == []
    assert escalation_calls == {}
