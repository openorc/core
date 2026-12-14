"""Focused guarded-refusal-disposition tests (issue #513).

Deterministic and fake-backed: the shared guarded disposition's persistence
and exceptional-blocking seams are substituted with recording fakes while the
Level 3 catalog classification and the canonical blocking-context composition
run for real. No live Postgres, Valkey, GitHub, or Cline is touched; the
exceptional blocking foundation's own guarded composition, the Level 2 triage
escalation, and the cancellation accounting are owned by their existing
suites and exercised end-to-end by the resume-disposition tests.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from openorc.domain.blocks import TaskBlockReason
from openorc.domain.gates import OwnerGateStatus, OwnerGateType
from openorc.domain.reviews import ReviewLoopPurpose, ReviewLoopStatus, ReviewOutcome
from openorc.domain.send_claims import TaskRuntimeSendClaimKind
from openorc.domain.tasks import TaskStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import task_continuation_refusal_disposition as disposition_module
from openorc.services.errors import InvalidCommandError
from openorc.services.task_continuation_refusal_disposition import (
    dispose_refused_workflow_continuation,
)

_WORKSPACE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000001")
_TASK_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000002")
_PROFILE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000003")
_STATE_TOKEN = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000004")
_BLOCK_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000005")
_GATE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000006")
_OWNER_GATE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000007")
_PLAN_REVISION_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000008")
_PR_GATE_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-000000000009")
_LOOP_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000a")

_POOL = cast(DatabasePool, None)


def _task(
    *,
    status: TaskStatus = TaskStatus.IMPLEMENTING,
    token: UUID = _STATE_TOKEN,
    current_owner_gate_id: UUID | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        state_token=token,
        status=status,
        current_plan_revision_id=_PLAN_REVISION_ID,
        current_owner_gate_id=current_owner_gate_id,
        archived_at=None,
    )


def _wire(monkeypatch: pytest.MonkeyPatch, *, task: Any, calls: dict[str, Any]) -> None:
    """Substitute the disposition's guarded composition with recording fakes."""

    @contextmanager
    def _fake_tx(pool: Any) -> Iterator[Any]:
        yield pool

    monkeypatch.setattr(disposition_module, "composed_transaction", _fake_tx)

    def _account(_pool: Any, *, profile_id: Any) -> None:
        calls["account"] = profile_id

    monkeypatch.setattr(disposition_module, "require_account_operational", _account)
    monkeypatch.setattr(
        disposition_module.task_records,
        "get_task_for_update",
        lambda _pool, task_id: task if task_id == _TASK_ID else None,
    )
    monkeypatch.setattr(
        disposition_module,
        "require_current_task",
        lambda _pool, *, workspace_id, task_id, expected_state_token: task,
    )

    def _install(_pool: Any, **kwargs: Any) -> Any:
        calls["install"] = kwargs
        blocked = _task(status=TaskStatus.BLOCKED, token=uuid4())
        return SimpleNamespace(
            task=blocked,
            task_block=SimpleNamespace(id=_BLOCK_ID),
            owner_gate=SimpleNamespace(id=_GATE_ID),
        )

    monkeypatch.setattr(disposition_module, "install_exceptional_block_gate", _install)
    # The implementation family's unclaimed eligibility facts: the exact
    # approved plan gate exists and no execution is claimed or admitted.
    approved_gate = SimpleNamespace(
        id=_OWNER_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
        status=OwnerGateStatus.APPROVED,
        plan_revision_id=_PLAN_REVISION_ID,
    )
    monkeypatch.setattr(
        disposition_module.gate_records,
        "list_task_owner_gates",
        lambda _pool, *, task_id: [approved_gate] if task_id == _TASK_ID else [],
    )
    monkeypatch.setattr(
        disposition_module.execution_records,
        "list_task_executions",
        lambda _pool, *, task_id: [],
    )


def _dispose(
    *,
    expected_status: TaskStatus = TaskStatus.IMPLEMENTING,
    expected_current_owner_gate_id: UUID | None = None,
    subject: dict[str, str] | None = None,
    refusal_reason: str = "queue_unavailable",
) -> Any:
    return dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=expected_status,
        expected_current_owner_gate_id=expected_current_owner_gate_id,
        invocation_kind="task_authorized_implementation",
        subject=subject if subject is not None else {"owner_gate_id": str(_OWNER_GATE_ID)},
        refusal_reason=refusal_reason,
    )


def test_a_current_refused_continuation_installs_the_truthful_type_b_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The proven current post-write subject receives the Type B
    ``BLOCK_RESOLUTION`` diagnostic fallback with the truthful pre-effect
    refusal evidence and the exact committed subject facts (issue #513)."""
    task = _task()
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)

    blocked = _dispose()

    assert blocked is not None and blocked.status is TaskStatus.BLOCKED
    assert calls["account"] == _PROFILE_ID
    install = calls["install"]
    assert install["workspace_id"] == _WORKSPACE_ID
    assert install["task_id"] == _TASK_ID
    assert install["expected_state_token"] == _STATE_TOKEN
    assert install["expected_status"] is TaskStatus.IMPLEMENTING
    assert install["expected_current_owner_gate_id"] is None
    assert install["gate_type"] is OwnerGateType.BLOCK_RESOLUTION
    assert install["block_reason"] is TaskBlockReason.UNKNOWN
    context = install["block_context"]
    assert context["continuation_kind"] == "task_authorized_implementation"
    assert context["submission_outcome"] == "known_refused"
    assert context["refusal_reason"] == "queue_unavailable"
    assert context["effect_evidence"] == "pre_effect_not_applied"
    assert context["owner_gate_id"] == str(_OWNER_GATE_ID)


def test_a_moved_on_subject_applies_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stale invocation's refusal owns nothing: a subject that moved to a
    different status or gained a gate since the committing operation applies
    no block — the durable state, not this refusal, decides the outcome."""
    for drifted_task in (
        _task(status=TaskStatus.WAITING_FOR_OWNER),
        _task(current_owner_gate_id=_OWNER_GATE_ID),
    ):
        calls: dict[str, Any] = {}
        _wire(monkeypatch, task=drifted_task, calls=calls)

        # The caller's committed post-write facts are unchanged; the durable
        # subject drifted.
        result = _dispose()

        assert result is None
        assert "install" not in calls


def test_a_foreign_or_missing_task_applies_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task = None
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)

    assert _dispose() is None
    assert "install" not in calls


def test_malformed_commands_fail_closed_before_any_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task = _task()
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)

    with pytest.raises(InvalidCommandError):
        dispose_refused_workflow_continuation(
            _POOL,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            profile_id=_PROFILE_ID,
            expected_state_token=_STATE_TOKEN,
            expected_status=TaskStatus.IMPLEMENTING,
            expected_current_owner_gate_id=None,
            invocation_kind="task_authorized_implementation",
            subject={"": "value"},
            refusal_reason="queue_unavailable",
        )
    with pytest.raises(InvalidCommandError):
        _dispose(refusal_reason=" ")

    assert "install" not in calls


# --- the competing-claim re-proof (issue #513 review) -------------------------


def test_an_existing_reservation_prevents_the_refusal_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reserved review dispatch commits exactly one unfinalized
    ReviewIteration without rotating the Task token: with the Task token,
    status, and gate unchanged, a duplicate refusal of that already-claimed
    continuation applies nothing — it never blocks another invocation's live
    work (issue #513 review)."""
    task = _task()
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)
    loop = SimpleNamespace(
        id=_LOOP_ID,
        workspace_id=_WORKSPACE_ID,
        purpose=ReviewLoopPurpose.PLANNING,
        status=ReviewLoopStatus.OPEN,
    )
    reserved = SimpleNamespace(id=uuid4(), outcome=None)
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_task_review_loops",
        lambda _pool, *, task_id, status: [loop] if task_id == _TASK_ID else [],
    )
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_review_loop_iterations",
        lambda _pool, *, review_loop_id: [reserved] if review_loop_id == loop.id else [],
    )

    result = dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=TaskStatus.PLANNING,
        expected_current_owner_gate_id=None,
        invocation_kind="task_planning_review",
        subject={"plan_revision_id": str(_PLAN_REVISION_ID)},
        refusal_reason="executor_saturated",
    )

    assert result is None
    assert "install" not in calls


def test_a_committed_compose_claim_prevents_the_refusal_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The F2 competing-claim guard (the #508 pattern): any committed
    ``PR_COMPOSE_DISPATCH`` claim for the re-proven approved gate means the
    composition was already claimed, whatever its outcome — the duplicate
    refusal applies nothing even with the Task facts unchanged."""
    task = _task(status=TaskStatus.WAITING_FOR_OWNER)
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)
    approved_gate = SimpleNamespace(
        id=_PR_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        gate_type=OwnerGateType.PR_AUTHORIZATION,
        status=OwnerGateStatus.APPROVED,
    )
    monkeypatch.setattr(
        disposition_module.gate_records,
        "get_owner_gate",
        lambda _pool, *, owner_gate_id: approved_gate if owner_gate_id == _PR_GATE_ID else None,
    )
    committed_claim = SimpleNamespace(id=uuid4())
    monkeypatch.setattr(
        disposition_module.send_claim_records,
        "get_task_runtime_send_claim_for_subject",
        lambda _pool, *, task_id, kind, review_iteration_id=None, owner_gate_id=None: (
            committed_claim if kind is TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH else None
        ),
    )

    result = dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=TaskStatus.WAITING_FOR_OWNER,
        expected_current_owner_gate_id=None,
        invocation_kind="task_pr_composition",
        subject={"owner_gate_id": str(_PR_GATE_ID)},
        refusal_reason="executor_saturated",
    )

    assert result is None
    assert "install" not in calls


def test_an_unreprovable_subject_prevents_the_refusal_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The caller-supplied subject is never trusted: a subject identifier
    that does not re-prove against durable state (a foreign gate) fails the
    unclaimed-eligibility proof and applies nothing."""
    task = _task(status=TaskStatus.WAITING_FOR_OWNER)
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)
    monkeypatch.setattr(
        disposition_module.gate_records,
        "get_owner_gate",
        lambda _pool, *, owner_gate_id: None,
    )

    result = dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=TaskStatus.WAITING_FOR_OWNER,
        expected_current_owner_gate_id=None,
        invocation_kind="task_pr_composition",
        subject={"owner_gate_id": str(_PR_GATE_ID)},
        refusal_reason="executor_saturated",
    )

    assert result is None
    assert "install" not in calls


def test_a_finalized_review_of_the_exact_subject_prevents_the_refusal_disposition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ordinary REVIEW seam's own eligibility (issues #335/#338): an
    iteration that already binds the exact current plan revision or the
    canonical PR's exact reconciled head — finalized CHANGES_REQUESTED
    included — means the exact subject was already reviewed and the
    decision's own continuation (the Producer revision or the in-budget
    remediation dispatch) owns the workflow. A duplicate refusal of that
    review submission applies nothing even with the Task authority
    unchanged, so it can never block healthy Producer work."""
    _HEAD_SHA = "c" * 40
    _PR_RECORD_ID = UUID("0f1c2d3e-4a5b-6c7d-8e9f-00000000000b")

    finalized = SimpleNamespace(
        id=uuid4(),
        plan_revision_id=_PLAN_REVISION_ID,
        task_pull_request_id=None,
        reviewed_head_sha=None,
        outcome=ReviewOutcome.CHANGES_REQUESTED,
    )

    # The planning family: the finalized iteration binds the exact current
    # plan revision; the Task authority is unchanged.
    task = _task(status=TaskStatus.PLANNING)
    calls: dict[str, Any] = {}
    _wire(monkeypatch, task=task, calls=calls)
    planning_loop = SimpleNamespace(
        id=_LOOP_ID,
        workspace_id=_WORKSPACE_ID,
        purpose=ReviewLoopPurpose.PLANNING,
        status=ReviewLoopStatus.OPEN,
    )
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_task_review_loops",
        lambda _pool, *, task_id, status: [planning_loop] if task_id == _TASK_ID else [],
    )
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_review_loop_iterations",
        lambda _pool, *, review_loop_id: [finalized] if review_loop_id == planning_loop.id else [],
    )

    result = dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=TaskStatus.PLANNING,
        expected_current_owner_gate_id=None,
        invocation_kind="task_planning_review",
        subject={"plan_revision_id": str(_PLAN_REVISION_ID)},
        refusal_reason="executor_saturated",
    )

    assert result is None
    assert "install" not in calls

    # The PR family: the finalized iteration binds the canonical PR's exact
    # reconciled head; the Task authority is unchanged.
    pr_task = _task(status=TaskStatus.REVIEWING)
    pr_calls: dict[str, Any] = {}
    _wire(monkeypatch, task=pr_task, calls=pr_calls)
    canonical = SimpleNamespace(id=_PR_RECORD_ID, head_sha=_HEAD_SHA)
    monkeypatch.setattr(
        disposition_module,
        "require_canonical_task_pull_request",
        lambda _pool, *, task: canonical,
    )
    pr_loop = SimpleNamespace(
        id=_LOOP_ID,
        workspace_id=_WORKSPACE_ID,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        status=ReviewLoopStatus.OPEN,
    )
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_task_review_loops",
        lambda _pool, *, task_id, status: [pr_loop] if task_id == _TASK_ID else [],
    )
    finalized_pr = SimpleNamespace(
        id=uuid4(),
        plan_revision_id=None,
        task_pull_request_id=_PR_RECORD_ID,
        reviewed_head_sha=_HEAD_SHA,
        outcome=ReviewOutcome.CHANGES_REQUESTED,
    )
    monkeypatch.setattr(
        disposition_module.review_records,
        "list_review_loop_iterations",
        lambda _pool, *, review_loop_id: [finalized_pr] if review_loop_id == pr_loop.id else [],
    )

    pr_result = dispose_refused_workflow_continuation(
        _POOL,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        profile_id=_PROFILE_ID,
        expected_state_token=_STATE_TOKEN,
        expected_status=TaskStatus.REVIEWING,
        expected_current_owner_gate_id=None,
        invocation_kind="task_pr_review",
        subject={"task_pull_request_id": str(_PR_RECORD_ID)},
        refusal_reason="executor_saturated",
    )

    assert pr_result is None
    assert "install" not in pr_calls
