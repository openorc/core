"""Domain tests for OwnerGate (issues #24, #258, #286).

Ordinary deterministic tests: no database, no network. These prove the
human-authority invariants later persistence and workflow-service behavior
inherit: the settled nine-type and five-status vocabularies, the per-type
exact-subject binding (TaskBlock-only subjects for the five exceptional
types), the fixed exceptional action vocabulary (Cancel Task only for
BLOCK_RESOLUTION and the legacy GITHUB_STATE_MISMATCH; menued non-Cancel
decisions for GITHUB_ISSUE_CHANGE, COST_LIMIT, and OWNER_ABORT),
resolution coherence (one terminal stamp), and the exact field set (no Task status, no
optimistic-concurrency token, and no updated_at — a resolved gate is
immutable history with no update path).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from openorc.domain.gates import (
    ExceptionalOwnerGateAction,
    OwnerGate,
    OwnerGateDomainError,
    OwnerGateStatus,
    OwnerGateType,
    exceptional_owner_gate_actions,
    owner_gate_field_names,
)

_CREATED_AT = datetime(2026, 9, 17, 10, 0, 0, tzinfo=UTC)
_DECIDED_AT = datetime(2026, 9, 17, 11, 0, 0, tzinfo=UTC)


def _gate(**overrides: Any) -> OwnerGate:
    """Build one valid pending gate with optional field overrides."""
    values: dict[str, Any] = {
        "id": uuid4(),
        "workspace_id": uuid4(),
        "task_id": uuid4(),
        "gate_type": OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
        "status": OwnerGateStatus.PENDING,
        "plan_revision_id": uuid4(),
        "subject_head_sha": None,
        "task_pull_request_id": None,
        "task_block_id": None,
        "decided_at": None,
        "created_at": _CREATED_AT,
    }
    values.update(overrides)
    return OwnerGate(**values)


def test_gate_type_vocabulary_is_exactly_the_nine_settled_decisions() -> None:
    assert {member.value for member in OwnerGateType} == {
        "implementation_authorization",
        "pr_authorization",
        "merge_decision",
        "review_resolution",
        "block_resolution",
        "github_issue_change",
        "github_state_mismatch",
        "cost_limit",
        "owner_abort",
    }


def test_gate_status_vocabulary_is_exactly_the_five_settled_statuses() -> None:
    assert {member.value for member in OwnerGateStatus} == {
        "pending",
        "approved",
        "rejected",
        "cancelled",
        "settled",
    }


def test_gate_rejects_non_vocabulary_type_and_status() -> None:
    with pytest.raises(OwnerGateDomainError):
        _gate(gate_type="chat_decision")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(status="deferred")  # type: ignore[arg-type]


def test_implementation_authorization_binds_exactly_the_plan_revision() -> None:
    revision_id = uuid4()
    gate = _gate(gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION, plan_revision_id=revision_id)
    assert gate.plan_revision_id == revision_id
    assert gate.subject_head_sha is None
    # A head SHA instead of the plan revision is the wrong subject.
    with pytest.raises(OwnerGateDomainError):
        _gate(gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION, plan_revision_id=None)
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
            subject_head_sha="0123456789abcdef",
        )
    # An ordinary gate never binds a TaskBlock subject (issue #258).
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
            task_block_id=uuid4(),
        )


def test_pr_authorization_binds_exactly_the_head_sha_without_pr_binding() -> None:
    # PR_AUTHORIZATION happens before the canonical PR exists: its subject
    # is only the exact committed Producer head SHA — no PlanRevision and
    # no TaskPullRequest binding.
    gate = _gate(
        gate_type=OwnerGateType.PR_AUTHORIZATION,
        plan_revision_id=None,
        subject_head_sha="0123456789abcdef0123456789abcdef01234567",
        task_pull_request_id=None,
    )
    assert gate.subject_head_sha == "0123456789abcdef0123456789abcdef01234567"
    assert gate.task_pull_request_id is None
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.PR_AUTHORIZATION,
            plan_revision_id=uuid4(),
            subject_head_sha=None,
        )
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.PR_AUTHORIZATION,
            plan_revision_id=None,
            subject_head_sha="",
        )
    # A PR-subject form of pr_authorization does not exist: the gate fires
    # before the canonical PR exists.
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.PR_AUTHORIZATION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=uuid4(),
        )
    # An ordinary gate never binds a TaskBlock subject (issue #258).
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.PR_AUTHORIZATION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_block_id=uuid4(),
        )


def test_merge_decision_binds_exactly_the_pr_plus_exact_head_sha() -> None:
    # A MERGE_DECISION binds the canonical TaskPullRequest plus the exact
    # reviewed/authorized head SHA: a PR-subject gate is never representable
    # as a bare head SHA.
    pr_id = uuid4()
    gate = _gate(
        gate_type=OwnerGateType.MERGE_DECISION,
        plan_revision_id=None,
        subject_head_sha="0123456789abcdef0123456789abcdef01234567",
        task_pull_request_id=pr_id,
    )
    assert gate.task_pull_request_id == pr_id
    assert gate.subject_head_sha == "0123456789abcdef0123456789abcdef01234567"
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.MERGE_DECISION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=None,
        )
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.MERGE_DECISION,
            plan_revision_id=uuid4(),
            subject_head_sha=None,
            task_pull_request_id=pr_id,
        )
    # An ordinary gate never binds a TaskBlock subject (issue #258).
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.MERGE_DECISION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=pr_id,
            task_block_id=uuid4(),
        )


def test_review_resolution_binds_exactly_one_subject() -> None:
    # Either the exhausted planning PlanRevision, or the PR-review subject
    # as TaskPullRequest plus exact head SHA — never both forms, never
    # neither, and never a bare head SHA without the canonical PR.
    resolved_plan = _gate(
        gate_type=OwnerGateType.REVIEW_RESOLUTION,
        plan_revision_id=uuid4(),
        subject_head_sha=None,
        task_pull_request_id=None,
    )
    assert resolved_plan.plan_revision_id is not None
    pr_id = uuid4()
    resolved_pr = _gate(
        gate_type=OwnerGateType.REVIEW_RESOLUTION,
        plan_revision_id=None,
        subject_head_sha="0123456789abcdef0123456789abcdef01234567",
        task_pull_request_id=pr_id,
    )
    assert resolved_pr.task_pull_request_id == pr_id
    assert resolved_pr.subject_head_sha == "0123456789abcdef0123456789abcdef01234567"
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=uuid4(),
            subject_head_sha="0123456789abcdef",
        )
    # Bare head SHA without the canonical PR: not a subject form.
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=None,
        )
    # Both subject forms at once: forbidden.
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=uuid4(),
            subject_head_sha=None,
            task_pull_request_id=pr_id,
        )
    # Neither subject form: forbidden.
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=None,
            subject_head_sha=None,
        )
    # An ordinary gate never binds a TaskBlock subject (issue #258).
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=uuid4(),
            task_block_id=uuid4(),
        )
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=None,
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=pr_id,
            task_block_id=uuid4(),
        )


def test_review_resolution_rejects_wrong_type_subject_ids() -> None:
    # The nullable UUID subject fields are validated independently of
    # subject-form selection (issue #25 review amendment): a wrong-type
    # non-NULL id is a caller error and can never masquerade as an absent
    # subject that silently selects the other subject form.
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id="not-a-uuid",  # type: ignore[arg-type]
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id=uuid4(),
        )
    with pytest.raises(OwnerGateDomainError):
        _gate(
            gate_type=OwnerGateType.REVIEW_RESOLUTION,
            plan_revision_id=uuid4(),
            subject_head_sha="0123456789abcdef0123456789abcdef01234567",
            task_pull_request_id="not-a-uuid",  # type: ignore[arg-type]
        )


def test_exceptional_gates_bind_exactly_one_task_block_subject() -> None:
    # The exceptional types (issues #258, #286) bind exactly one unresolved
    # TaskBlock as their only subject: task_block_id is required and every
    # other subject form is NULL.
    block_id = uuid4()
    for gate_type in (
        OwnerGateType.BLOCK_RESOLUTION,
        OwnerGateType.GITHUB_ISSUE_CHANGE,
        OwnerGateType.GITHUB_STATE_MISMATCH,
        OwnerGateType.COST_LIMIT,
        OwnerGateType.OWNER_ABORT,
    ):
        gate = _gate(
            gate_type=gate_type,
            plan_revision_id=None,
            subject_head_sha=None,
            task_pull_request_id=None,
            task_block_id=block_id,
        )
        assert gate.task_block_id == block_id
        assert gate.plan_revision_id is None
        assert gate.subject_head_sha is None
        assert gate.task_pull_request_id is None


def test_exceptional_gates_reject_mixed_or_empty_subjects() -> None:
    # Invalid mixed subjects and the empty subject are all domain errors.
    for gate_type in (
        OwnerGateType.BLOCK_RESOLUTION,
        OwnerGateType.GITHUB_ISSUE_CHANGE,
        OwnerGateType.GITHUB_STATE_MISMATCH,
        OwnerGateType.COST_LIMIT,
        OwnerGateType.OWNER_ABORT,
    ):
        # No subject at all: an exceptional gate is always block-bound.
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=gate_type,
                plan_revision_id=None,
                subject_head_sha=None,
                task_pull_request_id=None,
                task_block_id=None,
            )
        # A TaskBlock subject mixed with any other subject form.
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=gate_type,
                plan_revision_id=uuid4(),
                task_block_id=uuid4(),
            )
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=gate_type,
                subject_head_sha="0123456789abcdef0123456789abcdef01234567",
                task_block_id=uuid4(),
            )
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=gate_type,
                task_pull_request_id=uuid4(),
                task_block_id=uuid4(),
            )
        # A wrong-type task_block_id can never masquerade as an absent
        # subject that silently selects an ordinary subject form.
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=gate_type,
                plan_revision_id=None,
                task_block_id="not-a-uuid",  # type: ignore[arg-type]
            )


def test_exceptional_gate_actions_are_a_fixed_domain_vocabulary() -> None:
    # The fixed per-type action mapping (issues #49 §14.1, #288, #537): not
    # a dynamic registry and not an action-execution engine.
    assert exceptional_owner_gate_actions(OwnerGateType.BLOCK_RESOLUTION) == (
        ExceptionalOwnerGateAction.RESUME,
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    assert exceptional_owner_gate_actions(OwnerGateType.GITHUB_ISSUE_CHANGE) == (
        ExceptionalOwnerGateAction.IGNORE,
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    # The legacy GITHUB_STATE_MISMATCH gate (F8e, issue #290) exposes a
    # Cancel-only menu: the retired Try Again decision is gone.
    assert exceptional_owner_gate_actions(OwnerGateType.GITHUB_STATE_MISMATCH) == (
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    assert exceptional_owner_gate_actions(OwnerGateType.COST_LIMIT) == (
        ExceptionalOwnerGateAction.CONTINUE,
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    assert exceptional_owner_gate_actions(OwnerGateType.OWNER_ABORT) == (
        ExceptionalOwnerGateAction.RESUME,
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    # The retired Try Again action (F8e, issue #290) is absent from the
    # fixed vocabulary entirely: no active v1 gate advertises a retry.
    assert {member.value for member in ExceptionalOwnerGateAction} == {
        "cancel_task",
        "ignore",
        "continue",
        "resume",
    }
    # Ordinary gate types carry no exceptional action vocabulary: their
    # decisions remain the settled APPROVED/REJECTED/CANCELLED/SETTLED
    # outcomes, so asking for them fails closed.
    for gate_type in (
        OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
        OwnerGateType.PR_AUTHORIZATION,
        OwnerGateType.MERGE_DECISION,
        OwnerGateType.REVIEW_RESOLUTION,
    ):
        with pytest.raises(OwnerGateDomainError):
            exceptional_owner_gate_actions(gate_type)
    with pytest.raises(OwnerGateDomainError):
        exceptional_owner_gate_actions("chat_decision")  # type: ignore[arg-type]


def test_the_legacy_github_state_mismatch_gate_advertises_no_retry() -> None:
    # F8e (issue #290): the retired Try Again flow is gone. The legacy
    # GITHUB_STATE_MISMATCH vocabulary stays valid for schema
    # compatibility, but it exposes a Cancel-only menu, the retry action
    # vocabulary no longer exists, and no menu advertises any retry.
    assert exceptional_owner_gate_actions(OwnerGateType.GITHUB_STATE_MISMATCH) == (
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )
    assert {member.value for member in ExceptionalOwnerGateAction}.isdisjoint({"retry"})
    for menu in (
        exceptional_owner_gate_actions(OwnerGateType.BLOCK_RESOLUTION),
        exceptional_owner_gate_actions(OwnerGateType.GITHUB_ISSUE_CHANGE),
        exceptional_owner_gate_actions(OwnerGateType.GITHUB_STATE_MISMATCH),
        exceptional_owner_gate_actions(OwnerGateType.COST_LIMIT),
        exceptional_owner_gate_actions(OwnerGateType.OWNER_ABORT),
    ):
        assert all("retry" not in action.value for action in menu)


def test_exceptional_gate_menu_eligibility() -> None:
    """Menu eligibility (issue #288): every exceptional type exposes its
    fixed menu, Cancel Task is the one universal decision, and each
    non-Cancel decision belongs to exactly one menu.
    """
    exceptional_types = (
        OwnerGateType.BLOCK_RESOLUTION,
        OwnerGateType.GITHUB_ISSUE_CHANGE,
        OwnerGateType.GITHUB_STATE_MISMATCH,
        OwnerGateType.COST_LIMIT,
        OwnerGateType.OWNER_ABORT,
    )
    menus = {
        gate_type: exceptional_owner_gate_actions(gate_type) for gate_type in exceptional_types
    }
    # Every menu is a fixed ordered tuple ending in exactly one Cancel
    # Task — the one universal decision, matching the single shared
    # cancellation service (issue #278).
    for menu in menus.values():
        assert isinstance(menu, tuple)
        assert menu[-1] is ExceptionalOwnerGateAction.CANCEL_TASK
        assert menu.count(ExceptionalOwnerGateAction.CANCEL_TASK) == 1
    # Each non-Cancel decision's eligibility (issues #288, #290, #537): no
    # universal Retry exists any more and no exceptional Discuss ever does.
    # Resume belongs to the OWNER_ABORT and BLOCK_RESOLUTION menus since
    # issue #537; Ignore and Continue stay exclusive to their own menus.
    exclusive: tuple[tuple[ExceptionalOwnerGateAction, tuple[OwnerGateType, ...]], ...] = (
        (ExceptionalOwnerGateAction.IGNORE, (OwnerGateType.GITHUB_ISSUE_CHANGE,)),
        (ExceptionalOwnerGateAction.CONTINUE, (OwnerGateType.COST_LIMIT,)),
        (
            ExceptionalOwnerGateAction.RESUME,
            (OwnerGateType.OWNER_ABORT, OwnerGateType.BLOCK_RESOLUTION),
        ),
    )
    for action, expected_types in exclusive:
        holders = tuple(gate_type for gate_type, menu in menus.items() if action in menu)
        assert set(holders) == set(expected_types)
        assert len(holders) == len(expected_types)
    # The Type B diagnostic fallback offers Resume or Cancel Task
    # (issue #537): its safe diagnostics live on the bound TaskBlock
    # itself, and Resume is the guarded continuation service's decision,
    # never a menu-level promise.
    assert menus[OwnerGateType.BLOCK_RESOLUTION] == (
        ExceptionalOwnerGateAction.RESUME,
        ExceptionalOwnerGateAction.CANCEL_TASK,
    )


def test_gate_requires_uuid_identity_fields() -> None:
    with pytest.raises(OwnerGateDomainError):
        _gate(id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(workspace_id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(task_id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(plan_revision_id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(task_pull_request_id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(OwnerGateDomainError):
        _gate(task_block_id="not-a-uuid")  # type: ignore[arg-type]


def test_pending_gate_carries_no_decided_at_stamp() -> None:
    with pytest.raises(OwnerGateDomainError):
        _gate(decided_at=_DECIDED_AT)


def test_resolved_gate_carries_its_decided_at_stamp() -> None:
    gate = _gate(
        status=OwnerGateStatus.APPROVED,
        plan_revision_id=uuid4(),
        subject_head_sha=None,
        decided_at=_DECIDED_AT,
    )
    assert gate.is_resolved and not gate.is_pending
    assert gate.decided_at == _DECIDED_AT
    for status in (OwnerGateStatus.REJECTED, OwnerGateStatus.CANCELLED, OwnerGateStatus.SETTLED):
        with pytest.raises(OwnerGateDomainError):
            _gate(status=status, plan_revision_id=uuid4(), decided_at=None)


def test_settled_is_the_terminal_reviewer_driven_status() -> None:
    # SETTLED (issue #211) is terminal like the Owner outcomes: it carries
    # its decided_at stamp and is immutable resolved history afterwards.
    gate = _gate(
        gate_type=OwnerGateType.REVIEW_RESOLUTION,
        status=OwnerGateStatus.SETTLED,
        decided_at=_DECIDED_AT,
    )
    assert gate.status is OwnerGateStatus.SETTLED
    assert gate.is_resolved and not gate.is_pending
    assert gate.decided_at == _DECIDED_AT


def test_resolved_gate_is_frozen_immutability() -> None:
    gate = _gate(
        status=OwnerGateStatus.APPROVED,
        plan_revision_id=uuid4(),
        decided_at=_DECIDED_AT,
    )
    with pytest.raises(AttributeError):
        gate.status = OwnerGateStatus.REJECTED  # type: ignore[misc]


def test_gate_subject_head_sha_must_be_nonempty_when_set() -> None:
    for bad in ("", "   ", 42):
        with pytest.raises(OwnerGateDomainError):
            _gate(
                gate_type=OwnerGateType.PR_AUTHORIZATION,
                plan_revision_id=None,
                subject_head_sha=bad,
            )


def test_field_set_carries_only_authority_record_facts() -> None:
    # The exact field set is asserted so future drift cannot appear silently:
    # no Task status, no optimistic-concurrency token, no updated_at (a
    # resolved gate is immutable history with no update path), and no
    # duplicated gate data on the Task.
    assert owner_gate_field_names() == frozenset(
        {
            "id",
            "workspace_id",
            "task_id",
            "gate_type",
            "status",
            "plan_revision_id",
            "subject_head_sha",
            "task_pull_request_id",
            "task_block_id",
            "decided_at",
            "created_at",
        }
    )
