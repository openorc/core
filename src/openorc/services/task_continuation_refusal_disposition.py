"""The guarded durable disposition of definitively refused ordinary workflow
continuations (issue #513).

An authorized workflow continuation — the E5→E6 authorized implementation,
the E7→E8 PR composition, the plan-result review round, the settled
publication's and verified remediation's PR review, and the post-transition
initial-plan dispatch — is submitted through the executing process's F1
submission seam strictly after its committing operation settled. A
positively known refusal of that submission is a definitively known
non-delivery of current authorized work with no applicable supported
recovery path: without a disposition the Task stays at its committed
pre-continuation state with no gate and no recovery trigger, stranded.

This module owns the ONE shared guarded disposition for those refusals:

- Only a definitively known refusal is disposed. An accepted submission is
  delivery, and an uncertain submission is neither acceptance nor proven
  non-delivery — neither ever reaches this seam, and no uncertain or
  accepted outcome is ever reported as non-delivery.
- One short composed transaction re-derives the exact committed authority
  and currentness under the Task row lock first: the approving/owning
  Profile's account-operational barrier, the exact Workspace/Task subject
  under the caller's expected ``state_token``, and the exact post-write
  status and current-gate identity the committing operation left. A
  foreign, archived, moved-on, already-gated, already-claimed, or
  already-admitted subject applies NOTHING — a stale or duplicate
  invocation's refusal never blocks healthy work that has already advanced
  or reserved the corresponding operation (the #508 competing-claim guard
  pattern).
- The disposition records truthful invocation- and subject-specific
  pre-effect evidence in the canonical blocking context — the continuation
  kind, the known-refused submission outcome with its typed refusal reason,
  the pre-effect non-delivery marker, and the exact subject identifiers the
  caller committed — and installs the Type B ``BLOCK_RESOLUTION`` diagnostic
  fallback through the shared exceptional blocking foundation (the #508/#511
  guarded pattern): the authoritative Level 3 catalog selects the gate type,
  the installer owns the one atomic block/gate/transition/audit composition,
  and no new durable identity machinery, episode ledger, or recovery
  framework is created. A refused submission never fabricated a dispatch or
  a receipt, and this disposition never claims one.
- The committed Owner decision is never reversed or re-approved, the
  failure is never attributed to another invocation's claimed work (the
  guarded currentness proof runs under the same lock that serializes every
  competing control), and the ordinary Cancel action stays available
  through the existing blocked-Task cancellation eligibility the installed
  gate participates in.

The session-resume family is deliberately NOT served here: its refusals
route through the resume record's own established non-delivery accounting
and Level 2/3 disposition composition (issue #509 machinery), which this
module's generic fallback must never duplicate or bypass.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final
from uuid import UUID

from openorc.domain.blocks import TaskBlockReason, canonical_task_block_context
from openorc.domain.executions import ExecutionStatus
from openorc.domain.gates import OwnerGateStatus, OwnerGateType
from openorc.domain.reviews import ReviewLoopPurpose, ReviewLoopStatus
from openorc.domain.send_claims import TaskRuntimeSendClaimKind
from openorc.domain.tasks import Task, TaskPlanningBootstrapStage, TaskStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence import executions as execution_records
from openorc.persistence import gates as gate_records
from openorc.persistence import reviews as review_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import tasks as task_records
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import InvalidCommandError
from openorc.services.event_coordination import owner_actor
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.task_exceptional_blocking import install_exceptional_block_gate
from openorc.services.task_level3_blocking_catalog import classify_blocking_case
from openorc.services.task_subject_guards import (
    require_canonical_task_pull_request,
    require_current_task,
)
from openorc.services.transaction_composition import composed_transaction

__all__ = ["dispose_refused_workflow_continuation"]


_SERVICE_TRACER_SCOPE: Final[str] = "openorc.services.task_continuation_refusal_disposition"
_DISPOSITION_SPAN_NAME: Final[str] = (
    "task_continuation_refusal_disposition.dispose_refused_workflow_continuation"
)

# The truthful pre-effect marker the disposition records in the blocking
# context: the refused submission applied no effect, so the known-refused
# block never carries a fabricated dispatch, receipt, or outcome claim.
_PRE_EFFECT_NOT_APPLIED: Final[str] = "pre_effect_not_applied"

# The settled coarse blocking reason of a definitively refused external
# submission: the same reason vocabulary the Level 2 escalation maps the
# known external-operation failure code to. The typed refusal reason and
# the exact subject facts ride the canonical context unchanged.
_BLOCK_REASON: Final[TaskBlockReason] = TaskBlockReason.UNKNOWN

# The Execution statuses whose runtime work is still outstanding (the same
# open-execution set the cancellation accounting and the resume derivation
# use): a reserved or claimed implementation attempt is another invocation's
# live work.
_OPEN_EXECUTION_STATUSES: Final[frozenset[ExecutionStatus]] = frozenset(
    {
        ExecutionStatus.QUEUED,
        ExecutionStatus.RUNNING,
        ExecutionStatus.PAUSED,
        ExecutionStatus.PAUSED_FOR_APPROVAL,
    }
)

# The closed operation-kind vocabulary of the submitted F1 continuations this
# seam disposes (the stable ``OperationKind`` values of the shared invocation
# boundary, carried as strings so this service never imports a transport
# module). Each kind pairs with exactly one family-specific unclaimed
# eligibility contract below; an unrecognized kind has no proven contract and
# fails closed.
_IMPLEMENTATION_KIND: Final[str] = "task_authorized_implementation"
_PR_COMPOSITION_KIND: Final[str] = "task_pr_composition"
_PLANNING_REVIEW_KIND: Final[str] = "task_planning_review"
_PR_REVIEW_KIND: Final[str] = "task_pr_review"
_BOOTSTRAP_INITIAL_PLAN_KIND: Final[str] = "task_planning_bootstrap_and_initial_plan"


def _require_uuid_command(value: object, name: str) -> UUID:
    """Reject a malformed UUID command argument before any state is touched."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")
    return value


def _require_non_empty_string(value: object, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidCommandError(f"{name} must be a non-empty string")
    return value


def _subject_uuid(subject: Mapping[str, str], key: str) -> UUID | None:
    """Parse one caller-supplied subject identifier, or ``None`` when absent
    or malformed — a subject this seam cannot re-prove is never trusted."""
    value = subject.get(key)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def _implementation_subject_unclaimed(transaction_pool: DatabasePool, *, task: Task) -> bool:
    """The E6 implementation continuation's unclaimed eligibility.

    The executing dispatch reserves and claims the attempt's Execution while
    retaining the existing Task authority (no token rotation), so the
    Task-level checks alone cannot distinguish this refusal from a duplicate
    submission's: any open Execution is another invocation's claimed or
    admitted work. The exact authorized subject is additionally re-proven
    from durable state — exactly one APPROVED
    ``IMPLEMENTATION_AUTHORIZATION`` gate bound to the Task's current plan
    revision, the historical gate the E5 approval committed."""
    if task.current_plan_revision_id is None:
        return False
    approved = [
        gate
        for gate in gate_records.list_task_owner_gates(transaction_pool, task_id=task.id)
        if gate.workspace_id == task.workspace_id
        and gate.gate_type is OwnerGateType.IMPLEMENTATION_AUTHORIZATION
        and gate.status is OwnerGateStatus.APPROVED
        and gate.plan_revision_id == task.current_plan_revision_id
    ]
    if len(approved) != 1:
        return False
    for execution in execution_records.list_task_executions(transaction_pool, task_id=task.id):
        if execution.status in _OPEN_EXECUTION_STATUSES:
            return False
    return True


def _pr_composition_subject_unclaimed(
    transaction_pool: DatabasePool, *, task: Task, subject: Mapping[str, str]
) -> bool:
    """The E8 PR-composition continuation's unclaimed eligibility.

    The exact authorized subject is re-proven from durable state — the
    addressed gate must be this Task's APPROVED ``PR_AUTHORIZATION`` gate —
    and the F2 competing-claim guard applies: any committed
    ``PR_COMPOSE_DISPATCH`` claim for that exact gate means the composition
    was already claimed, whatever its outcome (issue #508 pattern)."""
    gate_id = _subject_uuid(subject, "owner_gate_id")
    if gate_id is None:
        return False
    gate = gate_records.get_owner_gate(transaction_pool, owner_gate_id=gate_id)
    if (
        gate is None
        or gate.workspace_id != task.workspace_id
        or gate.task_id != task.id
        or gate.gate_type is not OwnerGateType.PR_AUTHORIZATION
        or gate.status is not OwnerGateStatus.APPROVED
    ):
        return False
    return (
        send_claim_records.get_task_runtime_send_claim_for_subject(
            transaction_pool,
            task_id=task.id,
            kind=TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH,
            owner_gate_id=gate.id,
        )
        is None
    )


def _planning_review_subject_unclaimed(
    transaction_pool: DatabasePool, *, task: Task, subject: Mapping[str, str]
) -> bool:
    """The planning-review continuation's unclaimed eligibility.

    The exact addressed revision is re-proven against the locked Task's
    current plan revision, and the ordinary REVIEW seam's own eligibility
    applies: any iteration in the Task's OPEN planning loop that already
    binds the current revision — reserved or finalized alike, the
    ``_require_no_iteration_for_current_revision`` condition — means the
    exact subject was already reserved or already reviewed, and the
    decision's own continuation (the presentation after an acceptance, the
    Producer revision after an in-budget change request) owns the workflow;
    any unfinalized iteration for another subject is still another
    invocation's reserved dispatch. Neither shape may ever be blocked by a
    duplicate refusal."""
    revision_id = _subject_uuid(subject, "plan_revision_id")
    if revision_id is None or revision_id != task.current_plan_revision_id:
        return False
    for loop in review_records.list_task_review_loops(
        transaction_pool, task_id=task.id, status=ReviewLoopStatus.OPEN
    ):
        if loop.workspace_id != task.workspace_id or loop.purpose is not ReviewLoopPurpose.PLANNING:
            continue
        for iteration in review_records.list_review_loop_iterations(
            transaction_pool, review_loop_id=loop.id
        ):
            if iteration.plan_revision_id == revision_id:
                return False
            if iteration.outcome is None:
                return False
    return True


def _pr_review_subject_unclaimed(
    transaction_pool: DatabasePool, *, task: Task, subject: Mapping[str, str]
) -> bool:
    """The PR-review continuation's unclaimed eligibility.

    The exact addressed subject is re-proven as the Task's canonical pull
    request, and the ordinary REVIEW seam's own eligibility applies: any
    iteration in the Task's OPEN PR-review loop that already binds the
    canonical PR's exact reconciled head — reserved or finalized alike, the
    ``_require_no_iteration_for_current_head`` condition — means the exact
    subject was already reserved or already reviewed, and the decision's own
    continuation (the in-budget remediation dispatch) owns the workflow; any
    unfinalized iteration for another subject is still another invocation's
    reserved dispatch. Neither shape may ever be blocked by a duplicate
    refusal."""
    pull_request_id = _subject_uuid(subject, "task_pull_request_id")
    if pull_request_id is None:
        return False
    pull_request = require_canonical_task_pull_request(transaction_pool, task=task)
    if pull_request.id != pull_request_id:
        return False
    for loop in review_records.list_task_review_loops(
        transaction_pool, task_id=task.id, status=ReviewLoopStatus.OPEN
    ):
        if (
            loop.workspace_id != task.workspace_id
            or loop.purpose is not ReviewLoopPurpose.PR_REVIEW
        ):
            continue
        for iteration in review_records.list_review_loop_iterations(
            transaction_pool, review_loop_id=loop.id
        ):
            if (
                iteration.task_pull_request_id == pull_request.id
                and iteration.reviewed_head_sha == pull_request.head_sha
            ):
                return False
            if iteration.outcome is None:
                return False
    return True


def _bootstrap_initial_plan_subject_unclaimed(
    transaction_pool: DatabasePool, *, task: Task
) -> bool:
    """The post-transition initial-plan dispatch's unclaimed eligibility.

    The bootstrap stage advances independently of the Task token, so the
    settled ``ready_for_planning`` stage is re-proven, and the F2
    competing-claim guard applies: any committed ``INITIAL_PLAN_DISPATCH``
    claim means the initial-plan dispatch was already claimed (issue #508
    pattern)."""
    evidence = task_records.get_task_planning_bootstrap_evidence(transaction_pool, task_id=task.id)
    if evidence is None or evidence.stage is not TaskPlanningBootstrapStage.READY_FOR_PLANNING:
        return False
    return (
        send_claim_records.get_task_runtime_send_claim_for_subject(
            transaction_pool,
            task_id=task.id,
            kind=TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
        )
        is None
    )


def _continuation_subject_unclaimed(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    invocation_kind: str,
    subject: Mapping[str, str],
) -> bool:
    """Re-prove the exact subject and its unclaimed continuation eligibility.

    The Task-level checks alone are insufficient: several executing dispatches
    reserve their durable attempt (a ReviewIteration reservation, an Execution
    claim, an F2 send claim) without rotating the Task token, so a duplicate
    refused submission can carry identical Task facts while another
    invocation's work is already claimed or admitted. Each family re-proves
    its own exact subject and competing-claim facts from durable state under
    the same transaction; an unrecognized kind has no proven contract and
    fails closed (issue #513 review).
    """
    if invocation_kind == _IMPLEMENTATION_KIND:
        return _implementation_subject_unclaimed(transaction_pool, task=task)
    if invocation_kind == _PR_COMPOSITION_KIND:
        return _pr_composition_subject_unclaimed(transaction_pool, task=task, subject=subject)
    if invocation_kind == _PLANNING_REVIEW_KIND:
        return _planning_review_subject_unclaimed(transaction_pool, task=task, subject=subject)
    if invocation_kind == _PR_REVIEW_KIND:
        return _pr_review_subject_unclaimed(transaction_pool, task=task, subject=subject)
    if invocation_kind == _BOOTSTRAP_INITIAL_PLAN_KIND:
        return _bootstrap_initial_plan_subject_unclaimed(transaction_pool, task=task)
    return False


def dispose_refused_workflow_continuation(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    profile_id: UUID,
    expected_state_token: UUID,
    expected_status: TaskStatus,
    expected_current_owner_gate_id: UUID | None,
    invocation_kind: str,
    subject: Mapping[str, str],
    refusal_reason: str,
) -> Task | None:
    """Dispose one definitively refused authorized workflow continuation.

    One short composed transaction: the accountable Profile's
    account-operational barrier is re-proved first, then the exact committed
    subject is re-derived under the Task row lock — the exact Task under the
    caller's expected ``state_token`` still in the exact post-write status
    and current-gate identity the committing operation left. A foreign,
    archived, terminalized, moved-on, or already-gated subject applies
    NOTHING and returns ``None`` — the stale invocation's refusal never
    blocks healthy work that has already advanced, and the durable state
    owns every later outcome.

    On the proven current subject the disposition installs the Type B
    ``BLOCK_RESOLUTION`` diagnostic fallback atomically — the fresh
    unresolved TaskBlock carrying the truthful pre-effect refusal evidence,
    its pending diagnostic OwnerGate, the blocked transition with one
    rotated token, and the audit pair — through the shared exceptional
    blocking foundation, and returns the blocked Task. The caller supplies
    only typed facts it already proved; the guarded currentness re-proof
    inside the installation is the durable backstop.

    This seam never runs for an accepted or uncertain submission, never
    reverses or re-approves the committed Owner decision, and never
    attributes the refusal to another invocation's claimed work.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(expected_state_token, "expected_state_token")
    if expected_current_owner_gate_id is not None:
        _require_uuid_command(expected_current_owner_gate_id, "expected_current_owner_gate_id")
    if not isinstance(expected_status, TaskStatus):
        raise InvalidCommandError("expected_status must be a TaskStatus")
    _require_non_empty_string(invocation_kind, "invocation_kind")
    _require_non_empty_string(refusal_reason, "refusal_reason")
    if not isinstance(subject, Mapping) or not all(
        isinstance(key, str) and key.strip() and isinstance(value, str) and value.strip()
        for key, value in subject.items()
    ):
        raise InvalidCommandError("subject must be a mapping of non-empty string identifiers")
    with application_span(_SERVICE_TRACER_SCOPE, _DISPOSITION_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_DISPOSITION_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        # The truthful invocation- and subject-specific pre-effect evidence:
        # safe machine facts only, composed through the blocking context's
        # own canonicalizer so a malformed composition fails closed here.
        context = canonical_task_block_context(
            {
                "continuation_kind": invocation_kind,
                "submission_outcome": "known_refused",
                "refusal_reason": refusal_reason,
                "effect_evidence": _PRE_EFFECT_NOT_APPLIED,
                **dict(subject),
            }
        )
        with composed_transaction(pool) as transaction_pool:
            require_account_operational(transaction_pool, profile_id=profile_id)
            locked = task_records.get_task_for_update(transaction_pool, task_id)
            if locked is None or locked.workspace_id != workspace_id:
                return None
            task = require_current_task(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                expected_state_token=expected_state_token,
            )
            if (
                task.status is not expected_status
                or task.current_owner_gate_id != expected_current_owner_gate_id
            ):
                # The subject the committed operation left has moved on or
                # gained a gate: this stale refusal owns nothing, and the
                # durable state — not this invocation — decides what the
                # Task's outstanding work is.
                return None
            if not _continuation_subject_unclaimed(
                transaction_pool,
                task=task,
                invocation_kind=invocation_kind,
                subject=subject,
            ):
                # The continuation's exact subject is already claimed or
                # admitted by another invocation (a reserved review
                # iteration, a claimed Execution, a committed F2 send claim),
                # or the supplied subject does not re-prove against durable
                # state: this refusal never blocks that invocation's live
                # work (issue #513 review).
                return None
            # F8b (issue #287): the authoritative Level 3 catalog selects the
            # exceptional OwnerGate case. A refusal disposition declares no
            # supported condition: the policy selects the Type B diagnostic
            # fallback, and the installer's guarded currentness re-proof is
            # the durable backstop under the same lock.
            gate_type = classify_blocking_case(None, context, _BLOCK_REASON)
            installation = install_exceptional_block_gate(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                expected_state_token=task.state_token,
                expected_status=task.status,
                expected_current_owner_gate_id=task.current_owner_gate_id,
                gate_type=gate_type,
                block_reason=_BLOCK_REASON,
                block_context=context,
                actor=owner_actor(profile_id),
            )
            return installation.task
