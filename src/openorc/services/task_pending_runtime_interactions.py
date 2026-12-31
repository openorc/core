"""Runtime-neutral pending-interaction projection (F2, issue #87).

The small read-only projection of one Task's current outstanding
consequential automated runtime interactions — the exact facts the
stall-observation layer (F2a, issue #238) enumerates without any
runtime-status probe. The projection composes *existing* durable claim
identities plus the F2 runtime-send claims:

- the E1b planning-bootstrap claim with its F2 stage evidence (an
  outstanding PREPARE/control, an outstanding planning-context transition
  after the validated PREPARE result, vs a continuation waiting for E2);
- the F2 pre-send claims (initial PLAN, planning REVISE, PR_COMPOSE) still
  in their claimed state;
- the E3a reserved unfinalized ReviewIteration (the outstanding REVIEW
  dispatch);
- the E6/E9 RUNNING Execution claims (the outstanding implementation or
  remediation attempt).

Eligibility is deliberately conservative and current-work-only: an
operation is listed only while its exact subject is still the Task's
current work on a non-archived, non-terminal, non-``BLOCKED`` Task, in the
active phase its dispatch service requires — a settled or known-non-delivered
claim, a superseded or resolved attempt, a moved-on plan pointer, an
Owner-gated Task, or a READY session merely waiting for an Owner approval or
another workflow step is never listed. The projection makes no
runtime-status probe, decides no block, and normalizes no activity
observation: ``WORKING``/``NOT_WORKING``/``UNKNOWN`` classification is
F2a's separate adapter-capability work, and block/recovery decisions are
F4's. Transport-independent by construction.

The compact current-work summary composition (issue #605) shares this
module's exact current-subject selection through the same predicates over
focused reads: claimed-only send claims, RUNNING-only executions, and
metadata-only review-iteration lookups — never a full claim, execution,
or iteration history and never a finalized review payload — so the shared
Task summary carries the same current-work facts without per-Task
history-sized reads.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from openorc.domain.connections import WorkflowRole
from openorc.domain.executions import Execution, ExecutionStatus
from openorc.domain.pending_interactions import (
    PendingTaskRuntimeInteraction,
    PendingTaskRuntimeInteractionOperation,
)
from openorc.domain.pull_requests import TaskPullRequest
from openorc.domain.reviews import (
    ReviewIteration,
    ReviewIterationMetadata,
    ReviewLoop,
    ReviewLoopPurpose,
    ReviewLoopStatus,
)
from openorc.domain.send_claims import (
    TaskRuntimeSendClaim,
    TaskRuntimeSendClaimKind,
    TaskRuntimeSendClaimStatus,
)
from openorc.domain.tasks import Task, TaskPlanningBootstrapStage, TaskStatus
from openorc.persistence import reviews as review_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import tasks as task_records
from openorc.persistence.detached_turns import list_outstanding_session_initialization_receipts
from openorc.persistence.executions import list_running_task_executions, list_task_executions
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import get_task_pull_request_for_task
from openorc.persistence.sessions import get_task_agent_session
from openorc.services.errors import InvalidCommandError, NotFoundError
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "TaskCurrentWork",
    "list_pending_task_runtime_interactions",
    "list_task_current_work",
]

# Deterministic ordering fallback for rows whose committed start instant is
# honestly unknown (bootstrap residue claimed before the instant evidence
# existed). Ordering only — never displayed or persisted.
_UNSTATED_START_ORDERING = datetime(1970, 1, 1, tzinfo=UTC)


def _require_uuid_command(value: object, name: str) -> UUID:
    """Reject a malformed command identifier before any state is touched."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")
    return value


def _bootstrap_interaction(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task: Task,
) -> PendingTaskRuntimeInteraction | None:
    """The outstanding planning-bootstrap interaction, if still current.

    Exactly one of three forward-only shapes, read off the settled stage
    evidence (issue #87), and only in the active phase the bootstrap
    service itself requires (``PLANNING``):

    - no settled stage and no published plan revision: the bootstrap's
      outstanding runtime work — the detached initialization while an
      outstanding ``session_initialization`` receipt proves an enqueued
      initialization turn is still unobserved (issue #324), and otherwise
      the formal PREPARE control whose validated workspace result is still
      outstanding (the same shape while the durably dispatched control's
      own detached-turn receipt is outstanding — issue #334);
    - stage ``prepared``: the PREPARE result already validated, but the
      separate effectful planning-context transition it authorizes has not
      settled — the outstanding ``planning_bootstrap_transition`` work. A
      settled ``prepared`` stage is never completion of the whole bootstrap
      interaction: the process can die or the runtime can stall between the
      stage settlement and the transition;
    - stage ``ready_for_planning``: the bootstrap resolved into its later
      continuations (the F2 send claims cover those) and the bootstrap
      itself is never listed again.

    A published plan revision means the bootstrap resolved at any stage and
    the bootstrap interaction is never listed. ``started_at`` is the
    database-stamped claim instant (for the outstanding PREPARE) or the
    stage settlement instant (for the outstanding transition — the instant
    the validated PREPARE result started the transition); residue claimed
    before the instant evidence existed carries ``None`` honestly.
    """
    evidence = task_records.get_task_planning_bootstrap_evidence(pool, task_id=task.id)
    if evidence is None:
        return None
    if task.status is not TaskStatus.PLANNING:
        return None
    if task.current_plan_revision_id is not None:
        return None
    if evidence.stage is TaskPlanningBootstrapStage.READY_FOR_PLANNING:
        return None
    producer = get_task_agent_session(pool, task_id=task.id, role=WorkflowRole.PRODUCER)
    if evidence.stage is TaskPlanningBootstrapStage.PREPARED:
        # The formal PREPARE result was validated; the effectful
        # planning-context transition it authorized is still unsettled.
        return PendingTaskRuntimeInteraction(
            operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION,
            workspace_id=workspace_id,
            task_id=task.id,
            role=WorkflowRole.PRODUCER,
            task_agent_session_id=None if producer is None else producer.id,
            subject={
                "planning_bootstrap_claim_token": str(evidence.claim_token),
                "formal_result_outstanding": False,
            },
            started_at=evidence.stage_settled_at,
        )
    # No settled stage: the bootstrap's outstanding runtime work is either
    # the detached initialization (an outstanding ``session_initialization``
    # receipt proves the enqueued initialization turn is still unobserved,
    # issue #324) or, once every establishment settled, the formal PREPARE
    # control itself.
    initialization_receipts = list_outstanding_session_initialization_receipts(
        pool, task_id=task.id
    )
    if initialization_receipts:
        return PendingTaskRuntimeInteraction(
            operation=PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION,
            workspace_id=workspace_id,
            task_id=task.id,
            role=WorkflowRole.PRODUCER,
            task_agent_session_id=None if producer is None else producer.id,
            subject={
                "planning_bootstrap_claim_token": str(evidence.claim_token),
                "formal_result_outstanding": True,
            },
            started_at=initialization_receipts[0].claimed_at,
        )
    return PendingTaskRuntimeInteraction(
        operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
        workspace_id=workspace_id,
        task_id=task.id,
        role=WorkflowRole.PRODUCER,
        task_agent_session_id=None if producer is None else producer.id,
        subject={
            "planning_bootstrap_claim_token": str(evidence.claim_token),
            "formal_result_outstanding": True,
        },
        started_at=evidence.claimed_at,
    )


def _initial_plan_claim_current(task: Task) -> bool:
    """The exact initial-PLAN currentness rule, shared by both read paths.

    Current work only while the Task is still ``PLANNING`` with no
    published plan revision: a published revision resolves the claim (the
    finalize that owns the subject records the resolution), never current
    work.
    """
    return task.status is TaskStatus.PLANNING and task.current_plan_revision_id is None


def _planning_revise_claim_is_current(
    task: Task,
    *,
    iteration: ReviewIterationMetadata | ReviewIteration | None,
    later_attempt_exists: bool,
) -> bool:
    """The exact planning-REVISE currentness rule, shared by both read paths.

    Current work only while the Task is still ``PLANNING``, the claim's
    bound iteration exists and addresses the Task's exact current plan
    revision, and no later iteration addresses that same revision — a
    newer attempt supersedes this one. The supersession fact is supplied
    by the caller's data strategy: the full projection scans the loop's
    iteration history; the focused current-work summary composition asks
    the ``exists`` scalar, never a loaded history.
    """
    if task.status is not TaskStatus.PLANNING:
        return False
    if iteration is None or task.current_plan_revision_id is None:
        return False
    if iteration.plan_revision_id != task.current_plan_revision_id:
        return False
    return not later_attempt_exists


def _pr_compose_claim_is_current(task: Task, *, canonical_pr_exists: bool) -> bool:
    """The exact PR-compose currentness rule, shared by both read paths.

    Current work only while the Task waits for its Owner at the PR
    authorization gate and the canonical PR does not exist yet: the
    created PR resolves the compose attempt.
    """
    return task.status is TaskStatus.WAITING_FOR_OWNER and not canonical_pr_exists


def _review_attempt_phase_current(task: Task, purpose: ReviewLoopPurpose) -> bool:
    """The exact phase currency of an outstanding review attempt.

    ``PLANNING`` for a planning loop, ``REVIEWING`` with no current Owner
    gate for a PR-review loop (mirroring the dispatch services' own
    currentness proofs). Shared by both read paths.
    """
    if purpose is ReviewLoopPurpose.PLANNING:
        return task.status is TaskStatus.PLANNING
    return task.status is TaskStatus.REVIEWING and task.current_owner_gate_id is None


def _review_attempt_subject_current(
    *,
    purpose: ReviewLoopPurpose,
    task: Task,
    iteration: ReviewIterationMetadata | ReviewIteration,
    pull_request: TaskPullRequest | None,
) -> bool:
    """The exact subject currency of an outstanding review attempt.

    A planning attempt must address the Task's exact current plan
    revision; a PR-review attempt must address the Task's current
    canonical PR at exactly the reviewed head. Shared by both read paths.
    """
    if purpose is ReviewLoopPurpose.PLANNING:
        return (
            iteration.plan_revision_id is not None
            and iteration.plan_revision_id == task.current_plan_revision_id
        )
    return (
        pull_request is not None
        and pull_request.id == iteration.task_pull_request_id
        and pull_request.head_sha == iteration.reviewed_head_sha
    )


def _execution_is_current(task: Task, execution: Execution) -> bool:
    """The exact currentness rule of an outstanding attempt (both paths).

    A ``RUNNING`` Execution is the E6/E9 potentially-dispatched claim
    record: it is current work by definition until it is truthfully
    finalized — and only in the active phase its dispatch service
    requires: ``IMPLEMENTING`` for an authorized implementation attempt,
    ``REVIEWING`` for a PR remediation attempt. Every other execution
    status (queued residue, paused-for-approval waits, terminal outcomes)
    and every moved-on phase is not an outstanding runtime interaction.
    """
    if execution.status is not ExecutionStatus.RUNNING:
        return False
    if execution.review_iteration_id is not None:
        return task.status is TaskStatus.REVIEWING
    return task.status is TaskStatus.IMPLEMENTING


def _send_claim_interaction(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task: Task,
    claim_operation: PendingTaskRuntimeInteractionOperation,
    claim: TaskRuntimeSendClaim,
) -> PendingTaskRuntimeInteraction | None:
    """One still-claimed F2 send, if its subject is still current work.

    A claimed send whose subject moved on — a published plan revision, a
    superseded routed iteration, or an already-created canonical PR — is a
    resolved or superseded attempt, never current work: the finalize or
    continuation that owns the subject records the resolution. Each kind is
    also listed only in the active phase its dispatch service requires —
    ``PLANNING`` for the plan dispatches, ``WAITING_FOR_OWNER`` for the PR
    compose — so an operation whose phase has moved on is never reported
    even while its claim stays conservatively claimed. The safe subject
    identity and the committed claim instant travel on the row.
    """
    if claim.kind is TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH:
        if not _initial_plan_claim_current(task):
            return None
        subject: dict[str, object] = {"send_claim_id": str(claim.id)}
    elif claim.kind is TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH:
        if task.status is not TaskStatus.PLANNING:
            return None
        if claim.review_iteration_id is None or task.current_plan_revision_id is None:
            return None
        iteration = review_records.get_review_iteration(
            pool, review_iteration_id=claim.review_iteration_id
        )
        if iteration is None or iteration.plan_revision_id != task.current_plan_revision_id:
            return None
        # Still the latest-numbered iteration addressing that exact
        # revision: a newer attempt supersedes this one. The shared
        # currentness decision takes the caller's supersession fact.
        later_attempt_exists = any(
            later.iteration_number > iteration.iteration_number
            and later.plan_revision_id == iteration.plan_revision_id
            for later in review_records.list_review_loop_iterations(
                pool, review_loop_id=iteration.review_loop_id
            )
        )
        if not _planning_revise_claim_is_current(
            task, iteration=iteration, later_attempt_exists=later_attempt_exists
        ):
            return None
        subject = {
            "send_claim_id": str(claim.id),
            "review_iteration_id": str(claim.review_iteration_id),
        }
    else:
        if task.status is not TaskStatus.WAITING_FOR_OWNER:
            return None
        canonical_pr = get_task_pull_request_for_task(pool, task_id=task.id)
        if not _pr_compose_claim_is_current(task, canonical_pr_exists=canonical_pr is not None):
            return None
        subject = {
            "send_claim_id": str(claim.id),
            "owner_gate_id": str(claim.owner_gate_id),
            "subject_head_sha": claim.subject_head_sha,
        }
    return PendingTaskRuntimeInteraction(
        operation=claim_operation,
        workspace_id=workspace_id,
        task_id=task.id,
        role=WorkflowRole.PRODUCER,
        task_agent_session_id=claim.task_agent_session_id,
        subject=subject,
        started_at=claim.claimed_at,
    )


def _review_dispatch_interactions(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task: Task,
) -> list[PendingTaskRuntimeInteraction]:
    """The outstanding REVIEW dispatches on the Task's open loops.

    An unfinalized iteration is the E3a/E3b reserved attempt whose REVIEW
    send already happened (or whose formal result is still outstanding).
    The projection is strictly current-work-only: an attempt is listed only
    while it is simultaneously

    - the latest-numbered iteration of its loop overall — any newer
      iteration, finalized or not, supersedes the older unfinalized attempt;
    - addressed to the Task's exact current workflow subject — a planning
      attempt must address the Task's current plan revision, a PR-review
      attempt must address the Task's current canonical PR at exactly the
      reviewed head — and
    - in the eligible active phase for that subject — ``PLANNING`` for a
      planning loop, ``REVIEWING`` with no current Owner gate for a PR
      review loop (mirroring the dispatch services' own currentness proofs).

    Anything else is superseded history, moved-on work, or Owner-gated
    waiting — never listed.
    """
    interactions: list[PendingTaskRuntimeInteraction] = []
    reviewer = get_task_agent_session(pool, task_id=task.id, role=WorkflowRole.REVIEWER)
    for loop in review_records.list_task_review_loops(
        pool, task_id=task.id, status=ReviewLoopStatus.OPEN
    ):
        iterations = review_records.list_review_loop_iterations(pool, review_loop_id=loop.id)
        unfinalized = [iteration for iteration in iterations if iteration.outcome is None]
        if not unfinalized:
            continue
        latest = max(unfinalized, key=lambda iteration: iteration.iteration_number)
        latest_overall = max(iterations, key=lambda iteration: iteration.iteration_number)
        if not _review_attempt_phase_current(task, loop.purpose):
            continue
        pull_request = (
            None
            if loop.purpose is ReviewLoopPurpose.PLANNING
            else get_task_pull_request_for_task(pool, task_id=task.id)
        )
        if not _review_attempt_subject_current(
            purpose=loop.purpose, task=task, iteration=latest, pull_request=pull_request
        ):
            continue
        if latest_overall.id != latest.id:
            # A newer attempt — finalized or not — has superseded this one.
            continue
        subject: dict[str, object] = {
            "review_loop_id": str(loop.id),
            "review_iteration_id": str(latest.id),
            "iteration_number": latest.iteration_number,
            "purpose": loop.purpose.value,
        }
        if latest.plan_revision_id is not None:
            subject["plan_revision_id"] = str(latest.plan_revision_id)
        if latest.task_pull_request_id is not None:
            subject["task_pull_request_id"] = str(latest.task_pull_request_id)
        if latest.reviewed_head_sha is not None:
            subject["reviewed_head_sha"] = latest.reviewed_head_sha
        interactions.append(
            PendingTaskRuntimeInteraction(
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                workspace_id=workspace_id,
                task_id=task.id,
                role=WorkflowRole.REVIEWER,
                task_agent_session_id=None if reviewer is None else reviewer.id,
                subject=subject,
                started_at=latest.created_at,
            )
        )
    return interactions


def _execution_interactions(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task: Task,
) -> list[PendingTaskRuntimeInteraction]:
    """The outstanding implementation/remediation attempts.

    The shared execution currentness predicate decides eligibility (a
    ``RUNNING`` attempt in the active phase its dispatch service requires);
    the durable Execution row is untouched and remains available to later
    recovery.
    """
    interactions: list[PendingTaskRuntimeInteraction] = []
    for execution in list_task_executions(pool, task_id=task.id):
        if not _execution_is_current(task, execution):
            continue
        remediation = execution.review_iteration_id is not None
        subject: dict[str, object] = {
            "execution_id": str(execution.id),
            "execution_number": execution.execution_number,
        }
        if remediation:
            subject["review_iteration_id"] = str(execution.review_iteration_id)
        interactions.append(
            PendingTaskRuntimeInteraction(
                operation=(
                    PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION
                    if remediation
                    else PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
                ),
                workspace_id=workspace_id,
                task_id=task.id,
                role=WorkflowRole.PRODUCER,
                task_agent_session_id=execution.producer_session_id,
                subject=subject,
                started_at=execution.created_at,
            )
        )
    return interactions


def list_pending_task_runtime_interactions(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
) -> list[PendingTaskRuntimeInteraction]:
    """List the Task's current outstanding runtime interactions, read-only.

    The exact-Task-bound read: the addressed Task UUID must name a Task in
    the addressed Workspace (uniformly ``NotFoundError`` otherwise). An
    archived, terminal, or Owner-``BLOCKED`` Task has no eligible active
    operations and lists empty — the projection never resurrects historical
    work, while the durable claim rows themselves are untouched and remain
    available to later recovery (F4b). Every listed operation must
    additionally sit in the active phase its dispatch service requires
    (mirroring the admission guards), so an operation whose phase has moved
    on is never reported. The result is deterministically ordered by
    committed start instant, then operation, then subject identity; rows
    whose start instant is honestly unknown order last, after every row
    with a known instant.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    task = task_records.get_task(pool, task_id)
    if task is None or task.workspace_id != workspace_id:
        raise NotFoundError("the requested task is not available in this workspace")
    if task.archived_at is not None or task.status is TaskStatus.BLOCKED:
        return []
    if task.status.is_terminal:
        return []
    # One short database-only composition: the projection is a consistent
    # snapshot of the claim facts, with no transaction open at return.
    with composed_transaction(pool) as transaction_pool:
        interactions: list[PendingTaskRuntimeInteraction] = []
        bootstrap = _bootstrap_interaction(transaction_pool, workspace_id=workspace_id, task=task)
        if bootstrap is not None:
            interactions.append(bootstrap)
        claim_operations = {
            TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH: (
                PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH
            ),
            TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH: (
                PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH
            ),
            TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH: (
                PendingTaskRuntimeInteractionOperation.PR_COMPOSE_DISPATCH
            ),
        }
        for claim in send_claim_records.list_task_runtime_send_claims(
            transaction_pool, task_id=task_id
        ):
            if claim.status is not TaskRuntimeSendClaimStatus.CLAIMED:
                continue
            interaction = _send_claim_interaction(
                transaction_pool,
                workspace_id=workspace_id,
                task=task,
                claim_operation=claim_operations[claim.kind],
                claim=claim,
            )
            if interaction is not None:
                interactions.append(interaction)
        interactions.extend(
            _review_dispatch_interactions(transaction_pool, workspace_id=workspace_id, task=task)
        )
        interactions.extend(
            _execution_interactions(transaction_pool, workspace_id=workspace_id, task=task)
        )
    interactions.sort(
        key=lambda interaction: (
            0 if interaction.started_at is not None else 1,
            interaction.started_at or _UNSTATED_START_ORDERING,
            interaction.operation.value,
            str(interaction.subject),
        )
    )
    return interactions


@dataclass(frozen=True, slots=True)
class TaskCurrentWork:
    """One compact current-work summary entry (issue #605).

    The shared Task summary's typed current-work entry: the existing closed
    operation and role vocabulary values, plus the nullable review-loop
    purpose and the exact review iteration number when the operation is
    positively bound to one current ReviewIteration — the Reviewer's
    reserved evaluation attempt, or the Producer planning revision / PR
    remediation addressing a finalized iteration's findings. An
    unestablishable association carries ``None`` honestly and never removes
    an otherwise-current operation; no entry is ever fabricated from coarse
    status, a READY session, or historical records.
    """

    operation: PendingTaskRuntimeInteractionOperation
    role: WorkflowRole
    review_purpose: ReviewLoopPurpose | None
    review_iteration_number: int | None


def _review_context_for_metadata(
    pool: DatabasePool, *, metadata: ReviewIterationMetadata
) -> tuple[ReviewLoopPurpose | None, int | None]:
    """The exact bound iteration's loop purpose and number (metadata-only)."""
    loop = review_records.get_review_loop(pool, review_loop_id=metadata.review_loop_id)
    if loop is None:
        return None, None
    return loop.purpose, metadata.iteration_number


def _bound_review_context(
    pool: DatabasePool, *, review_iteration_id: UUID | None
) -> tuple[ReviewLoopPurpose | None, int | None]:
    """The exact review context of a bound iteration, or honest unknown.

    Metadata-only lookups (issue #605): the bound iteration's exact number
    and its loop's purpose — never the finalized review payload. A missing
    iteration or loop record means the exact review association cannot be
    established: the context reads unknown and the operation itself stays.
    """
    if review_iteration_id is None:
        return None, None
    metadata = review_records.get_review_iteration_metadata(
        pool, review_iteration_id=review_iteration_id
    )
    if metadata is None:
        return None, None
    return _review_context_for_metadata(pool, metadata=metadata)


def _current_work_from_claim(
    pool: DatabasePool, *, task: Task, claim: TaskRuntimeSendClaim
) -> TaskCurrentWork | None:
    """One still-claimed F2 send's compact current-work entry, if current.

    The same exact currentness rules as the projection's interaction shapes
    (the shared predicates) over the focused claimed-only read; the
    planning-REVISE supersession fact comes from the ``exists`` scalar,
    never a loaded iteration history.
    """
    if claim.kind is TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH:
        if not _initial_plan_claim_current(task):
            return None
        return TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    if claim.kind is TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH:
        if task.status is not TaskStatus.PLANNING:
            return None
        if claim.review_iteration_id is None or task.current_plan_revision_id is None:
            return None
        metadata = review_records.get_review_iteration_metadata(
            pool, review_iteration_id=claim.review_iteration_id
        )
        if (
            metadata is None
            or metadata.plan_revision_id is None
            or metadata.plan_revision_id != task.current_plan_revision_id
        ):
            return None
        later_attempt_exists = review_records.review_loop_has_later_revision_attempt(
            pool,
            review_loop_id=metadata.review_loop_id,
            iteration_number=metadata.iteration_number,
            plan_revision_id=metadata.plan_revision_id,
        )
        if not _planning_revise_claim_is_current(
            task, iteration=metadata, later_attempt_exists=later_attempt_exists
        ):
            return None
        purpose, number = _review_context_for_metadata(pool, metadata=metadata)
        return TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH,
            role=WorkflowRole.PRODUCER,
            review_purpose=purpose,
            review_iteration_number=number,
        )
    # The PR_COMPOSE dispatch: current only at the waiting-for-owner PR
    # authorization point without a canonical PR yet.
    if task.status is not TaskStatus.WAITING_FOR_OWNER:
        return None
    canonical_pr = get_task_pull_request_for_task(pool, task_id=task.id)
    if not _pr_compose_claim_is_current(task, canonical_pr_exists=canonical_pr is not None):
        return None
    return TaskCurrentWork(
        operation=PendingTaskRuntimeInteractionOperation.PR_COMPOSE_DISPATCH,
        role=WorkflowRole.PRODUCER,
        review_purpose=None,
        review_iteration_number=None,
    )


def _current_work_from_review_loop(
    pool: DatabasePool, *, task: Task, loop: ReviewLoop
) -> TaskCurrentWork | None:
    """One open loop's outstanding REVIEW dispatch compact entry, if current.

    The same exact-subject selection as the projection's review dispatch
    shape over the focused metadata read: the loop's latest-numbered
    unfinalized iteration, current only in the eligible active phase,
    addressed to the Task's exact current subject, and never superseded by
    a newer iteration — finalized or not.
    """
    selected = review_records.get_current_review_iteration(pool, review_loop_id=loop.id)
    if selected is None:
        return None
    iteration, latest_overall_number = selected
    if not _review_attempt_phase_current(task, loop.purpose):
        return None
    pull_request = (
        None
        if loop.purpose is ReviewLoopPurpose.PLANNING
        else get_task_pull_request_for_task(pool, task_id=task.id)
    )
    if not _review_attempt_subject_current(
        purpose=loop.purpose, task=task, iteration=iteration, pull_request=pull_request
    ):
        return None
    if iteration.iteration_number != latest_overall_number:
        # A newer attempt — finalized or not — has superseded this one.
        return None
    return TaskCurrentWork(
        operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
        role=WorkflowRole.REVIEWER,
        review_purpose=loop.purpose,
        review_iteration_number=iteration.iteration_number,
    )


def _current_work_from_execution(
    pool: DatabasePool, *, task: Task, execution: Execution
) -> TaskCurrentWork | None:
    """One RUNNING attempt's compact current-work entry, if current.

    The same exact currentness rule as the projection's execution shape
    over the focused running-only read; a remediation attempt carries its
    bound iteration's exact review context (metadata-only lookups; an
    unestablishable association reads unknown and stays listed).
    """
    if not _execution_is_current(task, execution):
        return None
    if execution.review_iteration_id is not None:
        purpose, number = _bound_review_context(
            pool, review_iteration_id=execution.review_iteration_id
        )
        return TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION,
            role=WorkflowRole.PRODUCER,
            review_purpose=purpose,
            review_iteration_number=number,
        )
    return TaskCurrentWork(
        operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        role=WorkflowRole.PRODUCER,
        review_purpose=None,
        review_iteration_number=None,
    )


def list_task_current_work(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
) -> list[TaskCurrentWork]:
    """List the Task's compact current-work entries, read-only (issue #605).

    The shared Task summary's additive current-work collection, reusing the
    exact current-subject selection of
    :func:`list_pending_task_runtime_interactions` through its shared
    predicates over focused reads: claimed-only send claims, RUNNING-only
    executions, and metadata-only review-iteration lookups — never a full
    claim, execution, or iteration history and never a finalized review
    payload. The eligibility boundaries are the projection's: an archived,
    terminal, or Owner-``BLOCKED`` Task lists empty; a settled, superseded,
    or moved-on operation is never resurfaced; and an exact review
    association that cannot be established leaves that operation's context
    honestly unknown instead of removing it. Neither a listed entry nor an
    empty collection proves live activity or inactivity. Deterministically
    ordered by operation, role, and review context.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    task = task_records.get_task(pool, task_id)
    if task is None or task.workspace_id != workspace_id:
        raise NotFoundError("the requested task is not available in this workspace")
    if task.archived_at is not None or task.status is TaskStatus.BLOCKED:
        return []
    if task.status.is_terminal:
        return []
    with composed_transaction(pool) as transaction_pool:
        entries: list[TaskCurrentWork] = []
        bootstrap = _bootstrap_interaction(transaction_pool, workspace_id=workspace_id, task=task)
        if bootstrap is not None:
            entries.append(
                TaskCurrentWork(
                    operation=bootstrap.operation,
                    role=bootstrap.role,
                    review_purpose=None,
                    review_iteration_number=None,
                )
            )
        for claim in send_claim_records.list_claimed_task_runtime_send_claims(
            transaction_pool, task_id=task_id
        ):
            entry = _current_work_from_claim(transaction_pool, task=task, claim=claim)
            if entry is not None:
                entries.append(entry)
        for loop in review_records.list_task_review_loops(
            transaction_pool, task_id=task_id, status=ReviewLoopStatus.OPEN
        ):
            entry = _current_work_from_review_loop(transaction_pool, task=task, loop=loop)
            if entry is not None:
                entries.append(entry)
        for execution in list_running_task_executions(transaction_pool, task_id=task_id):
            entry = _current_work_from_execution(transaction_pool, task=task, execution=execution)
            if entry is not None:
                entries.append(entry)
    entries.sort(
        key=lambda entry: (
            entry.operation.value,
            entry.role.value,
            "" if entry.review_purpose is None else entry.review_purpose.value,
            0 if entry.review_iteration_number is None else entry.review_iteration_number,
        )
    )
    return entries
