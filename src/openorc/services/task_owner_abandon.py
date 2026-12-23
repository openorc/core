"""The Owner's controlled abandonment of a stranded planning Task (issue #575).

One narrow, Task-level Owner command for exactly the stranded shape the
reproduction observed: a ``BLOCKED`` Task whose current ``BLOCK_RESOLUTION``
gate is bound to a ``runtime_failure`` block carrying the escalated
``planning_revise_dispatch`` episode with its ``runtime_delivery_uncertain``
classification and conservatively ``effect_unclassified`` evidence, whose
exactly one claimed send claim and its one correlated claimed detached-turn
receipt carry no acknowledged admission, no staged completion evidence, and
zero authorized retries, and which has no ordinary exit — the claimed
dispatch vetoes Cancel, there is no Owner activity interruption for Abort to
settle, and the block carries no positive unexpected-turn-interruption
evidence for the BLOCK_RESOLUTION Resume to authorize.

The release condition is the Owner-approved controlled abandonment: a
successful bounded inspection of active and queued runs on both exact bound
sessions (the established status-only Hub ``run.list`` consultation seam,
never telemetry inference alone), the explicit Owner acknowledgement of the
residual native execution and token-consumption uncertainty, and then the
existing guarded terminalization machinery — the pending gate resolved with
truthful Owner provenance, the open ReviewLoops closed, the exact-Task
``CANCELLED`` terminalization commitment, and the archive-only final
finalization. The claim, receipt, uncertainty, costs, and the Owner decision
stay durable and auditable; the claim and receipt are never settled,
replayed, or fabricated, and the abandoned sessions and checkout are never
reused. Ordinary Cancel, Abort, Interrupt, Resume, and cleanup behavior are
unchanged; comprehensive runtime containment remains Phase 5 work under
issue #563.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Final, Protocol
from uuid import UUID

from openorc.domain.blocks import TaskBlock, TaskBlockReason
from openorc.domain.connections import WorkflowRole
from openorc.domain.detached_turns import (
    SessionRunActivityVerdict,
    TaskDetachedTurnReceipt,
    TaskDetachedTurnReceiptStatus,
)
from openorc.domain.executions import ExecutionStatus
from openorc.domain.gates import OwnerGate, OwnerGateStatus, OwnerGateType
from openorc.domain.operational_failures import (
    FailureEffectEvidence,
    OperationalFailureCode,
    OriginalAttemptKind,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.reviews import ReviewLoop
from openorc.domain.send_claims import (
    TaskRuntimeSendClaim,
    TaskRuntimeSendClaimKind,
    TaskRuntimeSendClaimStatus,
)
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.domain.tasks import Task, TaskStatus, TaskTerminalizationOrigin
from openorc.observability import annotate_span, application_span
from openorc.persistence import executions as execution_records
from openorc.persistence import gates as gate_records
from openorc.persistence import operational_failures as failure_records
from openorc.persistence import reviews as review_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import sessions as session_records
from openorc.persistence import tasks as task_records
from openorc.persistence.detached_turns import (
    get_task_detached_turn_early_completion,
    get_task_detached_turn_early_completion_for_update,
    get_task_detached_turn_receipt_for_update,
    list_task_detached_turn_receipts_for_original_attempt,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import get_task_pull_request_for_task
from openorc.services import event_coordination
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.task_cancellation import (
    _require_runtime_work_accounted,
    _send_claim_subject_superseded,
)
from openorc.services.task_subject_guards import (
    require_current_owner_gate,
    require_current_task,
    require_owner_gate_unresolved_block_subject,
)
from openorc.services.task_terminal_finalization import (
    TaskQueueWakeSubmission,
    arrange_task_terminal_finalization,
)
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_task

__all__ = [
    "SessionRunActivityInspectionSource",
    "TaskAbandonOutcome",
    "TaskAbandonOutcomeKind",
    "abandon_durably_offered",
    "abandon_task",
]


_SERVICE_TRACER_SCOPE: Final = "openorc.services.task_owner_abandon"
_ABANDON_SPAN_NAME: Final = "task_owner_abandon.abandon_task"

# The Execution statuses whose runtime work is still outstanding (the same
# conservative open set the shared Cancel accounting uses).
_OPEN_EXECUTION_STATUSES: Final[frozenset[ExecutionStatus]] = frozenset(
    {
        ExecutionStatus.QUEUED,
        ExecutionStatus.RUNNING,
        ExecutionStatus.PAUSED,
        ExecutionStatus.PAUSED_FOR_APPROVAL,
    }
)


class SessionRunActivityInspectionSource(Protocol):
    """The bounded session run-activity inspection capability (issue #575).

    The structural capability the serving process's detached-turn
    observation host exposes: one status-only Hub ``run.list`` consultation
    of the exact external session, classified into the neutral
    :class:`~openorc.domain.detached_turns.SessionRunActivityVerdict`. The
    command consumes it duck-typed and fail-closed: an absent or unusable
    capability is a refused inspection, never a fabricated no-activity
    verdict. This is SDK I/O — the command never holds a database
    transaction open across the consultation.
    """

    def consult_session_run_activity(
        self, *, workspace_id: UUID, connection_id: UUID, external_session_id: str
    ) -> SessionRunActivityVerdict: ...


class TaskAbandonOutcomeKind(StrEnum):
    """The classified outcome kinds of one abandonment command."""

    ABANDONED = "abandoned"


@dataclass(frozen=True, slots=True)
class TaskAbandonOutcome:
    """The committed post-write snapshot of one abandonment command.

    ``task`` is the authoritative post-write snapshot of the committed
    terminalization (the Task terminalized under its rotated token, still
    unarchived — the mandatory archival is the terminal finalizer's
    follow-up), ``owner_gate`` the resolved pending gate, and
    ``closed_loops`` the ReviewLoops the decision closed.
    """

    kind: TaskAbandonOutcomeKind
    task: Task
    owner_gate: OwnerGate
    closed_loops: tuple[ReviewLoop, ...]


def _require_uuid_command(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


# --- the durable stranded-shape eligibility -----------------------------------


def _require_stranded_planning_revision_shape(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    gate: OwnerGate,
    block: TaskBlock,
) -> tuple[TaskRuntimeSendClaim, TaskDetachedTurnReceipt]:
    """Prove the exact stranded planning-revision shape.

    Every durable fact is required positively; the first failed fact raises
    its typed, actionable error. The exemption is exactly one claim: the
    single unsettled ``planning_revise_dispatch`` runtime send claim on the
    current finalized planning review iteration, its one correlated claimed
    detached-turn receipt with no acknowledged admission, and no staged
    early-completion evidence for it. Every other ordinary outstanding-work
    guard applies unchanged — an unsettled Interrupt intent, an open
    Execution, a canonical pull request, a second outstanding claim, a
    staged completion, a settled or admitted receipt — each of which keeps
    the abandonment refused.
    """
    if task.status is not TaskStatus.BLOCKED:
        raise ConflictError(
            "abandonment requires a blocked task stranded by an uncertain planning revision"
        )
    if gate.gate_type is not OwnerGateType.BLOCK_RESOLUTION:
        raise ConflictError("only the current block_resolution gate abandons a stranded task")
    if block.reason is not TaskBlockReason.RUNTIME_FAILURE:
        raise ConflictError(
            "abandonment requires the block to carry the runtime_failure reason family"
        )
    context = block.context
    if context.get("operation_family") != (
        PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH.value
    ):
        raise ConflictError(
            "abandonment requires the block to carry the planning_revise_dispatch operation family"
        )
    if context.get("error_code") != OperationalFailureCode.RUNTIME_DELIVERY_UNCERTAIN.value:
        raise ConflictError(
            "abandonment requires the block to carry the runtime_delivery_uncertain error code"
        )
    if context.get("effect_evidence") != FailureEffectEvidence.EFFECT_UNCLASSIFIED.value:
        raise ConflictError("abandonment requires the conservatively unclassified effect evidence")
    episode_id = context.get("failure_episode_id")
    if not isinstance(episode_id, str) or not episode_id.strip():
        raise ConflictError("the blocking composition carries no failure-episode identity to prove")
    try:
        episode_uuid = UUID(episode_id)
    except ValueError:
        raise ConflictError(
            "the blocking composition's failure-episode identity is malformed"
        ) from None
    episode = failure_records.get_operational_failure_episode(
        transaction_pool, episode_id=episode_uuid
    )
    if (
        episode is None
        or episode.task_id != task.id
        or episode.workspace_id != task.workspace_id
        or episode.operation_family
        is not PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH
        or episode.original_attempt_kind is not OriginalAttemptKind.RUNTIME_SEND_CLAIM
        or episode.escalated_task_block_id != block.id
    ):
        raise ConflictError(
            "the blocking composition's failure episode is not the escalated "
            "planning_revise_dispatch send-claim episode; abandonment is refused"
        )
    for attempt in failure_records.list_operational_failure_attempts(
        transaction_pool, episode_id=episode.id
    ):
        # Zero outstanding authorized retries: the escalated episode consumed
        # its authorization, so every attempt row must carry its set-once
        # consumption stamp. An unconsumed authorized attempt is outstanding
        # bounded-retry work the existing machinery owns — never abandoned.
        if attempt.consumed_at is None:
            raise ConflictError(
                "the escalated failure episode carries an unconsumed authorized "
                "retry attempt; abandonment is refused"
            )
    if get_task_pull_request_for_task(transaction_pool, task_id=task.id) is not None:
        raise ConflictError("the task carries a canonical pull request; abandonment is refused")
    for execution in execution_records.list_task_executions(transaction_pool, task_id=task.id):
        if execution.status in _OPEN_EXECUTION_STATUSES:
            raise ConflictError(
                "the task carries an open implementation execution; abandonment is refused"
            )
    for role in (WorkflowRole.PRODUCER, WorkflowRole.REVIEWER):
        binding = session_records.get_task_agent_session(
            transaction_pool, task_id=task.id, role=role
        )
        if (
            binding is None
            or binding.workspace_id != task.workspace_id
            or binding.lifecycle_status is not TaskSessionLifecycleStatus.READY
            or binding.external_session_id is None
            or not binding.external_session_id.strip()
        ):
            raise ConflictError(
                f"the {role.value} session binding is not a ready external session; "
                "the bounded inspection cannot run"
            )
    claims = send_claim_records.list_task_runtime_send_claims(transaction_pool, task_id=task.id)
    outstanding = [
        claim
        for claim in claims
        if claim.kind is TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH
        and claim.status is TaskRuntimeSendClaimStatus.CLAIMED
    ]
    if len(outstanding) != 1:
        raise ConflictError(
            "the task does not carry exactly one claimed planning_revise_dispatch "
            "send claim; abandonment is refused"
        )
    claim = outstanding[0]
    if episode.original_attempt_id != claim.id:
        raise ConflictError(
            "the blocking composition's failure episode is not the escalated "
            "planning_revise_dispatch send-claim episode; abandonment is refused"
        )
    if _send_claim_subject_superseded(transaction_pool, task=task, claim=claim, pull_request=None):
        # The claimed planning revision's subject truthfully moved on: it is
        # superseded history the existing machinery owns, never abandoned.
        raise ConflictError(
            "the claimed planning revision no longer addresses the task's current "
            "subject; abandonment is refused"
        )
    receipts = [
        receipt
        for receipt in list_task_detached_turn_receipts_for_original_attempt(
            transaction_pool,
            workspace_id=task.workspace_id,
            task_id=task.id,
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=claim.id,
        )
        if receipt.operation is PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH
    ]
    if len(receipts) != 1:
        raise ConflictError(
            "the claimed planning revision does not carry exactly one correlated "
            "detached-turn receipt; abandonment is refused"
        )
    receipt = receipts[0]
    if (
        receipt.workspace_id != task.workspace_id
        or receipt.task_id != task.id
        or receipt.status is not TaskDetachedTurnReceiptStatus.CLAIMED
        or receipt.admitted_turn_reference is not None
    ):
        raise ConflictError(
            "the correlated detached-turn receipt is not claimed without an "
            "acknowledged admission; abandonment is refused"
        )
    if get_task_detached_turn_early_completion(transaction_pool, receipt_id=receipt.id) is not None:
        raise ConflictError(
            "the correlated receipt carries staged completion evidence; the existing "
            "settlement machinery owns it and abandonment is refused"
        )
    # The shared accounting safeguards (issue #575, reused verbatim from the
    # unified Cancel guard): every interruption intent positively settled,
    # no open Resume record, no pending RuntimeRequest, every OTHER claimed
    # send claim accounted, the bootstrap and review-dispatch families
    # accounted, and no unresolved publication effect — with the one
    # surgical exemption for exactly the claim and receipt this command
    # proved above.
    _require_runtime_work_accounted(transaction_pool, task=task, exempt_send_claim_id=claim.id)
    return claim, receipt


# --- the bounded run-activity inspection ---------------------------------------


def _inspect_bound_sessions(
    pool: DatabasePool,
    *,
    inspection_source: SessionRunActivityInspectionSource | None,
    workspace_id: UUID,
    task_id: UUID,
) -> None:
    """Run the release condition's bounded inspection (no transaction open).

    Both exact bound sessions are consulted through the status-only Hub
    ``run.list`` seam. An active or queued run, a failed consultation, an
    unclassifiable verdict, or an unavailable capability refuses the
    abandonment fail-closed with a typed, actionable error naming the role
    and the fact. A positive no-activity verdict never proves the original
    send was never delivered — it establishes exactly the known-inactive
    condition the Owner's acknowledgement then covers.
    """
    if inspection_source is None:
        raise ConflictError(
            "the session run-activity inspection seam is unavailable in this "
            "process; abandonment is refused"
        )
    for role in (WorkflowRole.PRODUCER, WorkflowRole.REVIEWER):
        binding = session_records.get_task_agent_session(pool, task_id=task_id, role=role)
        if (
            binding is None
            or binding.workspace_id != workspace_id
            or binding.lifecycle_status is not TaskSessionLifecycleStatus.READY
            or binding.external_session_id is None
            or not binding.external_session_id.strip()
        ):
            raise ConflictError(
                f"the {role.value} session binding is not a ready external session; "
                "the bounded inspection cannot run"
            )
        try:
            verdict = inspection_source.consult_session_run_activity(
                workspace_id=workspace_id,
                connection_id=binding.connection_id,
                external_session_id=binding.external_session_id,
            )
        except Exception as error:  # noqa: BLE001 - an inspection failure is the typed refusal
            raise ConflictError(
                f"the {role.value} session's run-activity inspection failed "
                f"({type(error).__name__}); abandonment is refused"
            ) from error
        if verdict is SessionRunActivityVerdict.ACTIVE_OR_QUEUED_RUN:
            raise ConflictError(
                f"the {role.value} session reports an active or queued runtime run; "
                "abandonment is refused"
            )
        if verdict is SessionRunActivityVerdict.UNRESOLVED_ACTIVITY:
            raise ConflictError(
                f"the {role.value} session's run-activity inspection is inconclusive; "
                "abandonment is refused"
            )


# --- the command ---------------------------------------------------------------


def abandon_task(
    pool: DatabasePool,
    inspection_source: SessionRunActivityInspectionSource | None,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    expected_state_token: UUID,
    acknowledge_uncertain_delivery: bool,
    queue_wake: TaskQueueWakeSubmission | None = None,
) -> TaskAbandonOutcome:
    """Abandon the stranded Task under the Owner's controlled decision (#575).

    Phase A0 — authorization and currentness strictly BEFORE any runtime
    I/O: the account-operational barrier, the exact authenticated Owner
    Workspace/Task scope, and the addressed Task's token currentness (a
    foreign or missing subject is the uniform not-found outcome before any
    session binding is read or any session is consulted — never a runtime
    activity oracle). Phase A — the bounded inspection, strictly outside
    any database transaction: both exact bound sessions are consulted
    through the status-only Hub ``run.list`` seam, and any active or queued
    run, failed consultation, or unclassifiable verdict refuses the
    abandonment fail-closed. Phase B — one short composed transaction in
    the canonical Task row → send claim → receipt lock order: the
    authorization and currentness re-proofs under the Task row lock, the
    full stranded-shape eligibility re-proof, the exact claim and its
    correlated receipt locked and re-verified, the pending current
    ``BLOCK_RESOLUTION`` gate resolved with truthful Owner provenance, the
    open ReviewLoops closed, the ``CANCELLED`` terminalization commitment,
    and the ``task_abandoned`` audit — atomically. The claim and receipt
    are never written. Phase C — the archive-only final finalization
    strictly after the commit: no checkout cleanup is dispatched for the
    abandoned attempt, and the mandatory archival releases the issue and
    capacity for fresh intake, with the FIFO queue-wake invitation wired
    through the optional seam exactly when the archival releases occupancy.
    """
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(expected_state_token, "expected_state_token")
    if acknowledge_uncertain_delivery is not True:
        raise InvalidCommandError(
            "abandonment requires the explicit acknowledge_uncertain_delivery Owner "
            "decision; the residual native execution and token-consumption risk is "
            "accepted only by an explicit current decision"
        )
    with application_span(_SERVICE_TRACER_SCOPE, _ABANDON_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_ABANDON_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        # --- Phase A0: authorization and currentness before any runtime I/O ---
        with composed_transaction(pool) as transaction_pool:
            require_account_operational(transaction_pool, profile_id=profile_id)
            require_workspace_task(
                transaction_pool,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
            )
            # The advisory pre-lock currentness check: the exact token must
            # address a current, uncommitted Task before any session is
            # read or consulted; Phase B re-proves everything under the
            # Task row lock.
            require_current_task(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                expected_state_token=expected_state_token,
            )
        # --- Phase A: the bounded run-activity inspection (no transaction) ---
        _inspect_bound_sessions(
            pool,
            inspection_source=inspection_source,
            workspace_id=workspace_id,
            task_id=task_id,
        )
        return _abandon_decision_composition(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            expected_state_token=expected_state_token,
            queue_wake=queue_wake,
        )


def _abandon_decision_composition(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    expected_state_token: UUID,
    queue_wake: TaskQueueWakeSubmission | None = None,
) -> TaskAbandonOutcome:
    """The one shared short decision transaction (Phase B) and its follow-up.

    The canonical lock order is Task row → send claim → receipt — the same
    order the terminal-subject re-proof applies at the receipt writer
    boundaries, so a competing acknowledgement attach or early-completion
    staging write and this decision serialize on the locked rows with no
    cyclic wait.
    """
    with composed_transaction(pool) as transaction_pool:
        require_account_operational(transaction_pool, profile_id=profile_id)
        require_workspace_task(
            transaction_pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
        )
        locked = task_records.get_task_for_update(transaction_pool, task_id)
        if locked is None or locked.workspace_id != workspace_id:
            raise NotFoundError("the requested task is not available in this workspace")
        task = require_current_task(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            expected_state_token=expected_state_token,
        )
        if task.current_owner_gate_id is None:
            raise ConflictError("the blocked task names no current owner gate to abandon through")
        gate = require_current_owner_gate(
            transaction_pool, task=task, owner_gate_id=task.current_owner_gate_id
        )
        block = require_owner_gate_unresolved_block_subject(transaction_pool, task=task, gate=gate)
        claim, receipt = _require_stranded_planning_revision_shape(
            transaction_pool, task=task, gate=gate, block=block
        )
        locked_claim = send_claim_records.get_task_runtime_send_claim_for_update(
            transaction_pool, claim_id=claim.id
        )
        if (
            locked_claim is None
            or locked_claim.kind is not TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH
            or locked_claim.status is not TaskRuntimeSendClaimStatus.CLAIMED
        ):
            raise StaleOperationError(
                "the send claim moved during the abandonment; the command is stale"
            )
        locked_receipt = get_task_detached_turn_receipt_for_update(
            transaction_pool, receipt_id=receipt.id
        )
        if (
            locked_receipt is None
            or locked_receipt.status is not TaskDetachedTurnReceiptStatus.CLAIMED
            or locked_receipt.admitted_turn_reference is not None
        ):
            raise StaleOperationError(
                "the correlated detached-turn receipt moved during the abandonment; "
                "the command is stale"
            )
        if (
            get_task_detached_turn_early_completion_for_update(
                transaction_pool, receipt_id=locked_receipt.id
            )
            is not None
        ):
            raise ConflictError(
                "the correlated receipt carries staged completion evidence; the "
                "existing settlement machinery owns it and abandonment is refused"
            )
        actor = event_coordination.owner_actor(profile_id)
        resolution = gate_records.resolve_owner_gate(
            transaction_pool,
            owner_gate_id=gate.id,
            outcome=OwnerGateStatus.CANCELLED,
            expected_task_state_token=task.state_token,
        )
        if resolution.outcome is not gate_records.OwnerGateResolutionOutcome.RESOLVED:
            raise StaleOperationError(
                "the owner gate could not be resolved; the abandonment is stale"
            )
        resolved_gate = resolution.gate
        if resolved_gate is None or resolution.task is None:  # pragma: no cover - invariant
            raise ConflictError(
                "the resolved abandonment gate is not available; the abandonment is stale"
            )
        event_coordination.record_owner_gate_resolved_event(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=resolved_gate.id,
            actor=actor,
            outcome=OwnerGateStatus.CANCELLED,
        )
        closed_loops = _close_open_review_loops(transaction_pool, task=task)
        episode_id = block.context.get("failure_episode_id")
        event_coordination.record_task_abandoned_event(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=resolved_gate.id,
            actor=actor,
            send_claim_id=locked_claim.id,
            detached_turn_receipt_id=locked_receipt.id,
            failure_episode_id=UUID(str(episode_id)),
        )
        committed = task_records.commit_task_terminalization(
            transaction_pool,
            task_id,
            expected_state_token=resolution.task.state_token,
            terminal_outcome=TaskStatus.CANCELLED,
            origin=TaskTerminalizationOrigin.OWNER_CANCELLED,
        )
        if committed is None:
            raise StaleOperationError(
                "the task's terminalization could not be committed; the abandonment is stale"
            )
    # --- Phase C: the archive-only final finalization, strictly after ---
    # Deliberately no cleanup submission seam; the FIFO queue-wake invitation
    # is wired through the optional seam and fires only when the archival
    # actually releases capacity.
    arrange_task_terminal_finalization(
        pool,
        None,
        workspace_id=workspace_id,
        task_id=task_id,
        queue_wake=queue_wake,
    )
    return TaskAbandonOutcome(
        kind=TaskAbandonOutcomeKind.ABANDONED,
        task=committed,
        owner_gate=resolved_gate,
        closed_loops=closed_loops,
    )


def _close_open_review_loops(
    transaction_pool: DatabasePool, *, task: Task
) -> tuple[ReviewLoop, ...]:
    """Close the Task's open ReviewLoops; already-closed is a truthful no-op."""
    open_loops = review_records.list_task_review_loops(
        transaction_pool, task_id=task.id, status=review_records.ReviewLoopStatus.OPEN
    )
    closed_loops: list[ReviewLoop] = []
    for loop in open_loops:
        closed = review_records.close_review_loop(transaction_pool, review_loop_id=loop.id)
        if closed is not None:
            closed_loops.append(closed)
    return tuple(closed_loops)


# --- the authorized read surface's action derivation ---------------------------


def abandon_durably_offered(transaction_pool: DatabasePool, *, task: Task) -> bool:
    """Whether the durable facts positively support offering ``abandon_task``.

    The authorized read surface's backend-generated action projection reuses
    the command boundary's authoritative stranded-shape predicate, evaluated
    inside the caller's own transaction and never persisted, never an
    external call, and never a second policy engine. The bounded runtime
    inspection is deliberately NOT part of the offer: it is the command's
    release condition, and a projected action is an opportunity to ask the
    service, never a promise. The command revalidates everything freshly at
    execution and may truthfully refuse.
    """
    if task.terminalization_outcome is not None or task.archived_at is not None:
        return False
    if task.status is not TaskStatus.BLOCKED or task.current_owner_gate_id is None:
        return False
    try:
        gate = require_current_owner_gate(
            transaction_pool, task=task, owner_gate_id=task.current_owner_gate_id
        )
        block = require_owner_gate_unresolved_block_subject(transaction_pool, task=task, gate=gate)
        _require_stranded_planning_revision_shape(
            transaction_pool, task=task, gate=gate, block=block
        )
    except (ConflictError, NotFoundError, StaleOperationError):
        return False
    return True
