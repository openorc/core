"""WorkflowEvent coordination for consequential service actions (issue #56).

The service-layer audit boundary between "a consequential workflow fact
occurred" and the durable event record: application services decide that a
consequential fact occurred and supply its semantic fields through the typed
helpers here; persistence
(:func:`openorc.persistence.events.record_workflow_event`) remains
responsible only for inserting the immutable record.

The coordination contract:

- These helpers are called from inside a service's
  :func:`openorc.services.transaction_composition.composed_transaction`
  block, so the canonical state mutation and the promised event insert
  commit as one database transaction. If event insertion fails, the paired
  canonical mutation rolls back; if the canonical mutation fails or is
  stale, no event is written — the service records the event only after its
  conditional write actually applied.
- There is deliberately no transport-facing "emit an arbitrary
  WorkflowEvent" command and no generic CRUD audit middleware. API routers
  and RQ jobs invoke business services; services produce the appropriate
  event through the focused mappings below. Events are append-only audit
  history, never a reconstruction source for current workflow state.
- Actor identity (:class:`WorkflowActorContext`) carries the locked v1
  ``WorkflowEventActor`` plus optional safe logical ``actor_id`` — the
  authenticated Profile UUID string for OWNER actions. Raw tokens or
  credentials, request bodies, mutable display names, and Workspace
  guidance prose never become actor or context material. HUMAN is not an
  OpenOrc actor (Phase 1 uses OWNER for human authority).
- Exact subject/context discipline: ``task_id`` is set only for truly
  Task-scoped events (a Task-subject event carries ``task_id`` and no
  redundant subject pair; a distinct modeled subject — an OwnerGate — rides
  on ``subject_type``/``subject_id`` over the Task scope). ``context`` is
  small, event-specific, canonical JSON: setting keys plus safe values. It
  never shadows canonical records (Task status, plan/review/gate/PR state)
  and never carries Workspace guidance prose, prompt/template metadata,
  hashes, or credential material.

Coordinated in this module for Phase 2A: the #53 Workspace configuration
changes (the demonstrated ``WORKSPACE_CONFIGURATION_CHANGED`` vocabulary
extension), the #54 terminal Task archival (``TASK_CANCELLED`` /
``TASK_COMPLETED``), and exact current OwnerGate resolution
(``OWNER_GATE_RESOLVED``). Branch binding and other Phase 1 facts that
deliberately have no event type remain non-evented; later Phase 2 workflow
leaves add their own mappings through this same boundary (E9's issue #84
PR-review decision adds ``PR_REVIEWED`` alongside ``PLAN_REVIEWED``; E10a's
issue #227 merge lifecycle adds ``MERGE_REQUESTED``,
``MERGE_REJECTED_BY_GITHUB``, and ``PR_MERGED``).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from openorc.domain.connections import WorkflowRole
from openorc.domain.events import WorkflowEventActor, WorkflowEventType
from openorc.domain.gates import OwnerGateStatus
from openorc.domain.reviews import ReviewOutcome
from openorc.domain.tasks import TaskStatus
from openorc.persistence import events as event_records
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import InvalidCommandError

__all__ = [
    "OwnerGateCostAllowanceRefresh",
    "OwnerReviewerDiscussionDirection",
    "WorkflowActorContext",
    "openorc_actor",
    "owner_actor",
    "producer_actor",
    "record_connection_configuration_changed_event",
    "record_execution_cancelled_event",
    "record_execution_completed_event",
    "record_execution_failed_event",
    "record_execution_started_event",
    "record_guidance_changed_event",
    "record_default_task_budget_changed_event",
    "record_implementation_authorized_event",
    "record_merge_rejected_by_github_event",
    "record_merge_requested_event",
    "record_owner_gate_created_event",
    "record_owner_gate_resolved_event",
    "record_owner_reviewer_discussion_message_event",
    "record_plan_ready_event",
    "record_plan_reviewed_event",
    "record_pr_reviewed_event",
    "record_plan_revision_created_event",
    "record_plan_revision_revised_event",
    "record_planning_started_event",
    "record_pr_created_event",
    "record_pr_merged_event",
    "record_review_iteration_limit_changed_event",
    "record_review_limit_reached_event",
    "record_role_binding_configuration_changed_event",
    "record_task_blocked_event",
    "record_task_started_event",
    "record_task_terminal_event",
]

# The open validated-text subject discriminators demonstrated so far. New
# subject kinds need no schema migration, only a deliberate mapping here.
_SUBJECT_TYPE_WORKSPACE = "workspace"
_SUBJECT_TYPE_OWNER_GATE = "owner_gate"
_SUBJECT_TYPE_TASK_BLOCK = "task_block"
_SUBJECT_TYPE_PLAN_REVISION = "plan_revision"
_SUBJECT_TYPE_REVIEW_ITERATION = "review_iteration"
_SUBJECT_TYPE_REVIEW_LOOP = "review_loop"
_SUBJECT_TYPE_EXECUTION = "execution"
_SUBJECT_TYPE_TASK_PULL_REQUEST = "task_pull_request"

_TERMINAL_TASK_EVENT: dict[TaskStatus, WorkflowEventType] = {
    TaskStatus.CANCELLED: WorkflowEventType.TASK_CANCELLED,
    TaskStatus.COMPLETED: WorkflowEventType.TASK_COMPLETED,
}


@dataclass(frozen=True, slots=True)
class OwnerGateCostAllowanceRefresh:
    """The immutable audit facts of one Owner COST_LIMIT spending authorization.

    The refreshed effective cumulative threshold plus the derivation inputs
    that produced it (issue #291, F8f): the latest retained known cumulative
    Task spend at the Continue, the Task's frozen original authorized budget,
    and the resulting threshold (spend + budget). Every field is a
    nonnegative/positive finite exact decimal, never a binary float; the
    event context serializes them as exact decimal strings. The facts ride
    the resolved gate's OWNER-attributed ``owner_gate_resolved`` event, so
    every historical grant stays recoverable after later Continues overwrite
    the Task's current-threshold column.
    """

    observed_cost_usd: Decimal
    authorized_budget_usd: Decimal
    effective_threshold_usd: Decimal

    def __post_init__(self) -> None:
        for name, minimum in (
            ("observed_cost_usd", 0),
            ("authorized_budget_usd", 0),
            ("effective_threshold_usd", 0),
        ):
            value = getattr(self, name)
            if (
                isinstance(value, bool)
                or not isinstance(value, Decimal)
                or not value.is_finite()
                or value < minimum
            ):
                raise InvalidCommandError(
                    f"cost allowance refresh {name} must be a nonnegative finite "
                    "USD amount (an exact decimal)"
                )


@dataclass(frozen=True, slots=True)
class WorkflowActorContext:
    """The safe application actor identity for one consequential service action.

    ``actor_type`` is from the locked v1 actor vocabulary; ``actor_id`` is
    the optional safe logical actor identity — the authenticated Profile
    UUID string for OWNER actions, and a stable role/session/runtime/GitHub
    identifier where a later capability has one. It deliberately carries
    nothing else: no raw tokens or credentials, no request bodies, no
    mutable display names, and no Workspace guidance prose ever become actor
    material. HUMAN is not an OpenOrc actor; human authority is OWNER.
    """

    actor_type: WorkflowEventActor
    actor_id: str | None

    def __post_init__(self) -> None:
        if not isinstance(self.actor_type, WorkflowEventActor):
            raise InvalidCommandError("actor context requires a WorkflowEventActor")
        if self.actor_id is not None and (
            not isinstance(self.actor_id, str) or not self.actor_id.strip()
        ):
            raise InvalidCommandError("actor_id must be a non-empty string when present")
        if self.actor_type is WorkflowEventActor.OWNER:
            # A human-authority action is identified by the canonical OpenOrc
            # application identity — the authenticated Profile UUID — never a
            # GitHub username, email, or display name.
            if self.actor_id is None:
                raise InvalidCommandError(
                    "OWNER actions require the authenticated Profile UUID as actor identity"
                )
            try:
                UUID(self.actor_id)
            except ValueError as error:
                raise InvalidCommandError(
                    "OWNER actor_id must be the canonical Profile UUID string"
                ) from error


def owner_actor(profile_id: UUID) -> WorkflowActorContext:
    """The actor context for one authenticated OWNER action."""
    return WorkflowActorContext(WorkflowEventActor.OWNER, str(profile_id))


def openorc_actor() -> WorkflowActorContext:
    """The actor context for one trusted server-internal action (issue #483).

    Trusted deployment provisioning and maintenance are OpenOrc-the-system
    facts, never human authority: the event is attributed to the OPENORC
    system actor with no fabricated identity, so an operator's configuration
    change is never recorded as the Workspace Owner's decision.
    """
    return WorkflowActorContext(WorkflowEventActor.OPENORC, None)


def producer_actor(producer_session_id: UUID) -> WorkflowActorContext:
    """The actor context for one Producer-attributed workflow fact.

    ``actor_id`` is the stable Producer session binding UUID — the durable
    identity of the session whose runtime produced the fact — never a
    display name, model name, or raw runtime identifier.
    """
    _require_uuid_command(producer_session_id, "producer_session_id")
    return WorkflowActorContext(WorkflowEventActor.PRODUCER, str(producer_session_id))


def record_review_iteration_limit_changed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    actor: WorkflowActorContext,
    previous_limit: int,
    new_limit: int,
) -> None:
    """Record one review-iteration-limit Workspace configuration change.

    Workspace-scoped (no Task), subject the Workspace, context the setting
    key plus the exact locked previous/new integer values — safe numbers
    only, never anything else from the Workspace row.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_int_command(previous_limit, "previous_limit")
    _require_int_command(new_limit, "new_limit")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        event_type=WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_WORKSPACE,
        subject_id=workspace_id,
        context={
            "setting": "review_iteration_limit",
            "previous": previous_limit,
            "new": new_limit,
        },
    )


def record_default_task_budget_changed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    actor: WorkflowActorContext,
    previous_budget: Decimal | None,
    new_budget: Decimal | None,
) -> None:
    """Record one default-Task-budget Workspace configuration change (issue #240).

    Workspace-scoped (no Task), subject the Workspace, context the setting
    key plus the exact locked previous/new values as exact decimal strings —
    either side may be ``None`` (disabling the spending policy is a
    legitimate, audited change). Never any other Workspace content.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_money_command(previous_budget, "previous_budget")
    _require_money_command(new_budget, "new_budget")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        event_type=WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_WORKSPACE,
        subject_id=workspace_id,
        context={
            "setting": "default_task_budget_usd",
            "previous": None if previous_budget is None else str(previous_budget),
            "new": None if new_budget is None else str(new_budget),
        },
    )


def record_guidance_changed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one Workspace guidance configuration change.

    Workspace-scoped (no Task), subject the Workspace, context identifies
    only the ``guidance`` setting change. Owner-authored guidance prose —
    old or new, and equally any template/hash/version metadata — is
    deliberately absent: the helper accepts no prose parameter at all, so
    it can never be copied into the event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        event_type=WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_WORKSPACE,
        subject_id=workspace_id,
        context={"setting": "guidance"},
    )


def record_role_binding_configuration_changed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    actor: WorkflowActorContext,
    role: WorkflowRole,
) -> None:
    """Record one workflow role-binding configuration change (issue #162).

    Workspace-scoped (no Task), subject the Workspace, context identifies
    only the ``workflow_role_binding`` setting and the affected role. The
    Owner's provider/model identifiers and role-prompt Markdown have no
    parameter in this helper at all, so they can never be copied into the
    event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    if not isinstance(role, WorkflowRole):
        raise InvalidCommandError("role-binding configuration events require a WorkflowRole")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        event_type=WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_WORKSPACE,
        subject_id=workspace_id,
        context={"setting": "workflow_role_binding", "role": role.value},
    )


def record_connection_configuration_changed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    actor: WorkflowActorContext,
    connection_id: UUID,
) -> None:
    """Record one Workspace Connection configuration change (issue #371).

    Workspace-scoped (no Task), subject the Workspace, context identifies
    only the ``connection`` setting and the affected Connection ID. The
    Owner's safe-config values (repository base, control endpoint) have no
    parameter in this helper at all, so they can never be copied into the
    event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(connection_id, "connection_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        event_type=WorkflowEventType.WORKSPACE_CONFIGURATION_CHANGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_WORKSPACE,
        subject_id=workspace_id,
        context={"setting": "connection", "connection_id": str(connection_id)},
    )


def record_planning_started_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one planning-start claim as its exact locked event type (issue #76).

    Task-scoped: the Task is the subject and ``task_id`` is the exact
    reference, so no redundant subject pair is added, and the helper accepts
    no provider/model/prompt/session parameter — the event records only that
    this Task's capacity admission claimed the planning startup. It is
    recorded by the same composed transaction that commits the
    ``queued``/``ready_to_plan`` -> ``planning`` conditional state write, so
    a stale or failed mutation never writes it and a successful claim never
    omits it.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.PLANNING_STARTED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
    )


def record_task_started_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one successful Owner Start authorization (issue #377).

    Task-scoped: the Task is the subject and ``task_id`` is the exact
    reference, so no redundant subject pair is added, and the helper accepts
    no provider/model/prompt/session parameter — the event records only that
    the authenticated Owner successfully authorized the queue-first Start.
    It is recorded by the same composed transaction that commits the guarded
    ``queued`` write with its frozen fingerprint and budget, so a losing,
    stale, or failed start never writes it and a successful start never
    omits it. It is the Start authorization's audit fact, not a
    scheduler/capacity event: no ``task_queued`` vocabulary exists by design
    and the later FIFO admission keeps its own ``planning_started`` fact.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.TASK_STARTED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
    )


def record_task_terminal_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    actor: WorkflowActorContext,
    terminal_status: TaskStatus,
) -> None:
    """Record one terminal Task archival as its exact locked event type.

    Task-scoped: the Task is the subject and ``task_id`` is the exact
    reference, so no redundant subject pair is added. Cancellation maps to
    ``TASK_CANCELLED``, completion to ``TASK_COMPLETED``; any nonterminal
    status is an invalid command (never fabricated into an event).
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    event_type = (
        _TERMINAL_TASK_EVENT.get(terminal_status)
        if isinstance(terminal_status, TaskStatus)
        else None
    )
    if event_type is None:
        raise InvalidCommandError(
            "terminal archival events require a terminal TaskStatus (cancelled or completed)"
        )
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=event_type,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
    )


def record_owner_gate_resolved_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    actor: WorkflowActorContext,
    outcome: OwnerGateStatus,
    review_iteration_id: UUID | None = None,
    review_outcome: ReviewOutcome | None = None,
    cost_allowance_refresh: OwnerGateCostAllowanceRefresh | None = None,
) -> None:
    """Record one exact current OwnerGate resolution.

    Task-scoped; the primary modeled subject is the resolved OwnerGate
    (``subject_type``/``subject_id``) over the Task scope. Context carries
    the single safe semantic ``outcome`` value. Ordinary Owner-driven
    resolutions (approved/rejected/cancelled) carry exactly that context
    and nothing else. A Reviewer-driven settlement (``settled``, issue
    #211) additionally carries the settling formal result's safe
    references — the finalized ``review_iteration_id`` and its
    ``review_outcome`` (the accepted/changes_requested judgment) — and both
    are required with ``settled`` and forbidden with any Owner outcome, so
    Owner-resolved events keep their exact pre-#211 shape. A pending
    outcome is an invalid command, not an event. The summary, findings,
    gate record, and every other canonical fact are never copied into the
    event.

    The optional ``cost_allowance_refresh`` (issue #291, F8f) is the
    immutable Owner-attributed audit of one COST_LIMIT gate's spending
    authorization: the refreshed effective cumulative threshold plus its
    derivation inputs, all exact decimal strings, recorded atomically with
    the authorization against the exact resolved gate. It is admitted only
    with an Owner-driven ``approved`` outcome and forbidden with every
    other, so ordinary approvals keep their exact pre-F8f shape and no
    settled/rejected/cancelled event ever carries a grant.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(owner_gate_id, "owner_gate_id")
    if not isinstance(outcome, OwnerGateStatus) or outcome is OwnerGateStatus.PENDING:
        raise InvalidCommandError(
            "resolved-gate events require a terminal OwnerGateStatus outcome "
            "(approved, rejected, cancelled, or settled)"
        )
    context: dict[str, str]
    if outcome is OwnerGateStatus.SETTLED:
        if review_iteration_id is None or review_outcome is None:
            raise InvalidCommandError(
                "settled-gate events require the settling review iteration "
                "id and its reviewer outcome"
            )
        _require_uuid_command(review_iteration_id, "review_iteration_id")
        if not isinstance(review_outcome, ReviewOutcome):
            raise InvalidCommandError("settled-gate events require a ReviewOutcome review_outcome")
        context = {
            "outcome": outcome.value,
            "review_iteration_id": str(review_iteration_id),
            "review_outcome": review_outcome.value,
        }
    else:
        if review_iteration_id is not None or review_outcome is not None:
            raise InvalidCommandError(
                "only settled-gate events carry the settling review iteration "
                "references; owner resolutions carry the outcome value alone"
            )
        if cost_allowance_refresh is not None and outcome is not OwnerGateStatus.APPROVED:
            raise InvalidCommandError(
                "a cost allowance refresh is audited only with an Owner-approved gate resolution"
            )
        if cost_allowance_refresh is not None:
            context = {
                "outcome": outcome.value,
                "cost_effective_threshold_usd": str(cost_allowance_refresh.effective_threshold_usd),
                "cost_observed_usd": str(cost_allowance_refresh.observed_cost_usd),
                "cost_authorized_budget_usd": str(cost_allowance_refresh.authorized_budget_usd),
            }
        else:
            context = {"outcome": outcome.value}
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.OWNER_GATE_RESOLVED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_OWNER_GATE,
        subject_id=owner_gate_id,
        context=context,
    )


class OwnerReviewerDiscussionDirection(StrEnum):
    """The safe direction-only vocabulary for Owner ↔ Reviewer discussion audit.

    One discussion exchange produces exactly two message facts: the Owner's
    message routed to the Reviewer, and the Reviewer's reply routed back.
    The direction value is the only conversation-shaped fact an event
    carries — never the message or reply text itself.
    """

    OWNER_TO_REVIEWER = "owner_to_reviewer"
    REVIEWER_TO_OWNER = "reviewer_to_owner"


def record_owner_reviewer_discussion_message_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    actor: WorkflowActorContext,
    direction: OwnerReviewerDiscussionDirection,
) -> None:
    """Record one direction-only Owner ↔ Reviewer discussion message fact (issue #79).

    Task-scoped; the primary modeled subject is the addressed OwnerGate
    (``subject_type``/``subject_id``) over the Task scope, because the
    discussion is admitted at exactly one pending current gate. Context
    carries the single safe ``direction`` value and nothing else. The
    helper accepts no message, reply, prose, prompt, or content parameter,
    so no discussion text can ever be copied into the event: this audits
    THAT the exchange occurred, not what was said. The caller supplies the
    safe actor context (the authenticated OWNER Profile identity for the
    Owner message, the REVIEWER session identity for the reply).
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(owner_gate_id, "owner_gate_id")
    if not isinstance(actor, WorkflowActorContext):
        raise InvalidCommandError("discussion message events require a WorkflowActorContext actor")
    if not isinstance(direction, OwnerReviewerDiscussionDirection):
        raise InvalidCommandError(
            "discussion message events require an OwnerReviewerDiscussionDirection"
        )
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.OWNER_REVIEWER_DISCUSSION_MESSAGE,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_OWNER_GATE,
        subject_id=owner_gate_id,
        context={"direction": direction.value},
    )


def record_plan_revision_created_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    plan_revision_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one immutable PlanRevision becoming the Task's first plan (issue #77).

    Task-scoped; the primary modeled subject is the created PlanRevision
    (``subject_type``/``subject_id``) over the Task scope. The actor is the
    safe bound Producer logical identity supplied by the calling capability.
    The helper accepts no plan-text, findings, prompt, or repository-context
    parameter, so nothing but the modeled subject fact can ever be copied
    into the event.
    """
    _record_plan_revision_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        plan_revision_id=plan_revision_id,
        actor=actor,
        event_type=WorkflowEventType.PLAN_REVISION_CREATED,
    )


def record_plan_revision_revised_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    plan_revision_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one E3-directed PlanRevision superseding the current plan (issue #77).

    Task-scoped; the primary modeled subject is the new PlanRevision
    (``subject_type``/``subject_id``) over the Task scope. The actor is the
    safe bound Producer logical identity supplied by the calling capability.
    The helper accepts no plan-text, findings, prompt, or repository-context
    parameter, so nothing but the modeled subject fact can ever be copied
    into the event.
    """
    _record_plan_revision_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        plan_revision_id=plan_revision_id,
        actor=actor,
        event_type=WorkflowEventType.PLAN_REVISION_REVISED,
    )


def record_plan_ready_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    plan_revision_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one Reviewer-accepted plan becoming ready for Owner authorization (issue #80).

    Task-scoped; the primary modeled subject is the accepted PlanRevision
    (``subject_type``/``subject_id``) over the Task scope. The actor is the
    safe control-plane identity supplied by the calling capability: E5's
    gate presentation is OpenOrc's coordination fact — the accepted plan is
    presented automatically as the natural continuation of accepted formal
    review — and never an Owner decision. The helper accepts no plan-text
    or evidence parameter, so nothing but the modeled subject fact can ever
    be copied into the event; the acceptance evidence stays canonical on
    the ReviewIteration and the presented gate record.
    """
    _record_plan_revision_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        plan_revision_id=plan_revision_id,
        actor=actor,
        event_type=WorkflowEventType.PLAN_READY,
    )


def record_implementation_authorized_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    plan_revision_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record the Owner's implementation authorization of one exact plan (issue #80).

    Task-scoped; the primary modeled subject is the authorized PlanRevision
    (``subject_type``/``subject_id``) over the Task scope. The actor is the
    authenticated Owner logical identity supplied by the calling capability:
    this is the safe audit fact of the human authorization boundary, whose
    decision record is the APPROVED IMPLEMENTATION_AUTHORIZATION gate
    (subjected by the paired ``owner_gate_resolved`` event). The helper
    accepts no plan-text or decision-detail parameter, so nothing but the
    modeled subject fact can ever be copied into the event.
    """
    _record_plan_revision_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        plan_revision_id=plan_revision_id,
        actor=actor,
        event_type=WorkflowEventType.IMPLEMENTATION_AUTHORIZED,
    )


def record_execution_started_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    execution_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record the Producer-attributed dispatch claim of one attempt (issue #81).

    Task-scoped; the primary modeled subject is the claimed Execution
    (``subject_type``/``subject_id``) over the Task scope. The context is
    deliberately empty: the event type is the fact, the attempt's canonical
    state lives on the Execution row, and nothing canonical is ever copied
    into the event.
    """
    _record_execution_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        execution_id=execution_id,
        actor=actor,
        event_type=WorkflowEventType.EXECUTION_STARTED,
    )


def record_execution_completed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    execution_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record the successful completion of one implementation attempt (issue #81).

    The validated ``implementation_result`` payload lives on the Execution
    row as its canonical home; the event never copies it.
    """
    _record_execution_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        execution_id=execution_id,
        actor=actor,
        event_type=WorkflowEventType.EXECUTION_COMPLETED,
    )


def record_execution_cancelled_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    execution_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record the Owner-attributed cancellation of one interrupted attempt (issue #299).

    The unified Cancel command finalizes an affected unfinished Execution
    with terminal ``CANCELLED`` accounting inside its decision transaction;
    this event is that fact's audit record. Task-scoped; the primary modeled
    subject is the finalized Execution over the Task scope. The actor is
    supplied by the calling capability — the same OWNER context the
    cancellation's terminal event carries, so the audit lineage is
    contiguous. No context is recorded: the terminal status and updated_at
    live on the Execution row and are never shadowed into the event.
    """
    _record_execution_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        execution_id=execution_id,
        actor=actor,
        event_type=WorkflowEventType.EXECUTION_CANCELLED,
    )


def record_execution_failed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    execution_id: UUID,
    actor: WorkflowActorContext,
    failure_kind: str,
) -> None:
    """Record the truthful failure classification of one attempt (issue #81).

    ``failure_kind`` is one stable, content-safe classification token
    supplied by the calling seam (the stale-authority or runtime-pre-effect
    classification); no exception text, no raw error content, and no
    canonical-state copy ever enters the event.
    """
    if not isinstance(failure_kind, str) or not failure_kind.strip():
        raise InvalidCommandError("execution failure events require a non-empty failure kind")
    _record_execution_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        execution_id=execution_id,
        actor=actor,
        event_type=WorkflowEventType.EXECUTION_FAILED,
        context={"failure_kind": failure_kind},
    )


def _record_execution_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    execution_id: UUID,
    actor: WorkflowActorContext,
    event_type: WorkflowEventType,
    context: dict[str, str] | None = None,
) -> None:
    """Write one execution event with its exact locked event type."""
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(execution_id, "execution_id")
    if not isinstance(actor, WorkflowActorContext):
        raise InvalidCommandError("execution events require a WorkflowActorContext actor")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=event_type,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_EXECUTION,
        subject_id=execution_id,
        context=context,
    )


def _record_plan_revision_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    plan_revision_id: UUID,
    actor: WorkflowActorContext,
    event_type: WorkflowEventType,
) -> None:
    """Write one plan-revision event with its exact locked event type."""
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(plan_revision_id, "plan_revision_id")
    if not isinstance(actor, WorkflowActorContext):
        raise InvalidCommandError("plan revision events require a WorkflowActorContext actor")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=event_type,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_PLAN_REVISION,
        subject_id=plan_revision_id,
    )


def record_plan_reviewed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    review_iteration_id: UUID,
    actor: WorkflowActorContext,
    outcome: ReviewOutcome,
) -> None:
    """Record one finalized review decision on its iteration (issue #210).

    Task-scoped; the primary modeled subject is the finalized
    ReviewIteration — the canonical home of the recorded result — over the
    Task scope. Context carries the single safe semantic ``outcome`` value
    (accepted/changes_requested), mirroring the resolved-gate event: the
    summary, the findings document, and every other canonical iteration
    fact are never copied into the event. The actor is supplied by the
    calling capability — the exact REVIEWER session records the Reviewer's
    decision.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(review_iteration_id, "review_iteration_id")
    if not isinstance(outcome, ReviewOutcome):
        raise InvalidCommandError("reviewed events require a ReviewOutcome")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.PLAN_REVIEWED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_REVIEW_ITERATION,
        subject_id=review_iteration_id,
        context={"outcome": outcome.value},
    )


def record_pr_reviewed_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    review_iteration_id: UUID,
    actor: WorkflowActorContext,
    outcome: ReviewOutcome,
) -> None:
    """Record one finalized PR-review decision on its iteration (issue #84).

    The PR-review sibling of :func:`record_plan_reviewed_event`, sharing its
    exact discipline: Task-scoped, the primary modeled subject is the
    finalized ReviewIteration — the canonical home of the recorded result —
    over the Task scope, and the context carries the single safe semantic
    ``outcome`` value only. The summary, the findings document, the PR/head
    identity, and every other canonical fact are never copied into the
    event. The actor is supplied by the calling capability — the exact
    REVIEWER session records the Reviewer's decision.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(review_iteration_id, "review_iteration_id")
    if not isinstance(outcome, ReviewOutcome):
        raise InvalidCommandError("reviewed events require a ReviewOutcome")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.PR_REVIEWED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_REVIEW_ITERATION,
        subject_id=review_iteration_id,
        context={"outcome": outcome.value},
    )


def record_owner_gate_created_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one pending OwnerGate decision record (issue #210).

    Task-scoped; the primary modeled subject is the new pending gate over
    the Task scope. No context is recorded: the gate's type, exact subject,
    and status are canonical on the gate row and are never shadowed into
    the event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(owner_gate_id, "owner_gate_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.OWNER_GATE_CREATED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_OWNER_GATE,
        subject_id=owner_gate_id,
    )


def record_task_blocked_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_block_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one durable TaskBlock blocking condition (issue #82).

    Task-scoped; the primary modeled subject is the new TaskBlock over the
    Task scope. No context is recorded: the block's reason and recovery
    context are canonical on the block row and are never shadowed into the
    event. The calling capability emits this event atomically with the
    block creation and its paired workflow effects.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_block_id, "task_block_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.TASK_BLOCKED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_TASK_BLOCK,
        subject_id=task_block_id,
    )


def record_task_abandoned_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    actor: WorkflowActorContext,
    send_claim_id: UUID,
    detached_turn_receipt_id: UUID,
    failure_episode_id: UUID,
) -> None:
    """Record one Owner-attributed controlled abandonment decision (issue #575).

    Task-scoped; the primary modeled subject is the resolved ``BLOCK_RESOLUTION``
    gate the abandonment decision resolved over the Task scope. The context
    carries only the exact safe references of the stranded attempt the
    decision abandoned — the one-shot runtime send claim, its correlated
    detached-turn receipt, and the escalated failure episode — plus the
    explicit acknowledgement token: the Owner decision accepts residual
    native execution and token-consumption risk without proving
    non-delivery. The claim, receipt, episode, block, and gate records stay
    canonical on their own rows and are never shadowed into the event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(owner_gate_id, "owner_gate_id")
    _require_uuid_command(send_claim_id, "send_claim_id")
    _require_uuid_command(detached_turn_receipt_id, "detached_turn_receipt_id")
    _require_uuid_command(failure_episode_id, "failure_episode_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.TASK_ABANDONED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_OWNER_GATE,
        subject_id=owner_gate_id,
        context={
            "send_claim_id": str(send_claim_id),
            "detached_turn_receipt_id": str(detached_turn_receipt_id),
            "failure_episode_id": str(failure_episode_id),
            "acknowledged_uncertain_delivery": True,
        },
    )


def record_pr_created_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_pull_request_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one canonical pull request publication (issue #83).

    Task-scoped; the primary modeled subject is the canonical TaskPullRequest
    over the Task scope. No context is recorded: the PR's stable GitHub
    identity, reconciled head, and base are canonical on the record and are
    never shadowed into the event. The calling capability emits this event
    atomically with the ``reviewing`` transition it finalizes.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_pull_request_id, "task_pull_request_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.PR_CREATED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_TASK_PULL_REQUEST,
        subject_id=task_pull_request_id,
    )


def record_merge_requested_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_pull_request_id: UUID,
    owner_gate_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one Owner-authorized exact-head merge request (issue #227).

    Task-scoped; the primary modeled subject is the canonical TaskPullRequest
    over the Task scope. Context carries the single safe reference to the
    resolved ``MERGE_DECISION`` gate whose approval authorized the request,
    so the durable Owner provenance chain stays ``OWNER_GATE_RESOLVED`` plus
    ``MERGE_REQUESTED``. No merge mechanics, GitHub response material, or
    credential facts are recorded: the request itself and the exact head are
    canonical on the gate and pull-request records.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_pull_request_id, "task_pull_request_id")
    _require_uuid_command(owner_gate_id, "owner_gate_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.MERGE_REQUESTED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_TASK_PULL_REQUEST,
        subject_id=task_pull_request_id,
        context={"owner_gate_id": str(owner_gate_id)},
    )


def record_merge_rejected_by_github_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_pull_request_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one GitHub-owned refusal of a requested exact-head merge (issue #227).

    Task-scoped; the primary modeled subject is the canonical TaskPullRequest
    over the Task scope. GITHUB provenance: GitHub received and refused the
    merge itself under its own policy or state. No context is recorded: the
    refusal fact is the event, and GitHub error bodies, policy detail, and
    OpenOrc-side recovery context are never copied into the audit.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_pull_request_id, "task_pull_request_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.MERGE_REJECTED_BY_GITHUB,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_TASK_PULL_REQUEST,
        subject_id=task_pull_request_id,
    )


def record_pr_merged_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_pull_request_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record one GitHub-confirmed merge of the canonical TaskPullRequest (issue #227).

    Task-scoped; the primary modeled subject is the canonical TaskPullRequest
    over the Task scope. GITHUB provenance: the merged fact comes from
    authoritative GitHub reconciliation, whatever path requested the merge.
    No context is recorded: the merged state, merge instant, and stable
    GitHub identity are canonical on the TaskPullRequest record and are
    never shadowed into the event.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_pull_request_id, "task_pull_request_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.PR_MERGED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_TASK_PULL_REQUEST,
        subject_id=task_pull_request_id,
    )


def record_review_limit_reached_event(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    review_loop_id: UUID,
    actor: WorkflowActorContext,
) -> None:
    """Record the FIRST exhaustion of a review loop's autonomous budget.

    Task-scoped; the primary modeled subject is the ReviewLoop whose
    snapshotted budget was crossed. No context is recorded: the
    snapshotted ``iteration_limit`` is canonical on the loop row and is
    never shadowed into the event. The calling capability emits this event
    exactly once per loop — on the first exhaustion only; later
    Owner-mediated disagreements create fresh REVIEW_RESOLUTION gates
    without re-representing the already-exhausted budget as newly reached.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(review_loop_id, "review_loop_id")
    event_records.record_workflow_event(
        transaction_pool,
        workspace_id=workspace_id,
        task_id=task_id,
        event_type=WorkflowEventType.REVIEW_LIMIT_REACHED,
        actor_type=actor.actor_type,
        actor_id=actor.actor_id,
        subject_type=_SUBJECT_TYPE_REVIEW_LOOP,
        subject_id=review_loop_id,
    )


def _require_uuid_command(value: object, name: str) -> None:
    """Reject a malformed UUID argument before any event is written."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_int_command(value: object, name: str) -> None:
    """Reject a malformed integer argument before any event is written."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidCommandError(f"{name} must be an integer")


def _require_money_command(value: object, name: str) -> None:
    """Reject a malformed USD amount argument before any event is written.

    An exact decimal (never a binary float, never a bool), finite, and
    positive — or ``None`` for the disabling value. The audit context
    stringifies it; the event helper admits only already-validated values.
    """
    if value is None:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, Decimal)
        or not value.is_finite()
        or value <= 0
    ):
        raise InvalidCommandError(f"{name} must be None or a positive finite decimal")
