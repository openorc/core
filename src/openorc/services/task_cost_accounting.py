"""Task cost accounting and spending-policy evaluation service (issue #240).

The focused read/checkpoint/check application service behind OpenOrc's
best-effort, Cline-reported Task cost accounting. It owns two things and
nothing else:

- **Checkpointing** one exact bound Task/role/Connection session's
  aggregate reported USD cost as the session's high-water durable fact
  (never the root/lead-agent scope, never a substituted or invented
  value).
- **Enforcing** the Owner-configured budget by entering the existing
  ``BLOCKED`` state through the shared E10b Owner-attributed blocking
  composition when a LIVE usage observation crosses the Task's effective
  cumulative threshold **while the observing session's exact current,
  admitted and positively start-correlated autonomous operation is
  proven** (issue #291, as amended by issue #444, F8f). Enforcement is
  never a pre-dispatch check and never applies to idle work: an
  observation on an idle Task checkpoints and nothing else, and a crossing
  without proven observing-operation eligibility composes no block.

Boundary discipline:

- The caller supplies durable Task/session identifiers, the Cline typed
  aggregate value (an exact ``Decimal`` extracted from the shared
  pinned-usage projection's session-wide ``aggregate_usage`` scope — never
  a raw SDK object), and
  the eligible operation's durable detached-turn receipt identity. Usage
  reads are SDK I/O and happen OUTSIDE any database transaction; the
  checkpoint and the budget evaluation compose in one fresh short
  ``composed_transaction`` whose FIRST lock acquisition is the
  account-operational barrier (the accountable Workspace Owner Profile,
  resolved from durable Workspace state, composed before the Task row lock
  per the profile_lifecycle_guard ordering contract with account
  deletion), after which Task-then-session lock ordering stays consistent
  with every other Task mutation.
- A valid observation (the reading addresses the exact binding row —
  advanced, equal, or lower) and its high-water update result are separate
  facts (issue #444): a valid equal cumulative reading still evaluates the
  budget when the operation is eligible, while a stale or foreign reading
  that matches no row is never valid, checkpoints nothing, and never
  reduces retained costs. Absent, unusable, or foreign observations are
  unknown truth: they checkpoint nothing, block nothing, and never
  authorize anything. Unavailable readings are deliberately nonblocking
  (no speculative fail-closed cost gate exists).
- A reached threshold is authoritative-but-soft: the blocking decision is
  re-verified under the lock by the shared composition — including the
  mandatory observing-operation eligibility guard (the exact detached-turn
  receipt re-proven admitted, start-correlated, and bound to the READY
  session) — and an already-blocked, archived, terminal, or unauthorized
  Task never receives a duplicate block, duplicate intent, or new
  interrupt. The threshold is the Task's effective cumulative spending
  authorization — the frozen ``authorized_task_budget_usd`` until a
  guarded Owner Continue refreshes it (``effective_cost_threshold_usd``),
  never reset downward and never reduced by any observation.
- This service neither resumes nor retries the blocked Task:
  ``COST_LIMIT`` resolution belongs entirely to the Owner's Type A
  decision (F8f, issue #291). A turn that wins the race against the
  composed Interrupt fails closed into the existing blocked-episode
  settlement and Owner-resolution rules; the completed formal result is
  never processed on the blocked Task.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from uuid import UUID

from openorc.domain.blocks import TaskBlock
from openorc.domain.intents import TaskInterruptIntent
from openorc.domain.tasks import Task, TaskStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence import ownership as ownership_records
from openorc.persistence import sessions as session_records
from openorc.persistence import tasks as task_records
from openorc.persistence.pool import DatabasePool
from openorc.services import task_abort
from openorc.services.errors import InvalidCommandError
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "SessionCostObservation",
    "SessionCostObservationKind",
    "observe_session_usage",
]

_SERVICE_TRACER_SCOPE = "openorc.services.task_cost_accounting"
_OBSERVE_SPAN_NAME = "task_cost_accounting.observe_session_usage"

# The workflow phases in which a reached budget threshold enforces the
# blocking decision. Checkpointing truthful cost is valid for every Task
# state; enforcement is not — a queued or terminal Task has no active work
# whose standing authorization could interrupt, and the shared blocking
# composition re-verifies the same eligibility under its own lock.
# ``waiting_for_owner`` is deliberately excluded (issue #291, F8f,
# Owner-approved amendment): a late observation sampled in-flight can reach
# this transaction after the finished turn already installed an ordinary
# Owner approval gate, and a cost block here would supersede that approval
# boundary — the no-idle-blocking contract. The gate wait checkpoints its
# truthful spend and defers enforcement to the next active autonomous turn;
# the guard is cost-specific and leaves the Owner Abort's own dispatch
# eligibility untouched.
_COST_ENFORCEMENT_ELIGIBLE_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.PLANNING,
        TaskStatus.IMPLEMENTING,
        TaskStatus.REVIEWING,
    }
)


class SessionCostObservationKind(StrEnum):
    """The classified outcome of one session usage observation.

    ``checkpointed`` retained the reading and the budget is not exhausted;
    ``blocked`` retained the reading and composed the atomic cost-limit
    block under the lock (post-commit interrupt dispatches are attached);
    ``not_observed`` carried no usable aggregate reading (unknown — nothing
    written, nothing blocked); ``ignored_foreign`` was stale, foreign, or
    not-higher and matched no checkpointable row; ``budget_disabled`` and
    ``task_not_current`` retained the truthful reading but no standing
    policy applies; ``already_blocked`` found the Task already blocked and
    never duplicated any blocking fact; ``task_archived`` (issue #608)
    found the Task already archived — immutable historical evidence — and
    neither checkpointed the reading nor evaluated any policy.
    """

    CHECKPOINTED = "checkpointed"
    BLOCKED = "blocked"
    NOT_OBSERVED = "not_observed"
    IGNORED_FOREIGN = "ignored_foreign"
    BUDGET_DISABLED = "budget_disabled"
    TASK_NOT_CURRENT = "task_not_current"
    ALREADY_BLOCKED = "already_blocked"
    TASK_ARCHIVED = "task_archived"


@dataclass(frozen=True, slots=True)
class SessionCostObservation:
    """The typed result of one session usage observation.

    ``task`` is the locked current Task when one exists. ``task_block`` and
    ``interrupt_dispatches`` are present only for ``blocked``; the dispatch
    obligations are ``(intent, external_session_id)`` pairs to be dispatched
    strictly after the observation transaction committed and with no
    database transaction open.
    """

    kind: SessionCostObservationKind
    task: Task | None = None
    task_block: TaskBlock | None = None
    interrupt_dispatches: tuple[tuple[TaskInterruptIntent, str], ...] = ()


def _require_uuid_command(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_aggregate_total_cost(value: object) -> None:
    """Validate the typed aggregate reading before any state is touched."""
    if value is None:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, Decimal)
        or not value.is_finite()
        or value < 0
    ):
        raise InvalidCommandError(
            "aggregate_total_cost must be None or a nonnegative finite USD amount "
            "(an exact decimal extracted from the typed activity snapshot)"
        )


def _effective_cost_threshold(task: Task) -> Decimal:
    """The Task's effective cumulative spending threshold.

    The frozen ``authorized_task_budget_usd`` until a guarded Owner Continue
    refreshes the allowance (``effective_cost_threshold_usd``, issue #291);
    never reset downward and never reduced by any observation. The caller has
    already established a non-NULL authorized budget.
    """
    if task.effective_cost_threshold_usd is not None:
        return task.effective_cost_threshold_usd
    assert task.authorized_task_budget_usd is not None  # caller-checked
    return task.authorized_task_budget_usd


def _blocked_observation(
    result: task_abort.OwnerAuthorizedCostLimitBlock, fallback_task: Task | None
) -> SessionCostObservation:
    """Map the shared blocking composition result into an observation outcome."""
    if result.kind is task_abort.CostLimitBlockOutcomeKind.BLOCKED_WITH_INTERRUPTS:
        return SessionCostObservation(
            kind=SessionCostObservationKind.BLOCKED,
            task=result.task,
            task_block=result.task_block,
            interrupt_dispatches=result.interrupt_dispatches,
        )
    if result.kind is task_abort.CostLimitBlockOutcomeKind.ALREADY_BLOCKED:
        return SessionCostObservation(
            kind=SessionCostObservationKind.ALREADY_BLOCKED,
            task=result.task if result.task is not None else fallback_task,
        )
    # Under the same transaction and lock the re-verified threshold cannot
    # have retreated, and a proven eligible observing operation is never
    # dropped by the guard without the receipt having moved; a
    # NOT_APPLICABLE here is a defensive classification: the checkpoint
    # stands, no block is manufactured.
    return SessionCostObservation(kind=SessionCostObservationKind.CHECKPOINTED, task=fallback_task)


def observe_session_usage(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    task_agent_session_id: UUID,
    connection_id: UUID,
    aggregate_total_cost: Decimal | None,
    eligible_operation_receipt_id: UUID | None = None,
) -> SessionCostObservation:
    """Checkpoint one session's aggregate reported cost and evaluate its Task budget.

    One fresh short composed transaction whose FIRST lock acquisition is the
    account-operational barrier (the accountable Workspace Owner Profile,
    resolved from durable Workspace state, composed before the Task row lock
    per the profile_lifecycle_guard ordering contract): the exact-scope
    high-water checkpoint (only when the binding tuple matches), then the
    budget evaluation against the role-agnostic retained-cost aggregate
    against the Task's effective cumulative threshold. A reached threshold
    composes the shared Owner-authorized cost-limit block in the SAME
    transaction — block, ``blocked`` transition, OWNER audit, and exact
    one-shot Interrupt intents commit or roll back together — with the
    interrupt dispatches returned for post-commit handling. A ``None``
    reading is unknown truth: nothing is written and nothing is blocked.

    A valid observation and its high-water update result are separate facts
    (issue #444): a reading that addresses the exact binding row — advanced,
    equal, or lower — is valid and evaluates the budget, while a stale or
    foreign reading that matches no row is ``ignored_foreign`` and never
    becomes an accounting fact.

    The ``eligible_operation_receipt_id`` (issue #291, as amended by issue
    #444) is the trusted live-observation evidence that the observing
    session's exact current, admitted and positively start-correlated
    autonomous operation is in flight: only a crossing supplied with that
    durable receipt identity attempts the block, and the shared composition
    re-proves it under the Task row lock before composing anything. A
    crossing without it — an idle Task, a reserved but undispatched claim, a
    late observation after the turn returned, a merely claimed or queued
    receipt — checkpoints its truthful spend and defers enforcement to the
    next active autonomous turn. No status alone, no reserved claim, and no
    legacy activity fact is ever proof of an active turn.

    The archival boundary (issue #608) is classified under the same Task row
    lock, strictly before any write: an archived Task never receives the
    checkpoint or any threshold action, while a terminalized Task that has
    not yet been archived keeps its already-authorized checkpoint.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(task_agent_session_id, "task_agent_session_id")
    _require_uuid_command(connection_id, "connection_id")
    _require_aggregate_total_cost(aggregate_total_cost)
    if eligible_operation_receipt_id is not None and not isinstance(
        eligible_operation_receipt_id, UUID
    ):
        raise InvalidCommandError("eligible_operation_receipt_id must be a UUID or None")
    with application_span(_SERVICE_TRACER_SCOPE, _OBSERVE_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_OBSERVE_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        with composed_transaction(pool) as transaction_pool:
            # The account-operational barrier is the FIRST lock acquisition
            # of this Owner-attributed transaction: the accountable
            # Workspace Owner Profile is resolved from durable Workspace
            # state and its FOR KEY SHARE guard composes BEFORE the Task row
            # lock, preserving the profile_lifecycle_guard ordering contract
            # with account deletion. Task scope, budget, and threshold are
            # then revalidated under the Task lock, and the checkpoint keeps
            # the Task-then-session ordering consistent with every other
            # Task mutation and with the blocking composition below.
            workspace = ownership_records.get_workspace(transaction_pool, workspace_id=workspace_id)
            if workspace is None:
                # The addressed Workspace row is missing: a stale/foreign
                # classification, never a guessed-around durable invariant.
                return SessionCostObservation(kind=SessionCostObservationKind.IGNORED_FOREIGN)
            require_account_operational(transaction_pool, profile_id=workspace.owner_profile_id)
            locked = task_records.get_task_for_update(transaction_pool, task_id)
            if locked is None or locked.workspace_id != workspace_id:
                return SessionCostObservation(kind=SessionCostObservationKind.IGNORED_FOREIGN)
            if locked.archived_at is not None:
                # The archival boundary (issue #608): an archived Task is
                # immutable historical evidence, never an accounting
                # subject. The checkpoint below must never run for it —
                # classification happens under the Task row lock, strictly
                # before any write — and no threshold action is composed.
                # A terminalized Task that has not yet been archived stays
                # on the existing path: its checkpoint is already
                # authorized retained-cost accounting.
                return SessionCostObservation(
                    kind=SessionCostObservationKind.TASK_ARCHIVED, task=locked
                )
            if aggregate_total_cost is None:
                # An absent or unusable aggregate reading is unknown —
                # never zero, never blocking, and nothing is written.
                return SessionCostObservation(
                    kind=SessionCostObservationKind.NOT_OBSERVED, task=locked
                )
            checkpoint = session_records.checkpoint_task_agent_session_cost(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=task_agent_session_id,
                connection_id=connection_id,
                retained_cost_usd=aggregate_total_cost,
            )
            if not checkpoint.matched:
                # A stale or foreign reading matched no row: truthful
                # no-op, never another Task's accounting, never a valid
                # observation (issue #444). A valid equal or lower reading
                # keeps evaluating the budget below.
                return SessionCostObservation(
                    kind=SessionCostObservationKind.IGNORED_FOREIGN, task=locked
                )
            if locked.status is TaskStatus.BLOCKED:
                return SessionCostObservation(
                    kind=SessionCostObservationKind.ALREADY_BLOCKED, task=locked
                )
            if locked.authorized_task_budget_usd is None:
                return SessionCostObservation(
                    kind=SessionCostObservationKind.BUDGET_DISABLED, task=locked
                )
            if locked.status not in _COST_ENFORCEMENT_ELIGIBLE_STATUSES:
                return SessionCostObservation(
                    kind=SessionCostObservationKind.TASK_NOT_CURRENT, task=locked
                )
            costs = session_records.sum_task_retained_session_costs(
                transaction_pool, task_id=task_id
            )
            effective_threshold = _effective_cost_threshold(locked)
            if costs.known_total_usd is None or costs.known_total_usd < effective_threshold:
                return SessionCostObservation(
                    kind=SessionCostObservationKind.CHECKPOINTED, task=locked
                )
            if eligible_operation_receipt_id is None:
                # The threshold is crossed but no exact current, admitted and
                # positively start-correlated autonomous operation of this
                # session was proven: the crossing checkpoints its truthful
                # spend and defers enforcement to the next active turn
                # (issue #291, as amended by issue #444). No block, no
                # interrupt, and no gratuitous stop of idle work.
                return SessionCostObservation(
                    kind=SessionCostObservationKind.CHECKPOINTED, task=locked
                )
            return _blocked_observation(
                task_abort.apply_owner_authorized_cost_limit_block(
                    transaction_pool,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    observing_task_agent_session_id=task_agent_session_id,
                    eligible_operation_receipt_id=eligible_operation_receipt_id,
                ),
                fallback_task=locked,
            )
