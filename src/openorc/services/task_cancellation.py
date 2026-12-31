"""E10b: the unified Owner Task-cancellation command (issue #228).

``cancel_task`` is the ONE Owner-authorized Cancel command: from a current
safely inactive Task it archives the Task terminal ``CANCELLED``, releases
its issue's one-current-Task mapping, resolves its exact current pending
OwnerGate (when one exists), closes its OPEN ReviewLoops, and — when the
canonical open/unmerged pull request may require closure — requests that
closure once under the recorded Profile's user authorization. Cancel never
calls the runtime abort: the two Owner controls are mutually exclusive by
authoritative workflow eligibility.

Eligibility is rechecked on every invocation from durable state, never from
a caller-supplied claim: the exact current non-archived Task under the
caller's ``state_token``, in one of the safely inactive states —
``ready_to_plan``, ``queued``, ``waiting_for_owner`` at its exact current
pending OwnerGate of any type, or ``blocked`` with every durable
outstanding runtime work fact accounted (issue #278: a ``blocked`` Task
whose current gate is one of the three F3 exceptional kinds cancels
through the same command and resolves that exact gate, while a gate-less
``blocked`` Task keeps the legacy gate-less archival). Autonomous
progression (``planning``/``implementing``/``reviewing``) is inapplicable —
the Owner uses Abort first — and an outstanding runtime work fact (an
unsettled or unresolved Interrupt intent, an open Execution, a pending
RuntimeRequest, an F2 send claim still conservatively claimed on its
current subject, an unsettled planning bootstrap, or a reserved
unfinalized ReviewIteration still addressing the current subject without
positively proven non-delivery evidence) vetoes Cancel. The veto composes
every durable outstanding-work fact available in v1 (F2 #87 included);
only truthfully superseded or positively accounted work permits Cancel
(issue #510): an ordinary attributable bootstrap-establishment failure, a
terminal or refused PREPARE dispatch, a positively accounted
prepared-context transition failure, an exact receipt-backed terminal
Reviewer failure, and a claimed send/Review/PREPARE turn whose exact
receipt carries the ``interrupted_turn`` terminal evidence under the
settled current-episode stop or Resume lineage are positively accounted
work, not vetoes. The narrow publication-effect veto (issue #511)
composes alongside them: an unresolved PR-creation effect — an uncertain
create or a confirmed-but-unreconciled creation — vetoes Cancel on its
own, while a block that positively accounts a non-creation does not.

The one settlement exemption (issue #299): a positively settled
interruption is cessation evidence for exactly the Executions the current
blocking episode interrupted. Each Interrupt intent carries the durable
``task_block_id`` of the blocking composition that registered it, so the
exemption keys on the settled intent bound to the Task's current unresolved
blocking composition and its interrupted session bindings — a settled
intent from an earlier episode (a different or NULL block linkage) is
historical evidence that never covers later, independently unaccounted
work. When Owner Cancel is authorized, those accounted Executions finalize
with truthful terminal ``CANCELLED`` accounting in the same decision
transaction, atomically with the gate resolution and the archival; a
rejected finalization must positively prove a terminal re-read or the
cancellation fails closed and rolls back. Cancel never depends on a fresh
Cline status observation, never sends an Interrupt, and never deletes the
external session.

The command's ordering is load-bearing (issue #228 §4):

- **Before any irreversible mutation**, the available authoritative
  canonical-PR facts are established: a fresh B7 reconciliation outside any
  database transaction classifies the canonical pull request. A PR already
  authoritatively confirmed merged at the point of decision never becomes
  an Owner ``CANCELLED`` claim — it takes E10a's existing
  ``complete_confirmed_task_merge`` completion path. A read failure still
  allows cancellation with a durable unresolved PR-close obligation.
- **One shared short decision transaction** (shared by the delegating E5/E7
  gate-cancellation entrypoints): re-prove authorization, currentness,
  eligibility, and the accounted-runtime veto under the Task row lock;
  resolve the exact current pending gate ``CANCELLED`` with truthful OWNER
  provenance — the current gate of any type while ``WAITING_FOR_OWNER``,
  and the exact current exceptional blocked-Task gate while ``BLOCKED``
  (issue #278); no artificial gate is ever created and a gate-less blocked
  or queued Task archives without one;
  close the OPEN ReviewLoops as actually present; commit the guarded
  set-once terminalization commitment (which clears ``queued_at`` and the
  current-gate pointer; the Task keeps its nonterminal status until the
  finalizer's archival); and — only when the close obligation exists —
  durably record the narrowly scoped one-shot PR-close intent in the same
  transaction: this commit is the durable one-shot authorization for the
  single closure attempt, so a concurrent Cancel with the same token loses
  the Task lock and exits through the typed stale no-op before any close
  request exists.
- **After the commit, still before the final archival**, the one-shot
  closure attempt: a fresh authoritative observation; an already
  closed-unmerged PR records no-action with no write; a PR observed merged
  preserves the terminalization outcome and never rewrites history; an
  open PR at the same stable identity is closed exactly once under the
  recorded Profile's user credential (the #143 accountability machinery,
  including the single bounded definitive-401 recovery), and the observed
  outcome is recorded. Every branch records a truthful terminal outcome
  before the archival (issue #608): a positively proven non-delivery (an
  authoritative read or a pre-delivery condition prevented the request
  from being sent) records ``failed`` with its ``delivery: not_sent``
  evidence — never a retained pending obligation; a definitive rejection
  records ``failed``; an unconfirmable outcome records ``unknown`` — never
  blindly replayed. The terminal finalizer then owns the mandatory
  archival and the terminal ``task_cancelled`` event; its atomic archival
  commit settles a hypothetically still-pending intent as ``unknown``
  (delivery cannot be established) rather than fabricating a non-delivery,
  and a late result can never overwrite a settled outcome.

E10c (issue #229) adds the second trusted admission path to the same shared
composition: ``cancel_task_for_confirmed_pr_closure`` is the trusted
GitHub-observation entrypoint for a canonical PR that existing authoritative
reconciliation has durably confirmed CLOSED without merge. It takes no
caller-selected actor, cause, PR number, Profile identity, or state token,
and performs no external I/O: the evidence precondition is the durable
canonical PR state itself, proved under the Task row lock and under the
canonical PR row lock (``FOR UPDATE``) held through the terminal archival,
so a concurrent B7 reconciliation can never commit a confirmed merge
between the evidence decision and the cancellation. Unlike the Owner
command it is not gated on runtime idleness, admits every non-archived
Task status, resolves no OwnerGate (the pending gate stays untouched
history and the archival clears the current-gate pointer), and records no
PR-close intent — the external closure already happened. The terminal
event carries truthful GITHUB provenance and the archival stamps the
canonical ``pr_closed_unmerged`` terminal cause. Archived history is
immutable: an already-archived Task is the idempotent no-op whatever its
terminal outcome, and a raced confirmed merge refuses fail-closed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from uuid import UUID

from openorc.adapters.github import (
    GitHubAppClient,
    GitHubAuthenticationRejectedError,
    GitHubAuthorizationRejectedError,
    GitHubOutcomeUncertainError,
    GitHubProfileUserAccessToken,
    GitHubPullRequestCloseOperation,
    GitHubPullRequestCloseResult,
    GitHubRateLimitedError,
    GitHubRepositoryObservation,
    GitHubRequestRejectedError,
)
from openorc.domain.blocks import TaskBlock
from openorc.domain.connections import WorkflowRole
from openorc.domain.detached_turns import (
    SETTLEMENT_INTERRUPTED_TURN,
    SETTLEMENT_OBSERVED_FAILURE,
    SETTLEMENT_OUTCOME_LABEL_KEY,
    TaskDetachedTurnReceipt,
    TaskDetachedTurnReceiptStatus,
)
from openorc.domain.events import WorkflowEventActor
from openorc.domain.executions import FINAL_EXECUTION_STATUSES, Execution, ExecutionStatus
from openorc.domain.gates import OwnerGate, OwnerGateStatus, OwnerGateType
from openorc.domain.intents import (
    TaskInterruptIntent,
    TaskInterruptIntentStatus,
    TaskPullRequestCloseIntent,
    TaskPullRequestCloseIntentStatus,
    TaskResumeIntentStatus,
)
from openorc.domain.operational_failures import (
    FailureEffectEvidence,
    OriginalAttemptKind,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.pull_requests import TaskPullRequest, TaskPullRequestState
from openorc.domain.reviews import (
    ReviewIteration,
    ReviewLoop,
    ReviewLoopPurpose,
    ReviewLoopStatus,
)
from openorc.domain.runtime_requests import RuntimeRequestStatus
from openorc.domain.send_claims import TaskRuntimeSendClaimKind, TaskRuntimeSendClaimStatus
from openorc.domain.tasks import (
    Task,
    TaskPlanningBootstrapEvidence,
    TaskPlanningBootstrapStage,
    TaskStatus,
    TaskTerminalizationOrigin,
)
from openorc.observability import annotate_span, application_span
from openorc.persistence import blocks as block_records
from openorc.persistence import executions as execution_records
from openorc.persistence import gates as gate_records
from openorc.persistence import intents as intent_records
from openorc.persistence import operational_failures as failure_records
from openorc.persistence import reviews as review_records
from openorc.persistence import runtime_requests as runtime_request_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import sessions as session_records
from openorc.persistence import tasks as task_records
from openorc.persistence.detached_turns import (
    get_latest_session_initialization_receipt,
    get_task_detached_turn_receipt,
    list_outstanding_session_initialization_receipts,
    list_task_detached_turn_receipts_for_original_attempt,
)
from openorc.persistence.ownership import get_workspace
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import get_task_pull_request_for_task
from openorc.services import event_coordination
from openorc.services.errors import (
    ApplicationError,
    ConflictError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.github_installation_route import (
    ResolvedRepositoryInstallationRoute,
    resolve_system_repository_installation_route,
)
from openorc.services.github_owner_write_authorization import (
    resolve_owner_write_credential,
    resolve_owner_write_credential_after_rejection,
    translate_owner_write_failure,
)
from openorc.services.github_user_authorization import ProfileUserAccessTokenResolver
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.pull_request_publication import (
    PUBLICATION_EFFECT_CONTEXT_KEY,
    PublicationCreationOutcome,
)
from openorc.services.task_merge_lifecycle import complete_confirmed_task_merge
from openorc.services.task_pull_request_reconciliation import reconcile_task_pull_request
from openorc.services.task_subject_guards import (
    require_canonical_task_pull_request_for_update,
    require_current_owner_gate,
    require_current_task,
    require_owner_gate_unresolved_block_subject,
)
from openorc.services.task_terminal_finalization import (
    TerminalFinalizationSubmission,
    arrange_task_terminal_finalization,
)
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_task

__all__ = [
    "TaskCancellationComposition",
    "TaskCancellationOutcome",
    "TaskCancellationOutcomeKind",
    "TaskPrClosureOutcome",
    "TaskPrClosureOutcomeKind",
    "cancel_task",
    "cancel_task_composition",
    "cancel_task_for_confirmed_pr_closure",
    "cancellation_durably_offered",
]


def cancellation_durably_offered(transaction_pool: DatabasePool, *, task: Task) -> bool:
    """Whether the durable facts positively support offering ``cancel_task`` (#376).

    The authorized read surface's backend-generated action projection reuses
    the authoritative Cancel eligibility predicates — the status rule and the
    accounted-runtime veto — exactly as the command boundary applies them,
    evaluated inside the caller's own transaction and never persisted, never
    an external call, and never a second policy engine. An unsettled current
    Interrupt vetoes the offer through the same accounted-runtime predicate
    that vetoes the command (#342). The command still revalidates everything
    freshly at execution; offering is neither permission nor a promise.
    """
    try:
        _require_cancel_eligible_status(task)
        _require_runtime_work_accounted(transaction_pool, task=task)
    except ConflictError:
        return False
    return True


_SERVICE_TRACER_SCOPE = "openorc.services.task_cancellation"
_CANCEL_SPAN_NAME = "task_cancellation.cancel_task"
_COMPOSITION_SPAN_NAME = "task_cancellation.cancel_task_composition"
_PR_CLOSURE_SPAN_NAME = "task_cancellation.cancel_task_for_confirmed_pr_closure"

# The external engineering system of record as the cancellation's provenance
# (issue #229): GitHub is the authority that established the closure; no
# GitHub user identity is investigated or attributed.
_GITHUB_ACTOR: Final = event_coordination.WorkflowActorContext(WorkflowEventActor.GITHUB, None)

# Cancel is inapplicable while autonomous progression is authorized: the
# Owner uses the Abort control first (issue #228).
_AUTONOMOUS_INELIGIBLE_STATUSES: frozenset[TaskStatus] = frozenset(
    {
        TaskStatus.PLANNING,
        TaskStatus.IMPLEMENTING,
        TaskStatus.REVIEWING,
    }
)

# The Execution statuses whose runtime work is still outstanding.
_OPEN_EXECUTION_STATUSES: frozenset[ExecutionStatus] = frozenset(
    {
        ExecutionStatus.QUEUED,
        ExecutionStatus.RUNNING,
        ExecutionStatus.PAUSED,
        ExecutionStatus.PAUSED_FOR_APPROVAL,
    }
)

# The exceptional blocked-Task gate kinds (issues #258, #286) whose exact
# current gate the shared Owner cancellation resolves on a BLOCKED Task
# (issue #278). Any other current gate kind on a blocked Task is an unsafe
# gate fact and is rejected instead of resolved or silently dropped. The
# F8a Level 3 blocking-case types cost_limit and owner_abort (issue #286)
# join the vocabulary; Cancel remains the one universal decision, and the
# F8c decision menus (issue #288) complete the other actions for them.
# The legacy github_state_mismatch type stays resolvable by Cancel since
# F8e (issue #290) even though the Level 3 catalog never newly selects it.
_EXCEPTIONAL_BLOCKED_GATE_TYPES: frozenset[OwnerGateType] = frozenset(
    {
        OwnerGateType.BLOCK_RESOLUTION,
        OwnerGateType.GITHUB_ISSUE_CHANGE,
        OwnerGateType.GITHUB_STATE_MISMATCH,
        OwnerGateType.COST_LIMIT,
        OwnerGateType.OWNER_ABORT,
    }
)


class _CloseObligation(StrEnum):
    """The canonical-PR closure obligation established before cancellation.

    ``none`` — no canonical pull request, or one authoritatively observed
    closed-unmerged before the decision. ``close`` — observed open/unmerged
    at the same stable identity, so the close intent is recorded atomically
    with the archival. ``unresolved`` — the authoritative observation
    failed, so the obligation is recorded conservatively pending.
    """

    NONE = "none"
    CLOSE = "close"
    UNRESOLVED = "unresolved"


class TaskCancellationOutcomeKind(StrEnum):
    """The classified outcome of one unified Cancel command.

    ``cancelled`` committed the exact-Task terminalization (with its gate
    resolution, loop closures, and close obligation as applicable) — the
    mandatory terminal finalization then carries the bounded optional
    cleanup and the archival, and the authorized CANCELLED outcome is not
    reported as committed until that archival commits; ``completed`` routed
    to E10a's shared completion because the canonical PR was already
    authoritatively confirmed merged at the point of decision.
    """

    CANCELLED = "cancelled"
    COMPLETED = "completed"


@dataclass(frozen=True, slots=True)
class TaskCancellationOutcome:
    """The typed result of one unified Cancel command."""

    kind: TaskCancellationOutcomeKind
    task: Task
    owner_gate: OwnerGate | None
    closed_loops: tuple[ReviewLoop, ...]
    pull_request: TaskPullRequest | None
    close_intent: TaskPullRequestCloseIntent | None


@dataclass(frozen=True, slots=True)
class TaskCancellationComposition:
    """The typed result of the shared database-only cancellation composition."""

    task: Task
    owner_gate: OwnerGate | None
    closed_loops: tuple[ReviewLoop, ...]


class TaskPrClosureOutcomeKind(StrEnum):
    """The classified outcome of one trusted PR-closure cancellation.

    ``cancelled`` committed the exact-Task terminalization with its
    GITHUB-provenance decision; the terminal finalizer archives it with the
    canonical ``pr_closed_unmerged`` terminal cause. ``already_terminal``
    is the idempotent no-op for an already-committed or already-archived
    Task — whatever its terminal outcome, terminal history is immutable and
    nothing is rewritten.
    """

    CANCELLED = "cancelled"
    ALREADY_TERMINAL = "already_terminal"


@dataclass(frozen=True, slots=True)
class TaskPrClosureOutcome:
    """The typed result of one trusted PR-closure cancellation."""

    kind: TaskPrClosureOutcomeKind
    task: Task
    pull_request: TaskPullRequest | None
    closed_loops: tuple[ReviewLoop, ...]


@dataclass(frozen=True, slots=True)
class _CancelComposition:
    """The internal result of one composed cancellation, close intent included."""

    task: Task
    owner_gate: OwnerGate | None
    closed_loops: tuple[ReviewLoop, ...]
    close_intent: TaskPullRequestCloseIntent | None
    # Whether this invocation applied the terminalization commitment: False
    # only for the trusted GitHub-observation path's idempotent
    # already-committed/already-archived no-ops.
    applied: bool = True
    # The canonical PR evidence the trusted path proved under its row lock
    # (the Owner paths carry their own pre/post-decision observations).
    pull_request: TaskPullRequest | None = None


def _require_uuid_command(value: object, name: str) -> None:
    """Reject a malformed UUID command argument before any state is touched."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


class _ConfirmedMergeAtDecision(Exception):
    """Internal signal: the canonical PR is durably confirmed merged under
    the final Task lock.

    Raised by the shared composition BEFORE any cancellation mutation when
    the durable canonical ``TaskPullRequest`` re-read under the Task row
    lock carries a confirmed merge — B7 reconciliation can persist one
    between the pre-decision observation and the decision transaction
    without rotating the Task ``state_token``. The caller rolls the
    read-only transaction back and routes to E10a's existing completion
    service instead of recording an Owner ``CANCELLED`` claim over a merged
    PR.
    """


def _is_confirmed_merged(pull_request: TaskPullRequest) -> bool:
    """Whether the durable record authoritatively carries a confirmed merge."""
    return pull_request.state is TaskPullRequestState.CLOSED and pull_request.merged_at is not None


def _is_confirmed_closed_unmerged(pull_request: TaskPullRequest) -> bool:
    """Whether the durable record authoritatively carries a closed-unmerged PR."""
    return pull_request.state is TaskPullRequestState.CLOSED and pull_request.merged_at is None


def _require_cancel_eligible_status(task: Task) -> None:
    """Refuse the statuses where Cancel is inapplicable by workflow authority."""
    if task.status in _AUTONOMOUS_INELIGIBLE_STATUSES:
        raise ConflictError(
            "cancel is inapplicable while autonomous progression is authorized; "
            "the owner abort control applies first"
        )


def _require_runtime_work_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    exempt_send_claim_id: UUID | None = None,
) -> tuple[Execution, ...]:
    """Veto cancellation while any durable runtime work fact is outstanding.

    The authoritative durable outstanding-work facts available in v1: an
    Interrupt intent that is not positively settled (unsettled, definitively
    failed — the interrupted work continues unaccounted — or unknown), an
    open Execution, a pending RuntimeRequest, an F2 runtime-send claim still
    conservatively claimed on its current subject, an unsettled planning
    bootstrap, and a reserved unfinalized ReviewIteration still addressing
    the Task's current subject. ``BLOCKED`` status, an Interrupt
    acknowledgement, absence from the current-interaction display, and
    missing evidence are never proof of quiescence: every family is
    accounted from its own durable settlement/outcome facts, and only
    truthfully superseded or positively accounted work permits Cancel.

    The one settlement exemption (issue #299): a positively settled
    interruption is cessation evidence for exactly the Executions the
    current blocking episode interrupted. The episode identity is the
    intent's durable TaskBlock linkage — only a settled intent bound to the
    Task's current unresolved blocking composition covers the Execution
    anchored in the same interrupted session binding; a settled intent from
    an earlier episode (a different or NULL block linkage) is historical
    evidence and never covers later, independently unaccounted work, and a
    session with no current-episode settlement keeps vetoing. The partial
    unique index guarantees at most one unresolved block per Task; any
    other shape exempts nothing (fail closed).

    The positive-accounting extensions (issue #510): the same current-block
    linkage covers the non-Execution claimed subjects the settled stop
    episode interrupted — a claimed send dispatch or PREPARE turn whose
    exact receipt settled with the ``interrupted_turn`` terminal evidence
    for a session with the settled current-episode intent, a Resume-lineage
    subject (#292/#509), an ordinary attributable bootstrap-establishment
    failure, a terminal or refused PREPARE dispatch, and a positively
    accounted prepared-context transition failure. Exact receipts and
    congruent current escalation are required everywhere; missing,
    contradicted, uncertain, or foreign evidence keeps the veto. The
    narrow publication-effect veto (issue #511) is independent of these
    families: a current block whose recovery context records an unresolved
    PR-creation effect — an uncertain create or a confirmed-but-unreconciled
    creation — vetoes Cancel on its own, while a block that positively
    accounts a non-creation does not.

    The optional ``exempt_send_claim_id`` (issue #575) is the controlled
    abandonment's surgical exemption: exactly one claim the abandonment
    command owns — the single claimed ``planning_revise_dispatch`` send
    claim whose correlated receipt the eligibility predicate positively
    proved claimed with no acknowledged admission and no staged evidence.
    Only that one claim is exempted from the send-claim veto; every other
    outstanding-work family applies unchanged. No ordinary Cancel caller
    supplies it.

    Returns the accounted open Executions — the interrupted attempts the
    Owner Cancel is authorized to finalize terminal ``CANCELLED`` in the
    same decision transaction. Empty for every fully-accounted Task.
    """
    pull_request = get_task_pull_request_for_task(transaction_pool, task_id=task.id)
    intents = intent_records.list_task_interrupt_intents(transaction_pool, task_id=task.id)
    for intent in intents:
        if intent.status is not TaskInterruptIntentStatus.SETTLED:
            raise ConflictError(
                "the task's activity interruption is not settled; the owner abort "
                "settlement or reconciliation must account for it first"
            )
    if intent_records.list_open_task_resume_intents(transaction_pool, task_id=task.id):
        # The F8g session-resume guard (issue #292): a non-terminal record
        # means a Resume effect is potentially pending (authorized) or
        # potentially active/uncertain (dispatched) — the earlier settled
        # Abort is not cessation evidence while that effect stands.
        raise ConflictError(
            "the task carries a non-terminal session-resume record; the resume "
            "effect is potentially pending or active and the cancellation is unsafe"
        )
    open_executions = [
        execution
        for execution in execution_records.list_task_executions(transaction_pool, task_id=task.id)
        if execution.status in _OPEN_EXECUTION_STATUSES
    ]
    accounted: list[Execution] = []
    if open_executions:
        current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
        # The partial unique index admits at most one unresolved block per
        # Task; any other shape is an unexpected durable-state violation and
        # exempts nothing. The #299 Execution exemption and the #510
        # positive-accounting lineage checks all key on this exact
        # composition, which the #510 accounting helpers re-derive from
        # durable state inside the same transaction.
        current_block = current_blocks[0] if len(current_blocks) == 1 else None
        episode_sessions = (
            {
                intent.task_agent_session_id
                for intent in intents
                if intent.status is TaskInterruptIntentStatus.SETTLED
                and intent.task_block_id == current_block.id
            }
            if current_block is not None
            else set()
        )
        if current_block is not None:
            # The F8g escalation lineage (issue #292): a Level 2 escalation
            # block whose failure episode roots at a session-resume record
            # inherits the record's OWN episode — the settled interruption
            # the Owner's Resume was continuing. A positively non-delivered
            # resume left that interrupted work truthfully unaccounted; the
            # Owner cancelling from the diagnostic block finalizes it through
            # this lineage. Non-terminal records are vetoed above; every
            # other shape exempts nothing (fail closed).
            episode_sessions |= _resume_episode_lineage_sessions(
                transaction_pool,
                task=task,
                current_block=current_block,
                intents=intents,
            )
        for execution in open_executions:
            if current_block is not None and (
                # The #537 lineage origin: the current block's own
                # unexpected-turn-interruption evidence names exactly this
                # retained Execution — the positively correlated
                # interruption without any Owner Interrupt intent.
                _unexpected_interruption_block_accounts_execution(
                    transaction_pool,
                    task=task,
                    current_block=current_block,
                    execution=execution,
                )
            ):
                accounted.append(execution)
                continue
            if current_block is None or execution.producer_session_id not in episode_sessions:
                raise ConflictError(
                    "the task has an open execution; its runtime work is unaccounted"
                )
            accounted.append(execution)
    for request in runtime_request_records.list_task_runtime_requests(
        transaction_pool, task_id=task.id
    ):
        if request.status is RuntimeRequestStatus.PENDING:
            raise ConflictError(
                "the task has a pending runtime request; a runtime turn is unaccounted"
            )
    _require_send_claims_accounted(
        transaction_pool,
        task=task,
        pull_request=pull_request,
        intents=intents,
        exempt_claim_id=exempt_send_claim_id,
    )
    _require_bootstrap_accounted(transaction_pool, task=task, intents=intents)
    _require_review_dispatches_accounted(
        transaction_pool, task=task, pull_request=pull_request, intents=intents
    )
    # The narrow publication-effect veto (issue #511): the
    # settled-composition publication failure blocks carry the publication
    # primitive's own phase evidence, and an unresolved consequential GitHub
    # creation effect vetoes Cancel independent of the runtime-work families
    # above.
    _require_publication_effect_accounted(transaction_pool, task=task)
    return tuple(accounted)


def _require_publication_effect_accounted(transaction_pool: DatabasePool, *, task: Task) -> None:
    """Veto cancellation while a publication effect is unresolved (issue #511).

    The settled-composition publication failures' diagnostic blocks carry
    the publication primitive's phase evidence in their exact recovery
    context. A current block whose context records an uncertain creation or
    a confirmed-but-unreconciled creation is an unresolved consequential
    external effect: the Owner cancellation stays vetoed until that effect
    is accounted. A block that positively accounts a non-creation (a known
    refusal strictly before any create) imposes no publication veto, and
    any other block shape is not this family's evidence. All independent
    cancellation guards are unaffected.
    """
    for block in block_records.list_current_task_blocks(transaction_pool, task_id=task.id):
        outcome = block.context.get(PUBLICATION_EFFECT_CONTEXT_KEY)
        if outcome in (
            PublicationCreationOutcome.UNCERTAIN.value,
            PublicationCreationOutcome.KNOWN.value,
        ):
            raise ConflictError(
                "the canonical pull request publication effect is unresolved; "
                "the owner cancellation is unsafe until the effect is accounted"
            )


def _send_claim_subject_superseded(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    claim: send_claim_records.TaskRuntimeSendClaim,
    pull_request: TaskPullRequest | None,
) -> bool:
    """Whether a claimed send's exact subject truthfully moved on.

    The per-kind subject-currency semantics the F2 projection and the F4
    triage verification encode: an initial PLAN dispatch has no superseded
    form (a published plan revision settles the claim, so a claimed claim
    is outstanding); a planning REVISE dispatch is superseded when its
    routed iteration no longer addresses the Task's current plan revision
    or a later-numbered iteration addressing the same revision exists; a
    PR_COMPOSE dispatch settles at the composition finalize before
    publication, so an existing canonical PR record proves its outcome
    completed. A missing or unprovable subject is never superseded.
    """
    if claim.kind is TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH:
        return False
    if claim.kind is TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH:
        return pull_request is not None
    if claim.review_iteration_id is None or task.current_plan_revision_id is None:
        return False
    iteration = review_records.get_review_iteration(
        transaction_pool, review_iteration_id=claim.review_iteration_id
    )
    if (
        iteration is None
        or iteration.task_id != task.id
        or iteration.workspace_id != task.workspace_id
    ):
        return False
    if iteration.plan_revision_id != task.current_plan_revision_id:
        return True
    for later in review_records.list_review_loop_iterations(
        transaction_pool, review_loop_id=iteration.review_loop_id
    ):
        if (
            later.iteration_number > iteration.iteration_number
            and later.plan_revision_id == iteration.plan_revision_id
        ):
            return True
    return False


def _require_send_claims_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    pull_request: TaskPullRequest | None,
    intents: Sequence[TaskInterruptIntent],
    exempt_claim_id: UUID | None = None,
) -> None:
    """Veto while an F2 send claim is conservatively claimed on its subject.

    A ``claimed`` claim is the committed pre-send identity whose formal
    result is still outstanding; ``settled``, ``known_nondelivery``, and
    ``known_failed`` (issue #502) are the positively accounted terminal
    forms. A claimed claim whose exact subject truthfully moved on is
    superseded history and never vetoes; a claim whose exact turn a settled
    current-episode stop positively interrupted is accounted work (issue
    #510); anything else cannot be safely accounted for. The optional
    ``exempt_claim_id`` is the issue #575 controlled abandonment's surgical
    exemption for the single claim it owns — every other claimed claim
    vetoes unchanged.
    """
    for claim in send_claim_records.list_task_runtime_send_claims(
        transaction_pool, task_id=task.id
    ):
        if claim.status is not TaskRuntimeSendClaimStatus.CLAIMED:
            continue
        if exempt_claim_id is not None and claim.id == exempt_claim_id:
            continue
        if _send_claim_subject_superseded(
            transaction_pool, task=task, claim=claim, pull_request=pull_request
        ):
            continue
        if _send_claim_stop_lineage_accounted(
            transaction_pool, task=task, claim=claim, intents=intents
        ):
            continue
        raise ConflictError(
            "the task has an unsettled runtime send claim; its dispatch result "
            "is outstanding and the cancellation is unsafe"
        )


def _settled_current_episode_intent_for_session(
    intents: Sequence[TaskInterruptIntent],
    *,
    session_id: UUID,
    current_block: TaskBlock,
) -> bool:
    """Whether the exact session's settled Interrupt intent covers the current
    blocking composition — the #299 episode linkage, session-exact."""
    return any(
        intent.status is TaskInterruptIntentStatus.SETTLED
        and intent.task_agent_session_id == session_id
        and intent.task_block_id == current_block.id
        for intent in intents
    )


def _interrupted_turn_receipts_for_original_attempt(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: UUID,
    operation: PendingTaskRuntimeInteractionOperation,
) -> list[TaskDetachedTurnReceipt]:
    """The exact attempt's operation-congruent detached-turn receipts.

    The receipts rooted at one durable attempt identity, filtered to the
    addressed operation family — a foreign operation rooted at the same
    identity is never congruent evidence for this subject.
    """
    return [
        receipt
        for receipt in list_task_detached_turn_receipts_for_original_attempt(
            transaction_pool,
            workspace_id=task.workspace_id,
            task_id=task.id,
            original_attempt_kind=original_attempt_kind,
            original_attempt_id=original_attempt_id,
        )
        if receipt.operation is operation
    ]


def _settled_interrupted_turn_receipt_exists(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: UUID,
    operation: PendingTaskRuntimeInteractionOperation,
) -> TaskDetachedTurnReceipt | None:
    """The subject's exact receipt settled with the ``interrupted_turn``
    terminal evidence, if one exists.

    The turn's own positive interrupted terminal evidence (#342/#509) —
    silence, normal completion, and acknowledgement are never interruption
    evidence, and an unsettled (claimed/admitted) or differently settled
    receipt never accounts anything.
    """
    for receipt in _interrupted_turn_receipts_for_original_attempt(
        transaction_pool,
        task=task,
        original_attempt_kind=original_attempt_kind,
        original_attempt_id=original_attempt_id,
        operation=operation,
    ):
        if receipt.status is not TaskDetachedTurnReceiptStatus.SETTLED:
            continue
        if receipt.outcome.get(SETTLEMENT_OUTCOME_LABEL_KEY) == SETTLEMENT_INTERRUPTED_TURN:
            return receipt
    return None


# The #537 unexpected-turn-interruption blocking episode's context control
# token: the positively established ungoverned interruption of one admitted
# detached turn whose original logical attempt the settlement retained.
_UNEXPECTED_INTERRUPTION_CONTROL: Final[str] = "unexpected_turn_interruption"


def _unexpected_interruption_block_evidence(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    current_block: TaskBlock,
) -> TaskDetachedTurnReceipt | None:
    """The #537 block's positively evidenced settled interruption receipt.

    The current blocking episode's own ``unexpected_turn_interruption``
    evidence (issue #537): the context names the exact settled detached-turn
    receipt whose terminal ``interrupted_turn`` outcome positively proves
    the ungoverned interruption, plus the exact interrupted session
    bindings. Only a coherent, Task-scoped, settled receipt with the exact
    interrupted-turn evidence qualifies; any other shape is not this
    episode's evidence and accounts nothing.
    """
    context = current_block.context
    if not isinstance(context, Mapping):
        return None
    if context.get("control") != _UNEXPECTED_INTERRUPTION_CONTROL:
        return None
    receipt_id_value = context.get("interrupted_turn_receipt_id")
    session_ids_value = context.get("task_agent_session_ids")
    if not isinstance(receipt_id_value, str) or not isinstance(session_ids_value, list):
        return None
    try:
        receipt_id = UUID(receipt_id_value)
        session_ids = {UUID(item) for item in session_ids_value if isinstance(item, str)}
    except ValueError:
        return None
    receipt = get_task_detached_turn_receipt(transaction_pool, receipt_id=receipt_id)
    if (
        receipt is None
        or receipt.task_id != task.id
        or receipt.workspace_id != task.workspace_id
        or receipt.status is not TaskDetachedTurnReceiptStatus.SETTLED
        or receipt.outcome.get(SETTLEMENT_OUTCOME_LABEL_KEY) != SETTLEMENT_INTERRUPTED_TURN
        or receipt.task_agent_session_id not in session_ids
    ):
        return None
    return receipt


def _interruption_receipt_subject_facts(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    receipt: TaskDetachedTurnReceipt,
) -> tuple[str, str, str, str] | None:
    """The receipt's original-operation facts: (operation family, attempt
    kind, attempt id, expected formal family).

    A direct receipt names them itself. A ``session_resume`` receipt roots
    at the resume record instead — the referenced intent's immutable
    original routing is the congruence source (issue #537). Any other shape
    is not congruent subject evidence.
    """
    if receipt.operation is PendingTaskRuntimeInteractionOperation.SESSION_RESUME:
        record = intent_records.get_task_resume_intent(
            transaction_pool, task_resume_intent_id=receipt.original_attempt_id
        )
        if record is None or record.task_id != task.id or record.workspace_id != task.workspace_id:
            return None
        routing = record.routing
        operation = routing.get("operation")
        attempt_kind = routing.get("subject_kind")
        attempt_id = routing.get("subject_id")
        family = routing.get("expected_response_family")
        if not (
            isinstance(operation, str)
            and operation.strip()
            and isinstance(attempt_kind, str)
            and attempt_kind.strip()
            and isinstance(attempt_id, str)
            and attempt_id.strip()
            and isinstance(family, str)
            and family.strip()
        ):
            return None
        return operation, attempt_kind, attempt_id, family
    return (
        receipt.operation.value,
        receipt.original_attempt_kind.value,
        str(receipt.original_attempt_id),
        receipt.expected_formal_family,
    )


def _unexpected_interruption_block_accounts_subject(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    current_block: TaskBlock,
    operation_family: PendingTaskRuntimeInteractionOperation,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: UUID,
    session_id: UUID,
) -> bool:
    """Whether the #537 episode positively accounts one exact subject.

    The #537 lineage origin (issue #537): the current block's
    unexpected-turn-interruption evidence is congruent three ways — the
    settled ``interrupted_turn`` receipt's original-operation facts (for a
    session-resume receipt, the referenced intent's immutable routing) must
    match the block context, and the context must name exactly this
    subject's operation family, durable attempt kind and identity, and
    session binding. Every other shape keeps the subject's veto.
    """
    receipt = _unexpected_interruption_block_evidence(
        transaction_pool, task=task, current_block=current_block
    )
    if receipt is None or receipt.task_agent_session_id != session_id:
        return False
    facts = _interruption_receipt_subject_facts(transaction_pool, task=task, receipt=receipt)
    if facts is None:
        return False
    context = current_block.context
    return (
        context.get("operation_family") == facts[0]
        and context.get("original_attempt_kind") == facts[1]
        and context.get("original_attempt_id") == facts[2]
        and context.get("expected_formal_family") == facts[3]
        and facts[0] == operation_family.value
        and facts[1] == original_attempt_kind.value
        and facts[2] == str(original_attempt_id)
    )


def _unexpected_interruption_block_accounts_execution(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    current_block: TaskBlock,
    execution: Execution,
) -> bool:
    """Whether the #537 episode positively accounts one retained Execution.

    The Execution-subject form of the #537 lineage origin: the referenced
    receipt's congruent original-operation facts name exactly this
    Execution's durable identity — either execution family, the EXECUTION
    attempt kind, and the Execution's exact Producer session — and the
    block context carries exactly those facts. Any other shape keeps the
    open-Execution veto.
    """
    receipt = _unexpected_interruption_block_evidence(
        transaction_pool, task=task, current_block=current_block
    )
    if receipt is None or receipt.task_agent_session_id != execution.producer_session_id:
        return False
    facts = _interruption_receipt_subject_facts(transaction_pool, task=task, receipt=receipt)
    if facts is None:
        return False
    context = current_block.context
    return (
        facts[1] == OriginalAttemptKind.EXECUTION.value
        and facts[2] == str(execution.id)
        and facts[0]
        in (
            PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION.value,
            PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION.value,
        )
        and context.get("operation_family") == facts[0]
        and context.get("original_attempt_kind") == facts[1]
        and context.get("original_attempt_id") == facts[2]
        and context.get("expected_formal_family") == facts[3]
    )


def _send_claim_stop_lineage_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    claim: send_claim_records.TaskRuntimeSendClaim,
    intents: Sequence[TaskInterruptIntent],
) -> bool:
    """Whether a claimed send's turn was positively interrupted by a settled
    stop or Resume episode (issue #510).

    Two positive shapes account the claimed claim: a terminal session-resume
    record whose immutable routing names EXACTLY this claim (the #292/#509
    lineage, with its own settled original-episode intent), or the claim's
    exact receipt settled with the ``interrupted_turn`` terminal evidence
    for a session whose settled Interrupt intent is bound to the Task's
    current unresolved blocking composition — the #299 episode linkage,
    session-exact. One session's cessation never covers other work, a
    missing or unsettled receipt never accounts anything, and a family with
    no supported positively settled stop path invents none here.
    """
    if _resume_lineage_subject_accounted(
        transaction_pool,
        task=task,
        subject_kind="runtime_send_claim",
        subject_id=str(claim.id),
    ):
        return True
    current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
    if (
        len(current_blocks) == 1
        and isinstance(current_blocks[0].context, Mapping)
        and current_blocks[0].context.get("control") == _UNEXPECTED_INTERRUPTION_CONTROL
        and _unexpected_interruption_block_accounts_subject(
            transaction_pool,
            task=task,
            current_block=current_blocks[0],
            operation_family=PendingTaskRuntimeInteractionOperation(claim.kind.value),
            original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
            original_attempt_id=claim.id,
            session_id=claim.task_agent_session_id,
        )
    ):
        # The #537 lineage origin: the current block's own unexpected-
        # interruption evidence names exactly this claimed dispatch.
        return True
    if len(current_blocks) != 1:
        return False
    current_block = current_blocks[0]
    receipt = _settled_interrupted_turn_receipt_exists(
        transaction_pool,
        task=task,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        original_attempt_id=claim.id,
        operation=PendingTaskRuntimeInteractionOperation(claim.kind.value),
    )
    if receipt is None:
        return False
    return _settled_current_episode_intent_for_session(
        intents, session_id=receipt.task_agent_session_id, current_block=current_block
    )


def _require_bootstrap_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    intents: Sequence[TaskInterruptIntent],
) -> None:
    """Veto while the claimed planning bootstrap interaction is unsettled.

    The bootstrap's own stage/settlement evidence is its accounting fact: a
    settled ``ready_for_planning`` stage or a published plan revision
    resolves the interaction; an outstanding PREPARE control or an
    unsettled prepared-stage transition on a Task with no published plan
    revision is conservatively outstanding work.

    The one initialization-accounting form (issue #496): a stranded claimed
    bootstrap whose session-initialization effects are all positively
    accounted — the claimed bootstrap still at its pristine stage, both
    roles carrying a terminal initialization receipt, no
    initialization receipt of the Task is still outstanding, and the
    bootstrap-claim-rooted failure episode is terminally escalated to the
    Task's exact current blocking composition (the sole current unresolved
    TaskBlock with its pending exceptional gate bound to it) with coherent
    identity evidence — is positively accounted work, so the existing Owner
    Cancel path resolves it. That maintenance contract is preserved
    unchanged.

    The ordinary positive-accounting forms (issue #510), all fail-closed on
    missing, contradicted, uncertain, or foreign evidence: an ordinary
    attributable definitive establishment failure at the pristine stage
    (positive evidence for both roles and any allocations/admissions — a
    successfully settled initialization receipt is positive accounting
    evidence, and a role with no initialization receipt was positively
    never dispatched because the establishment claim commits its receipt
    strictly before any external effect); a terminal or refused PREPARE
    dispatch receipt at ``prepare_dispatched``; a positively accounted
    prepared-context transition failure at ``prepared`` (the successful
    PREPARE settlement is the stage marker; the transition failure reports
    under its own family); and a PREPARE turn positively interrupted by a
    settled current-episode stop or Resume lineage. Uncertain
    reconstruction or incarnation effects keep the veto.
    """
    evidence = task_records.get_task_planning_bootstrap_evidence(transaction_pool, task_id=task.id)
    if evidence is None:
        return
    if evidence.stage is TaskPlanningBootstrapStage.READY_FOR_PLANNING:
        return
    if task.current_plan_revision_id is not None:
        return
    if _stranded_initialization_accounted(transaction_pool, task=task, evidence=evidence):
        return
    if _ordinary_initialization_failure_accounted(transaction_pool, task=task, evidence=evidence):
        return
    if _prepare_dispatch_failure_accounted(transaction_pool, task=task, evidence=evidence):
        return
    if _prepare_transition_failure_accounted(transaction_pool, task=task, evidence=evidence):
        return
    if _bootstrap_stop_lineage_accounted(
        transaction_pool, task=task, evidence=evidence, intents=intents
    ):
        return
    raise ConflictError(
        "the task's planning bootstrap is unsettled; the planning establishment "
        "is outstanding and the cancellation is unsafe"
    )


def _bootstrap_claim_escalation_block(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    claim_token: UUID,
    family: PendingTaskRuntimeInteractionOperation,
) -> TaskBlock | None:
    """The congruent escalated blocking composition for a bootstrap-claim
    failure episode in the named family, or ``None``.

    The shared escalation-congruence shape (issues #496, #510): the episode
    rooted at exactly this bootstrap claim, terminally escalated to a block
    in this Task's scope that IS the Task's sole current unresolved
    TaskBlock, with the Task's current pending exceptional OwnerGate bound
    to exactly that block, and the escalated block's context coherently
    identifying that episode, family, and claim identity. Missing, foreign,
    or mismatched evidence returns ``None`` (fail closed); the caller
    classifies the context's effect evidence.
    """
    episode = failure_records.get_operational_failure_episode_by_original_attempt(
        transaction_pool,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=claim_token,
    )
    if (
        episode is None
        or episode.workspace_id != task.workspace_id
        or episode.task_id != task.id
        or episode.operation_family is not family
        or episode.escalated_task_block_id is None
    ):
        return None
    escalated_block = block_records.get_task_block(
        transaction_pool, task_block_id=episode.escalated_task_block_id
    )
    if (
        escalated_block is None
        or escalated_block.workspace_id != task.workspace_id
        or escalated_block.task_id != task.id
    ):
        return None
    current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
    if len(current_blocks) != 1 or current_blocks[0].id != escalated_block.id:
        return None
    if task.current_owner_gate_id is None:
        return None
    current_gate = gate_records.get_owner_gate(
        transaction_pool, owner_gate_id=task.current_owner_gate_id
    )
    if (
        current_gate is None
        or current_gate.workspace_id != task.workspace_id
        or current_gate.task_id != task.id
        or current_gate.status is not OwnerGateStatus.PENDING
        or current_gate.task_block_id != escalated_block.id
    ):
        return None
    context = escalated_block.context
    if (
        context.get("failure_episode_id") != str(episode.id)
        or context.get("operation_family") != family.value
        or context.get("original_attempt_kind")
        != OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM.value
        or context.get("original_attempt_id") != str(claim_token)
    ):
        return None
    return escalated_block


def _ordinary_initialization_failure_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    evidence: TaskPlanningBootstrapEvidence,
) -> bool:
    """Whether an ordinary bootstrap-establishment failure is positively
    accounted (issue #510).

    The ordinary Owner-Cancel complement of the #496 maintenance exception,
    at the same pristine stage: the bootstrap-claim failure episode in the
    bootstrap's own family is terminally escalated to the Task's exact
    current blocking composition with coherent identity evidence, no
    initialization receipt of the Task is still outstanding, and every
    role's establishment effect is positively terminal. The actual
    admitted-binding shape governs: both role bindings are admitted before
    the bootstrap claim, so a binding normally exists for every role; its
    establishment effect is positively terminal when its latest
    initialization receipt is settled (a successful settlement is positive
    accounting evidence that never advances the workflow by itself) or
    refused (the proven pre-effect refusal recorded when observation
    registration or admission fails before the turn runs). A role with no
    initialization receipt was never dispatched to the receipt boundary —
    the establishment dispatch records its receipt after the external
    allocation and strictly before any admission, so a definitive pre-receipt
    failure (the allocation boundary) or a never-reached role leaves none —
    accounted by the escalated episode's positive attribution, never by
    receipt absence alone: under the conservatively unclassified effect
    evidence the accounting additionally requires at least one role carrying
    a REFUSED initialization receipt — the positively attributable
    registration/admission refusal of the actual failing operation. A
    successfully settled receipt accounts only its own role and can never
    establish another role's unaccounted allocation outcome; a missing,
    foreign, or outstanding receipt keeps the veto.
    """
    if evidence.stage is not None:
        return False
    escalated_block = _bootstrap_claim_escalation_block(
        transaction_pool,
        task=task,
        claim_token=evidence.claim_token,
        family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
    )
    if escalated_block is None:
        return False
    effect_evidence = escalated_block.context.get("effect_evidence")
    if effect_evidence not in (
        FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED.value,
        FailureEffectEvidence.KNOWN_FAILED.value,
        FailureEffectEvidence.EFFECT_UNCLASSIFIED.value,
    ):
        return False
    if list_outstanding_session_initialization_receipts(transaction_pool, task_id=task.id):
        return False
    refused_receipt_seen = False
    for role in (WorkflowRole.PRODUCER, WorkflowRole.REVIEWER):
        binding = session_records.get_task_agent_session(
            transaction_pool, task_id=task.id, role=role
        )
        if binding is None:
            # No admission exists for the role at all: no establishment
            # claim, receipt, or allocation exists to account.
            continue
        receipt = get_latest_session_initialization_receipt(
            transaction_pool, task_agent_session_id=binding.id
        )
        if receipt is None:
            # The role was never dispatched to the receipt boundary: the
            # establishment dispatch records its receipt after the external
            # allocation and strictly before any admission, so a definitive
            # pre-receipt failure or a never-reached role leaves none. The
            # escalated episode's attribution — never the receipt absence
            # alone — accounts it; the unclassified-effect gate below keeps
            # the uncertain shapes vetoed.
            continue
        if receipt.workspace_id != task.workspace_id or receipt.task_id != task.id:
            return False
        if receipt.status not in (
            TaskDetachedTurnReceiptStatus.SETTLED,
            TaskDetachedTurnReceiptStatus.REFUSED,
        ):
            return False
        if receipt.status is TaskDetachedTurnReceiptStatus.REFUSED:
            refused_receipt_seen = True
    if effect_evidence == FailureEffectEvidence.EFFECT_UNCLASSIFIED.value:
        # The coordinator classifies registration/allocation-refusal error
        # classes conservatively; the positively attributable registration/
        # admission refusal of the actual failing operation — the durable
        # REFUSED receipt — is the positive accounting fact (issue #510). A
        # successfully settled or otherwise terminal receipt accounts only
        # its own role and can never establish another role's unaccounted
        # allocation outcome, so uncertain effects keep the veto without it.
        return refused_receipt_seen
    return True


def _prepare_dispatch_failure_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    evidence: TaskPlanningBootstrapEvidence,
) -> bool:
    """Whether the dispatched PREPARE control's failure is positively
    accounted (issue #510).

    A ``prepare_dispatched`` bootstrap whose exact current-subject PREPARE
    receipt — rooted at the same bootstrap claim, in the PREPARE family —
    is terminal (settled with a positively observed terminal outcome, or
    refused with proven pre-effect non-delivery), and whose bootstrap-claim
    failure episode is terminally escalated to the Task's exact current
    blocking composition with congruent identities and a positive effect
    class, is positively accounted work. Claimed/admitted receipts,
    uncertain evidence, foreign subjects, and mismatched escalation keep
    the veto.
    """
    if evidence.stage is not TaskPlanningBootstrapStage.PREPARE_DISPATCHED:
        return False
    escalated_block = _bootstrap_claim_escalation_block(
        transaction_pool,
        task=task,
        claim_token=evidence.claim_token,
        family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
    )
    if escalated_block is None:
        return False
    effect_evidence = escalated_block.context.get("effect_evidence")
    if effect_evidence not in (
        FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED.value,
        FailureEffectEvidence.KNOWN_FAILED.value,
        FailureEffectEvidence.EFFECT_UNCLASSIFIED.value,
    ):
        return False
    receipts = _interrupted_turn_receipts_for_original_attempt(
        transaction_pool,
        task=task,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=evidence.claim_token,
        operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
    )
    if effect_evidence == FailureEffectEvidence.EFFECT_UNCLASSIFIED.value:
        # The coordinator's bootstrap evidence classification recognizes only
        # selected runtime exception classes as positive pre-effect proof; a
        # registration/admission refusal can therefore escalate conservatively
        # unclassified despite the durable fact. The exact receipt-backed
        # refusal is the positive pre-effect accounting (issue #510) — never
        # the classification alone.
        return any(receipt.status is TaskDetachedTurnReceiptStatus.REFUSED for receipt in receipts)
    return any(
        receipt.status is TaskDetachedTurnReceiptStatus.REFUSED
        or (
            receipt.status is TaskDetachedTurnReceiptStatus.SETTLED
            and receipt.outcome.get(SETTLEMENT_OUTCOME_LABEL_KEY)
            in (SETTLEMENT_OBSERVED_FAILURE, SETTLEMENT_INTERRUPTED_TURN)
        )
        for receipt in receipts
    )


def _prepare_transition_failure_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    evidence: TaskPlanningBootstrapEvidence,
) -> bool:
    """Whether the prepared-context transition's failure is positively
    accounted (issue #510).

    A ``prepared`` bootstrap carries the successful PREPARE settlement as
    its stage marker; the transition continuation reports its failures
    under the bootstrap claim's own TRANSITION family. The positive
    accounting shape is that claim-rooted transition-family failure episode
    terminally escalated to the Task's exact current blocking composition
    with congruent identities and a positive effect class. Uncertain
    reconstruction or incarnation effects, and any other family or shape,
    keep the veto.
    """
    if evidence.stage is not TaskPlanningBootstrapStage.PREPARED:
        return False
    escalated_block = _bootstrap_claim_escalation_block(
        transaction_pool,
        task=task,
        claim_token=evidence.claim_token,
        family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION,
    )
    if escalated_block is None:
        return False
    return escalated_block.context.get("effect_evidence") in (
        FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED.value,
        FailureEffectEvidence.KNOWN_FAILED.value,
    )


def _bootstrap_stop_lineage_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    evidence: TaskPlanningBootstrapEvidence,
    intents: Sequence[TaskInterruptIntent],
) -> bool:
    """Whether the bootstrap's outstanding PREPARE turn was positively
    interrupted by a settled stop or Resume episode (issue #510).

    A governed Owner or cost stop settles its Interrupt intents and quietly
    settles the interrupted turn with the exact ``interrupted_turn``
    evidence, leaving the bootstrap's stage and claim untouched; that
    session-exact settled lineage accounts the claimed turn the same way it
    accounts the Executions it interrupted (#299). A terminal session-resume
    record whose routing names exactly this bootstrap claim is the #292/#509
    lineage form. A missing or unsettled receipt, a session without the
    current-episode settlement, and every other shape keep the veto.
    """
    if _resume_lineage_subject_accounted(
        transaction_pool,
        task=task,
        subject_kind="planning_bootstrap_claim",
        subject_id=str(evidence.claim_token),
    ):
        return True
    current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
    if len(current_blocks) == 1:
        interruption_receipt = _unexpected_interruption_block_evidence(
            transaction_pool, task=task, current_block=current_blocks[0]
        )
        if interruption_receipt is not None and _unexpected_interruption_block_accounts_subject(
            transaction_pool,
            task=task,
            current_block=current_blocks[0],
            operation_family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=evidence.claim_token,
            session_id=interruption_receipt.task_agent_session_id,
        ):
            # The #537 lineage origin: the current block's own unexpected-
            # interruption evidence names exactly this bootstrap claim.
            return True
    if len(current_blocks) != 1:
        return False
    receipt = _settled_interrupted_turn_receipt_exists(
        transaction_pool,
        task=task,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=evidence.claim_token,
        operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
    )
    if receipt is None:
        return False
    return _settled_current_episode_intent_for_session(
        intents, session_id=receipt.task_agent_session_id, current_block=current_blocks[0]
    )


def _stranded_initialization_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    evidence: TaskPlanningBootstrapEvidence,
) -> bool:
    """Whether the claimed bootstrap's initialization effects are accounted (#496).

    The positive accounting facts, all required: no initialization receipt of
    the Task is still outstanding (every one settled or refused — a claimed
    or admitted receipt is conservatively outstanding runtime work); BOTH
    roles' initialization effects are positively terminal, each role's
    binding carrying an initialization receipt of the exact Task scope
    settled or refused (a missing binding or receipt is unaccounted, never
    silently absorbed); the failure episode rooted at exactly this bootstrap
    claim, in the bootstrap claim's own Level 2 family, is terminally
    escalated to a TaskBlock in this Task's scope; that escalated block is
    the Task's exact current blocking composition — the sole current
    unresolved TaskBlock with the Task's current pending exceptional
    OwnerGate bound to exactly that block; and the escalated block's context
    coherently identifies that episode, family, claim identity, and effect
    evidence — the same escalation-context shape the review-dispatch
    accounting reads. The pristine bootstrap stage is part of the shape: a
    bootstrap that dispatched its PREPARE control (or settled any later
    stage) carries a different outstanding effect this exemption never
    covers. Missing, foreign, or mismatched evidence is unsettled (fail
    closed).
    """
    if evidence.stage is not None:
        return False
    if list_outstanding_session_initialization_receipts(transaction_pool, task_id=task.id):
        return False
    for role in (WorkflowRole.PRODUCER, WorkflowRole.REVIEWER):
        binding = session_records.get_task_agent_session(
            transaction_pool, task_id=task.id, role=role
        )
        if (
            binding is None
            or binding.task_id != task.id
            or binding.workspace_id != task.workspace_id
        ):
            return False
        receipt = get_latest_session_initialization_receipt(
            transaction_pool, task_agent_session_id=binding.id
        )
        if (
            receipt is None
            or receipt.workspace_id != task.workspace_id
            or receipt.task_id != task.id
            or receipt.status
            not in (TaskDetachedTurnReceiptStatus.SETTLED, TaskDetachedTurnReceiptStatus.REFUSED)
        ):
            return False
    episode = failure_records.get_operational_failure_episode_by_original_attempt(
        transaction_pool,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=evidence.claim_token,
    )
    if (
        episode is None
        or episode.workspace_id != task.workspace_id
        or episode.task_id != task.id
        or episode.operation_family
        is not PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE
        or episode.escalated_task_block_id is None
    ):
        return False
    escalated_block = block_records.get_task_block(
        transaction_pool, task_block_id=episode.escalated_task_block_id
    )
    if (
        escalated_block is None
        or escalated_block.workspace_id != task.workspace_id
        or escalated_block.task_id != task.id
    ):
        return False
    current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
    if len(current_blocks) != 1 or current_blocks[0].id != escalated_block.id:
        return False
    if task.current_owner_gate_id is None:
        return False
    current_gate = gate_records.get_owner_gate(
        transaction_pool, owner_gate_id=task.current_owner_gate_id
    )
    if (
        current_gate is None
        or current_gate.workspace_id != task.workspace_id
        or current_gate.task_id != task.id
        or current_gate.status is not OwnerGateStatus.PENDING
        or current_gate.task_block_id != escalated_block.id
    ):
        return False
    context = escalated_block.context
    return (
        context.get("failure_episode_id") == str(episode.id)
        and context.get("operation_family")
        == PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE.value
        and context.get("original_attempt_kind")
        == OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM.value
        and context.get("original_attempt_id") == str(evidence.claim_token)
        and context.get("effect_evidence") == FailureEffectEvidence.KNOWN_FAILED.value
    )


def _review_iteration_addresses_current_subject(
    task: Task,
    *,
    loop: ReviewLoop,
    iteration: ReviewIteration,
    pull_request: TaskPullRequest | None,
) -> bool:
    """Whether the iteration still addresses the Task's current subject."""
    if loop.purpose is ReviewLoopPurpose.PLANNING:
        return (
            iteration.plan_revision_id is not None
            and iteration.plan_revision_id == task.current_plan_revision_id
        )
    return (
        pull_request is not None
        and iteration.task_pull_request_id == pull_request.id
        and iteration.reviewed_head_sha == pull_request.head_sha
    )


def _reviewer_review_receipts(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    iteration: ReviewIteration,
) -> list[TaskDetachedTurnReceipt]:
    """The iteration's exact REVIEW detached-turn receipts (issue #510)."""
    return _interrupted_turn_receipts_for_original_attempt(
        transaction_pool,
        task=task,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=iteration.id,
        operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
    )


def _review_iteration_positively_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    iteration: ReviewIteration,
) -> bool:
    """Whether the iteration's runtime work is positively accounted.

    Escalation alone never settles a Reviewer interaction: F4 escalates
    positively proven pre-effect failures and uncertain-effect failures
    alike. The positive accounting facts are an operational-failure
    episode rooted at exactly this iteration, terminally escalated to
    exactly the Task's current gate's bound TaskBlock, whose escalated
    block context carries coherent identities, plus — keyed on the exact
    durable evidence, never the failure classification alone (issue
    #510) — the positive pre-effect non-delivery evidence
    (``pre_effect_not_applied``) with congruent escalation, the exact
    receipt-backed terminal accounting for the positively observed
    post-effect terminal failure (``known_failed``: the iteration's REVIEW
    receipt settled with an observed failure or the exact
    ``interrupted_turn`` evidence), or the proven pre-effect admission
    refusal (the receipt's ``refused`` status is positive proof even where
    the coordinator's classification stayed conservatively unclassified).
    Missing, uncertain without a receipt-backed terminal fact, or
    mismatched evidence is unsettled; a verdict is never fabricated from
    classification alone.
    """
    episode = failure_records.get_operational_failure_episode_by_original_attempt(
        transaction_pool,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=iteration.id,
    )
    if (
        episode is None
        or episode.workspace_id != task.workspace_id
        or episode.task_id != task.id
        or episode.operation_family is not PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
        or episode.escalated_task_block_id is None
    ):
        return False
    escalated_block = block_records.get_task_block(
        transaction_pool, task_block_id=episode.escalated_task_block_id
    )
    if (
        escalated_block is None
        or escalated_block.workspace_id != task.workspace_id
        or escalated_block.task_id != task.id
    ):
        return False
    context = escalated_block.context
    if (
        context.get("failure_episode_id") != str(episode.id)
        or context.get("operation_family")
        != PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW.value
        or context.get("original_attempt_kind") != OriginalAttemptKind.REVIEW_ITERATION.value
        or context.get("original_attempt_id") != str(iteration.id)
    ):
        return False
    if task.current_owner_gate_id is None:
        return False
    gate = gate_records.get_owner_gate(transaction_pool, owner_gate_id=task.current_owner_gate_id)
    if not (
        gate is not None
        and gate.workspace_id == task.workspace_id
        and gate.task_id == task.id
        and gate.task_block_id == episode.escalated_task_block_id
    ):
        return False
    effect_evidence = context.get("effect_evidence")
    if effect_evidence == FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED.value:
        # The positive pre-effect proof is the accounting fact itself.
        return True
    receipts = _reviewer_review_receipts(transaction_pool, task=task, iteration=iteration)
    if effect_evidence == FailureEffectEvidence.KNOWN_FAILED.value:
        # The positively observed post-effect terminal failure: only the
        # exact receipt-backed terminal accounting settles it.
        return any(
            receipt.status is TaskDetachedTurnReceiptStatus.SETTLED
            and receipt.outcome.get(SETTLEMENT_OUTCOME_LABEL_KEY)
            in (SETTLEMENT_OBSERVED_FAILURE, SETTLEMENT_INTERRUPTED_TURN)
            for receipt in receipts
        )
    if effect_evidence == FailureEffectEvidence.EFFECT_UNCLASSIFIED.value:
        # A proven pre-effect admission refusal never ran: the refused
        # receipt is positive accounting even where the coordinator's
        # classification stayed conservatively unclassified.
        return any(receipt.status is TaskDetachedTurnReceiptStatus.REFUSED for receipt in receipts)
    return False


def _require_review_dispatches_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    pull_request: TaskPullRequest | None,
    intents: Sequence[TaskInterruptIntent],
) -> None:
    """Veto while a reserved unfinalized ReviewIteration is current work.

    The latest-numbered unfinalized iteration of an OPEN loop is the
    E3a/E9a reserved attempt whose REVIEW send already happened or whose
    formal result is still outstanding; a newer attempt supersedes it and
    a subject that moved on is history. Only positively accounted work —
    the congruent escalation shapes (see
    :func:`_review_iteration_positively_accounted`), the Resume lineage,
    or the settled current-episode stop lineage that positively
    interrupted the exact REVIEW turn (issue #510) — permits Cancel.
    """
    for loop in review_records.list_task_review_loops(
        transaction_pool, task_id=task.id, status=ReviewLoopStatus.OPEN
    ):
        iterations = review_records.list_review_loop_iterations(
            transaction_pool, review_loop_id=loop.id
        )
        unfinalized = [iteration for iteration in iterations if iteration.outcome is None]
        if not unfinalized:
            continue
        latest = max(unfinalized, key=lambda iteration: iteration.iteration_number)
        latest_overall = max(iterations, key=lambda iteration: iteration.iteration_number)
        if latest_overall.id != latest.id:
            # A newer attempt — finalized or not — superseded this one.
            continue
        if not _review_iteration_addresses_current_subject(
            task, loop=loop, iteration=latest, pull_request=pull_request
        ):
            continue
        if _review_iteration_positively_accounted(transaction_pool, task=task, iteration=latest):
            continue
        if _review_iteration_resume_lineage_accounted(
            transaction_pool, task=task, iteration=latest
        ):
            continue
        if _review_iteration_stop_lineage_accounted(
            transaction_pool, task=task, iteration=latest, intents=intents
        ):
            continue
        raise ConflictError(
            "the task has an outstanding reviewer review dispatch; its formal "
            "result is unaccounted and the cancellation is unsafe"
        )


def _review_iteration_stop_lineage_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    iteration: ReviewIteration,
    intents: Sequence[TaskInterruptIntent],
) -> bool:
    """Whether the iteration's REVIEW turn was positively interrupted by a
    settled stop or Resume episode (issue #510).

    A governed Owner or cost stop settles its Interrupt intents and quietly
    settles the interrupted turn with the exact ``interrupted_turn``
    evidence, leaving the reserved iteration unfinalized; that session-exact
    settled lineage accounts the claimed review turn the same way it
    accounts the Executions it interrupted (#299). A terminal session-resume
    record whose routing names exactly this iteration is the #292/#509
    lineage form. A missing or unsettled receipt, a session without the
    current-episode settlement, and every other shape keep the veto — one
    session's cessation never covers other work.
    """
    if _resume_lineage_subject_accounted(
        transaction_pool,
        task=task,
        subject_kind="review_iteration",
        subject_id=str(iteration.id),
    ):
        return True
    current_blocks = block_records.list_current_task_blocks(transaction_pool, task_id=task.id)
    if len(current_blocks) == 1:
        interruption_receipt = _unexpected_interruption_block_evidence(
            transaction_pool, task=task, current_block=current_blocks[0]
        )
        if interruption_receipt is not None and _unexpected_interruption_block_accounts_subject(
            transaction_pool,
            task=task,
            current_block=current_blocks[0],
            operation_family=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
            original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
            original_attempt_id=iteration.id,
            session_id=interruption_receipt.task_agent_session_id,
        ):
            # The #537 lineage origin: the current block's own unexpected-
            # interruption evidence names exactly this reserved review attempt.
            return True
    if len(current_blocks) != 1:
        return False
    receipt = _settled_interrupted_turn_receipt_exists(
        transaction_pool,
        task=task,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=iteration.id,
        operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
    )
    if receipt is None:
        return False
    return _settled_current_episode_intent_for_session(
        intents, session_id=receipt.task_agent_session_id, current_block=current_blocks[0]
    )


def _resolve_close_obligation(
    observed: TaskPullRequest,
) -> _CloseObligation:
    """Classify one authoritative pre-decision PR observation."""
    if _is_confirmed_merged(observed):
        # Not reachable through this helper (the caller routes to the
        # completion path first); kept total for classification clarity.
        return _CloseObligation.NONE
    if observed.state is TaskPullRequestState.OPEN:
        return _CloseObligation.CLOSE
    return _CloseObligation.NONE


def _cancel_composition(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    close_obligation: _CloseObligation,
    profile_id: UUID | None = None,
    expected_state_token: UUID | None = None,
    owner_gate_id: UUID | None = None,
    expected_gate_type: OwnerGateType | None = None,
    preflight_pull_request_id: UUID | None = None,
    trusted_pr_closure: bool = False,
    waiting_for_owner_only: bool = False,
) -> _CancelComposition:
    """The ONE shared atomic cancellation composition (issues #228 §3, #229 §2).

    One short composed transaction serving the two trusted admission paths
    over one archival core. The Owner-authenticated command (#228) proves
    the account-operational barrier and the exact Profile-owned
    Workspace/Task scope first, the Task row lock, the currentness re-proof
    under the caller's expected token, the eligibility classification and
    the accounted-runtime veto, then — atomically — the exact current
    pending gate's ``CANCELLED`` resolution with truthful OWNER provenance:
    any-type current gate while ``WAITING_FOR_OWNER``, and the exceptional
    blocked-Task gate while ``BLOCKED`` (issue #278); no artificial gate is
    created for gate-less blocked/queue states. The trusted
    GitHub-observation path (#229) derives the
    account-operational barrier from durable Workspace ownership, locks the
    Task, and proves the durable canonical PR closed-unmerged under the PR
    row lock held through the archival — no gate resolution, no runtime
    veto, no caller-selected token.

    Both paths close every OPEN ReviewLoop as actually present, apply the
    guarded terminal ``CANCELLED`` archival (which clears ``queued_at`` and
    the current-gate pointer and releases the issue's one-current-Task
    mapping), commit exactly one terminal ``task_cancelled`` audit with the
    path's truthful actor, stamp the trusted path's canonical
    ``pr_closed_unmerged`` terminal cause, and — Owner path only, when the
    close obligation exists — the durable one-shot PR-close intent. The
    Owner path also finalizes the accounted-runtime veto's Executions —
    the interrupted attempts the current blocking episode positively
    settled — with truthful terminal ``CANCELLED`` accounting and their
    ``execution_cancelled`` audits in this same transaction (issue #299).
    Everything commits or rolls back together; a stale request mutates
    nothing.
    """
    with composed_transaction(pool) as transaction_pool:
        cancelled_gate: OwnerGate | None = None
        pull_request: TaskPullRequest | None = None
        # The narrowed Owner-command state token, bound only on the
        # Owner-authenticated admission path (the trusted path never uses
        # one).
        owner_expected_token: UUID
        if trusted_pr_closure:
            actor = _GITHUB_ACTOR
            terminal_origin = TaskTerminalizationOrigin.GITHUB_CLOSED_UNMERGED
            # The account-wide Owner-mutation barrier (#97), derived from
            # durable Workspace ownership rather than an authenticated
            # caller: the FIRST lock acquisition of this write phase.
            workspace = get_workspace(transaction_pool, workspace_id)
            if workspace is None:
                raise NotFoundError("the requested workspace is not available")
            require_account_operational(transaction_pool, profile_id=workspace.owner_profile_id)
        else:
            if profile_id is None or expected_state_token is None:
                # Narrowed by the Owner-command callers; kept explicit for
                # fail-closed safety.
                raise InvalidCommandError(
                    "the owner cancellation requires its profile and state token"
                )
            owner_expected_token = expected_state_token
            actor = event_coordination.owner_actor(profile_id)
            terminal_origin = TaskTerminalizationOrigin.OWNER_CANCELLED
            require_account_operational(transaction_pool, profile_id=profile_id)
            require_workspace_task(
                transaction_pool,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
            )
        if trusted_pr_closure:
            locked = task_records.get_task_for_update(transaction_pool, task_id)
            if locked is None or locked.workspace_id != workspace_id:
                raise NotFoundError("the requested task is not available in this workspace")
            if locked.archived_at is not None:
                # Already archived history is immutable, whatever its
                # terminal outcome: the idempotent duplicate-race no-op —
                # no second archival, loop closure, cause stamp, or event.
                return _CancelComposition(
                    task=locked,
                    owner_gate=None,
                    closed_loops=(),
                    close_intent=None,
                    applied=False,
                    pull_request=get_task_pull_request_for_task(transaction_pool, task_id=task_id),
                )
            # The trusted evidence precondition, serialized against
            # concurrent observed-snapshot reconciliation (issue #229): the
            # canonical PR row is locked FOR UPDATE and held through the
            # archival, so a B7 write phase can never commit a confirmed
            # merge between this decision and the cancellation. A raced
            # confirmed merge — or any other non-evidence durable state —
            # refuses fail-closed; the retryable read/reconciliation paths
            # re-classify and route merged facts to E10a instead.
            pull_request = require_canonical_task_pull_request_for_update(
                transaction_pool, task=locked
            )
            if not _is_confirmed_closed_unmerged(pull_request):
                raise StaleOperationError(
                    "the canonical pull request is not confirmed closed-unmerged "
                    "in durable state; the cancellation applies nothing"
                )
            working_token = locked.state_token
        else:
            locked = task_records.get_task_for_update(transaction_pool, task_id)
            if locked is None or locked.workspace_id != workspace_id:
                raise NotFoundError("the requested task is not available in this workspace")
            task = require_current_task(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                expected_state_token=owner_expected_token,
            )
            _require_cancel_eligible_status(task)
            if waiting_for_owner_only and task.status is not TaskStatus.WAITING_FOR_OWNER:
                # The delegating E5/E7 gate-cancellation seam serves the
                # gate-waiting state only (issue #278): a blocked Task with
                # an exceptional gate cancels through the unified Owner
                # command, which owns the canonical-PR preflight, the
                # confirmed-merge precedence, and the durable close
                # obligation this delegating entrypoint deliberately lacks.
                raise ConflictError(
                    "the delegating gate-cancellation entrypoint cancels only a "
                    "waiting_for_owner task; blocked tasks cancel through the "
                    "unified cancel command"
                )
            accounted_executions = _require_runtime_work_accounted(transaction_pool, task=task)
            if preflight_pull_request_id is not None:
                # The pre-decision canonical-PR facts are revalidated under
                # the Task row lock BEFORE any mutation: B7 reconciliation
                # can persist a confirmed merge between the pre-decision
                # observation and this transaction without rotating the Task
                # token, and a durable identity move is never silently
                # rebound.
                surviving = get_task_pull_request_for_task(transaction_pool, task_id=task_id)
                if (
                    surviving is None
                    or surviving.workspace_id != task.workspace_id
                    or surviving.id != preflight_pull_request_id
                ):
                    raise ConflictError(
                        "the canonical pull request record moved during cancellation; "
                        "the cancellation is stale"
                    )
                if _is_confirmed_merged(surviving):
                    # The PR was already authoritatively confirmed merged by
                    # the time the final Task lock was acquired: never an
                    # Owner CANCELLED claim — E10a's completion path applies.
                    raise _ConfirmedMergeAtDecision
            gate: OwnerGate | None = None
            if task.status is TaskStatus.WAITING_FOR_OWNER:
                gate_id = owner_gate_id if owner_gate_id is not None else task.current_owner_gate_id
                if gate_id is None:
                    raise ConflictError(
                        "the waiting task names no current owner gate to cancel through"
                    )
                gate = require_current_owner_gate(
                    transaction_pool, task=task, owner_gate_id=gate_id
                )
                if expected_gate_type is not None and gate.gate_type is not expected_gate_type:
                    # The delegating gate entrypoint's exact-type discipline:
                    # the unified command resolves the current pending gate
                    # of any type, while a gate-scoped entrypoint admits only
                    # its own.
                    raise ConflictError(
                        "only the current "
                        f"{expected_gate_type.value} gate cancels through this seam"
                    )
            elif task.status is TaskStatus.BLOCKED and task.current_owner_gate_id is not None:
                # F7-prep (issue #278): the one shared Owner Cancel path also
                # resolves the exact current exceptional gate of a BLOCKED
                # Task. The gate must be pending, current, one of the three
                # exceptional kinds, and bound to its still-unresolved
                # TaskBlock subject; missing, mismatched, superseded,
                # wrong-kind, or otherwise unsafe gate facts are rejected
                # rather than silently dropping gate authority. A gate-less
                # BLOCKED Task keeps the legacy gate-less archival (F7 owns
                # those rows' truthful migration).
                gate_id = owner_gate_id if owner_gate_id is not None else task.current_owner_gate_id
                gate = require_current_owner_gate(
                    transaction_pool, task=task, owner_gate_id=gate_id
                )
                if gate.gate_type not in _EXCEPTIONAL_BLOCKED_GATE_TYPES:
                    raise ConflictError(
                        "only the current exceptional blocked-task gate cancels through this seam"
                    )
                if expected_gate_type is not None and gate.gate_type is not expected_gate_type:
                    raise ConflictError(
                        "only the current "
                        f"{expected_gate_type.value} gate cancels through this seam"
                    )
                require_owner_gate_unresolved_block_subject(transaction_pool, task=task, gate=gate)
            if gate is not None:
                resolution = gate_records.resolve_owner_gate(
                    transaction_pool,
                    owner_gate_id=gate.id,
                    outcome=OwnerGateStatus.CANCELLED,
                    expected_task_state_token=owner_expected_token,
                )
                if resolution.outcome is gate_records.OwnerGateResolutionOutcome.RESOLVED:
                    cancelled_gate = resolution.gate
                    cancelled_task = resolution.task
                    if cancelled_gate is None or cancelled_task is None:
                        raise StaleOperationError(
                            "the owner gate resolution did not apply; the cancellation is stale"
                        )
                elif resolution.gate is None:
                    raise NotFoundError("the requested owner gate is not available for this task")
                elif resolution.outcome is gate_records.OwnerGateResolutionOutcome.NO_OP:
                    raise StaleOperationError(
                        "the owner gate has already been resolved; the cancellation is stale"
                    )
                else:
                    raise StaleOperationError(
                        "the owner gate is no longer the task's current gate; "
                        "the cancellation is stale"
                    )
                event_coordination.record_owner_gate_resolved_event(
                    transaction_pool,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    owner_gate_id=cancelled_gate.id,
                    actor=actor,
                    outcome=OwnerGateStatus.CANCELLED,
                )
                working_token = cancelled_task.state_token
            else:
                working_token = task.state_token

            # The Cancel-after-settled-Abort accounting (issue #299): the
            # veto's accounted Executions — the interrupted attempts the
            # current blocking episode positively settled — are finalized
            # terminal CANCELLED in this same decision transaction,
            # atomically with the gate resolution and the archival. Each
            # guarded conditional write applies only while the attempt still
            # carries its veto-observed open status; a rejected write is
            # never assumed to be concurrent finalization — the row is
            # re-read and its status must positively be terminal before the
            # transition is treated as a truthful no-op. Anything else fails
            # closed and rolls the whole cancellation back.
            for execution in accounted_executions:
                finalized = execution_records.update_execution_status(
                    transaction_pool,
                    execution_id=execution.id,
                    expected_status=execution.status,
                    next_status=ExecutionStatus.CANCELLED,
                )
                if finalized is None:
                    current = execution_records.get_execution(
                        transaction_pool, execution_id=execution.id
                    )
                    if current is None or current.status not in FINAL_EXECUTION_STATUSES:
                        raise ConflictError(
                            "the accounted execution's cancellation could not be "
                            "applied; the cancellation is stale"
                        )
                    continue
                event_coordination.record_execution_cancelled_event(
                    transaction_pool,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    execution_id=finalized.id,
                    actor=actor,
                )

        open_loops = review_records.list_task_review_loops(
            transaction_pool, task_id=task_id, status=ReviewLoopStatus.OPEN
        )
        closed_loops: list[ReviewLoop] = []
        for loop in open_loops:
            closed = review_records.close_review_loop(transaction_pool, review_loop_id=loop.id)
            # A ``None`` here means the loop was already closed concurrently:
            # the cancellation's desired end state already holds, so this is
            # a truthful no-op, never a retry.
            if closed is not None:
                closed_loops.append(closed)
        committed = task_records.commit_task_terminalization(
            transaction_pool,
            task_id,
            expected_state_token=working_token,
            terminal_outcome=TaskStatus.CANCELLED,
            origin=terminal_origin,
        )
        if committed is None:
            # The conditional write rejected: classify from the current
            # locked durable state. An already-committed terminalization is
            # the trusted path's idempotent duplicate-observation no-op and
            # the Owner path's raced-terminalization stale refusal; anything
            # else fails closed as a stale cancellation.
            recommitted = task_records.get_task_for_update(transaction_pool, task_id)
            if recommitted is not None and recommitted.terminalization_outcome is not None:
                if trusted_pr_closure:
                    return _CancelComposition(
                        task=recommitted,
                        owner_gate=None,
                        closed_loops=(),
                        close_intent=None,
                        applied=False,
                        pull_request=pull_request,
                    )
                raise StaleOperationError(
                    "the task's terminalization was committed concurrently; "
                    "the cancellation is stale"
                )
            raise StaleOperationError("the task could not be cancelled; the cancellation is stale")
        close_intent: TaskPullRequestCloseIntent | None = None
        if close_obligation is not _CloseObligation.NONE:
            if profile_id is None:
                # Unreachable: the close obligation exists only on the
                # Owner-authenticated path. Kept explicit for fail-closed
                # safety and type narrowing.
                raise InvalidCommandError(
                    "the close obligation requires the accountable owner profile"
                )
            surviving = get_task_pull_request_for_task(transaction_pool, task_id=task_id)
            if surviving is None or surviving.workspace_id != committed.workspace_id:
                raise ConflictError(
                    "the canonical pull request record moved during cancellation; "
                    "the cancellation is stale"
                )
            close_intent = intent_records.create_task_pull_request_close_intent(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_pull_request_id=surviving.id,
                github_pr_id=surviving.github_pr_id,
                github_pr_number=surviving.github_pr_number,
                requested_by_profile_id=profile_id,
            )
    composition = _CancelComposition(
        task=committed,
        owner_gate=cancelled_gate,
        closed_loops=tuple(closed_loops),
        close_intent=close_intent,
        pull_request=pull_request,
    )
    return composition


def cancel_task_composition(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    expected_state_token: UUID,
    owner_gate_id: UUID,
    expected_gate_type: OwnerGateType | None = None,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> TaskCancellationComposition:
    """The shared database-only cancellation composition for gate entrypoints.

    The ONE implementation of the common cancellation composition (issue
    #228 §3): the delegating E5/E7 gate-cancellation entrypoints call this
    with their caller-addressed exact current pending gate (and, when their
    contract requires it, the gate type their seam admits). The seam is
    deliberately ``WAITING_FOR_OWNER``-only — the restriction is rechecked
    under the Task row lock (issue #278): exceptional ``BLOCKED`` gates
    cancel through the unified ``cancel_task`` command, which owns the
    canonical-PR preflight, the confirmed-merge precedence, and the durable
    close obligation this delegating entrypoint deliberately lacks (it
    performs no external call and records no PR-close obligation — those
    gate states carry no canonical pull request in the v1 flow, and no
    GitHub artifact is ever touched). A newly applied terminalization
    forwards the optionally supplied finalization submission seam (issue
    #317) through the shared composition's post-commit arrangement: the
    bounded terminal finalization carries the optional cleanup and the
    mandatory archival.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _COMPOSITION_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_COMPOSITION_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        composition = _cancel_composition(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            expected_state_token=expected_state_token,
            owner_gate_id=owner_gate_id,
            close_obligation=_CloseObligation.NONE,
            expected_gate_type=expected_gate_type,
            waiting_for_owner_only=True,
        )
        if composition.applied:
            arrange_task_terminal_finalization(
                pool,
                terminal_finalization_submission,
                workspace_id=workspace_id,
                task_id=task_id,
            )
        return TaskCancellationComposition(
            task=composition.task,
            owner_gate=composition.owner_gate,
            closed_loops=composition.closed_loops,
        )


def _record_close_outcome(
    pool: DatabasePool,
    intent: TaskPullRequestCloseIntent,
    *,
    status: TaskPullRequestCloseIntentStatus,
    outcome: dict[str, object],
) -> TaskPullRequestCloseIntent:
    """Record one safe terminal outcome on the pending close obligation.

    The recording is serialized against the archival commit (issue #608):
    the owning Task row is locked first, and an already-archived Task's
    close-intent record is never rewritten — the terminal finalizer's
    archival-boundary settlement owns a still-pending outcome at that
    point, so a late branch's write is dropped instead of mutating archived
    history. On a still-current Task a raced terminal outcome is likewise
    left untouched: the durable record the flow already holds is the truth,
    and no outcome is ever manufactured.
    """
    with composed_transaction(pool) as transaction_pool:
        locked = task_records.get_task_for_update(transaction_pool, intent.task_id)
        if locked is None or locked.workspace_id != intent.workspace_id:
            return intent
        if locked.archived_at is not None:
            # Archived history is immutable: never settle, relabel, or
            # rewrite an archived attempt's close-intent record here.
            return intent
        recorded = intent_records.record_task_pull_request_close_intent_outcome(
            transaction_pool,
            task_pull_request_close_intent_id=intent.id,
            status=status,
            outcome=outcome,
        )
    return recorded if recorded is not None else intent


def _close_request_with_bounded_recovery(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    *,
    credential: GitHubProfileUserAccessToken,
    profile_id: UUID,
    route: ResolvedRepositoryInstallationRoute,
    owner_login: str,
    repository_name: str,
    pull_number: int,
) -> GitHubPullRequestCloseResult:
    """Exactly one Owner-accountable close request with bounded 401 recovery.

    The close mutation carries the accountable Profile's user credential
    (issue #143). A DEFINITIVE 401-style authentication rejection — GitHub
    did not perform the closure — performs the single bounded recovery the
    #142 lifecycle allows and retries the close EXACTLY once; the retry's
    classification propagates unchanged, so a second rejection is the known
    failure. Uncertain outcomes are never refreshed, retried, or replayed.
    """
    try:
        return github.close_pull_request(
            credential=credential,
            github_installation_id=route.github_installation_id,
            owner_login=owner_login,
            repository_name=repository_name,
            pull_number=pull_number,
        )
    except GitHubAuthenticationRejectedError:
        recovered = resolve_owner_write_credential_after_rejection(
            pool, user_token_resolver, github, profile_id=profile_id, route=route
        )
        return github.close_pull_request(
            credential=recovered,
            github_installation_id=route.github_installation_id,
            owner_login=owner_login,
            repository_name=repository_name,
            pull_number=pull_number,
        )


def _attempt_close_intent(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    *,
    workspace_id: UUID,
    task_id: UUID,
    intent: TaskPullRequestCloseIntent,
) -> tuple[TaskPullRequestCloseIntent, TaskPullRequest | None]:
    """The one bounded pre-archival closure attempt (issue #228 §4, #608).

    Runs strictly after the terminalization decision committed and strictly
    before the terminal finalization's archival, so the attempt addresses a
    still-current (terminalized-but-unarchived) Task and an archived subject
    never receives a close request. A fresh authoritative observation first:
    an already closed-unmerged PR records no-action with no write; a PR
    observed merged preserves the terminalization outcome and never
    rewrites history; an open PR at the same stable identity is closed
    exactly once under the recorded Profile's user credential (the #143
    accountability machinery, including the single bounded definitive-401
    recovery), and the observed outcome is recorded.

    Every branch records a truthful terminal outcome BEFORE the archival
    (issue #608) — no actionable pending obligation ever survives the
    archival: a positively proven non-delivery (an authoritative read or a
    pre-delivery condition prevented the close request from being sent)
    records ``failed`` with its truthful ``delivery: not_sent`` evidence; an
    unconfirmable outcome records ``unknown`` — the close request is never
    blindly replayed, and the archival-boundary settlement never
    fabricates a non-delivery for a record whose delivery cannot be
    established.
    """
    try:
        reconciliation = reconcile_task_pull_request(
            pool, github, workspace_id=workspace_id, task_id=task_id
        )
    except ApplicationError:
        # The authoritative read failed before any close request was sent:
        # the non-delivery is positively proven, so the truthful terminal
        # outcome is recorded now (issue #608) instead of retaining a
        # pending obligation for machinery that no longer exists. No
        # outcome fact about the PR itself is fabricated.
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.FAILED,
                outcome={"delivery": "not_sent", "stage": "observation"},
            ),
            None,
        )
    observed = reconciliation.pull_request
    if observed.github_pr_id != intent.github_pr_id:
        # The durable stable identity moved: this admitted close request can
        # never safely proceed against a different PR.
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.FAILED,
                outcome={"observation": "identity_changed"},
            ),
            observed,
        )
    if observed.state is TaskPullRequestState.CLOSED:
        observed_state = "merged" if observed.merged_at is not None else "closed_unmerged"
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.NO_ACTION,
                outcome={"observed_state": observed_state},
            ),
            observed,
        )
    task = task_records.get_task(pool, task_id)
    if task is None:
        raise NotFoundError("the requested task is not available in this workspace")
    try:
        route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=task.repository_id
        )
        # The recorded Profile's accountability, re-proven before credential
        # resolution (issue #143): the account-wide barrier composes first.
        require_account_operational(pool, profile_id=intent.requested_by_profile_id)
        credential = resolve_owner_write_credential(
            pool,
            user_token_resolver,
            github,
            profile_id=intent.requested_by_profile_id,
            route=route,
        )
        repository_observation = github.get_installation_repository(
            github_installation_id=route.github_installation_id,
            github_repository_id=route.repository.identity.github_repository_id,
        )
    except ApplicationError:
        # A pre-delivery condition (route, access, credential, or the
        # repository observation) prevented the close request from being
        # sent: the non-delivery is positively proven, so the truthful
        # terminal outcome is recorded now (issue #608) — the archival
        # never inherits an actionable pending obligation, and no outcome
        # fact about the PR itself is fabricated.
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.FAILED,
                outcome={"delivery": "not_sent", "stage": "pre_delivery"},
            ),
            None,
        )
    return _deliver_close_request(
        pool,
        github,
        user_token_resolver,
        workspace_id=workspace_id,
        task_id=task_id,
        intent=intent,
        credential=credential,
        route=route,
        repository_observation=repository_observation,
    )


def _deliver_close_request(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    *,
    workspace_id: UUID,
    task_id: UUID,
    intent: TaskPullRequestCloseIntent,
    credential: GitHubProfileUserAccessToken,
    route: ResolvedRepositoryInstallationRoute,
    repository_observation: GitHubRepositoryObservation,
) -> tuple[TaskPullRequestCloseIntent, TaskPullRequest | None]:
    """Deliver the one close request under the recorded Profile's credential.

    A definitive rejection records ``failed``; an uncertain outcome records
    ``unknown`` and is never replayed; a known success is confirmed through
    fresh authoritative reconciliation — never the close answer alone.
    """
    try:
        try:
            close_result = _close_request_with_bounded_recovery(
                pool,
                github,
                user_token_resolver,
                credential=credential,
                profile_id=intent.requested_by_profile_id,
                route=route,
                owner_login=repository_observation.owner_login,
                repository_name=repository_observation.name,
                pull_number=intent.github_pr_number,
            )
        except GitHubOutcomeUncertainError as error:
            raise ExternalOperationUncertainError(
                "the outcome of the canonical pull request close request is unknown"
            ) from error
        except (
            GitHubAuthenticationRejectedError,
            GitHubAuthorizationRejectedError,
            GitHubRateLimitedError,
            GitHubRequestRejectedError,
        ) as error:
            # The user-authenticated close's own classification (issue
            # #143): honest about the accountable Profile's user credential,
            # never dressed up as a routed-installation credential failure.
            raise translate_owner_write_failure(error, operation="close request") from error
    except ExternalOperationUncertainError:
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.UNKNOWN,
                outcome={"close": "uncertain"},
            ),
            None,
        )
    except ApplicationError:
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.FAILED,
                outcome={"close": "failed"},
            ),
            None,
        )
    if close_result.outcome is GitHubPullRequestCloseOperation.REJECTED:
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.FAILED,
                outcome={"close": "rejected"},
            ),
            None,
        )
    # Known success: the observed outcome is confirmed through fresh
    # authoritative reconciliation — never the close answer alone.
    try:
        confirmation = reconcile_task_pull_request(
            pool, github, workspace_id=workspace_id, task_id=task_id
        )
    except ApplicationError:
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.UNKNOWN,
                outcome={"close": "unconfirmed"},
            ),
            None,
        )
    confirmed = confirmation.pull_request
    if confirmed.state is not TaskPullRequestState.CLOSED:
        return (
            _record_close_outcome(
                pool,
                intent,
                status=TaskPullRequestCloseIntentStatus.UNKNOWN,
                outcome={"observed_state": "open"},
            ),
            confirmed,
        )
    confirmed_state = "merged" if confirmed.merged_at is not None else "closed_unmerged"
    return (
        _record_close_outcome(
            pool,
            intent,
            status=TaskPullRequestCloseIntentStatus.CLOSE_REQUESTED,
            outcome={"confirmed": True, "observed_state": confirmed_state},
        ),
        confirmed,
    )


def cancel_task(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    expected_state_token: UUID,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> TaskCancellationOutcome:
    """Cancel the Task from a current safely inactive state (issue #228).

    The ONE Owner-authorized unified Cancel command. The available
    authoritative canonical-PR facts are established BEFORE any irreversible
    mutation — a PR already authoritatively confirmed merged at the point of
    decision routes to E10a's shared completion path instead of an Owner
    ``CANCELLED`` claim, and a read failure still allows cancellation with a
    durable unresolved PR-close obligation. One shared short transaction
    then applies the whole terminalization decision atomically — the exact
    current gate's CANCELLED resolution, the accounted-runtime veto's
    Execution finalizations, the ReviewLoop closures, the exact-Task
    terminalization commitment, and the durable close obligation — and the
    one-shot closure attempt and the bounded terminal finalization handoff
    follow strictly after the commit. Stale, archived, already-terminal,
    autonomous-phase, and unaccounted-runtime requests
    mutate nothing. A newly applied terminal outcome forwards the optionally
    supplied F10 cleanup submission seam (issue #256) through the shared
    composition's / completion seam's post-commit arrangement.
    """
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    _require_uuid_command(expected_state_token, "expected_state_token")
    with application_span(_SERVICE_TRACER_SCOPE, _CANCEL_SPAN_NAME) as span:
        # Attach only after the caller-supplied identifiers proved valid: a
        # malformed command is classified without exporting its values.
        annotate_span(
            span,
            operation=_CANCEL_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        # --- Phase A: authorization, eligibility, and the available
        # authoritative canonical-PR facts, before any irreversible mutation ---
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
            _require_cancel_eligible_status(task)
            _require_runtime_work_accounted(transaction_pool, task=task)
            pull_request = get_task_pull_request_for_task(transaction_pool, task_id=task_id)
            if pull_request is not None and pull_request.workspace_id != task.workspace_id:
                raise NotFoundError(
                    "the requested pull request record is not available for this task"
                )
        close_obligation = _CloseObligation.NONE
        preflight_pull_request_id: UUID | None = None
        reconciled: TaskPullRequest | None = None
        if pull_request is not None:
            preflight_pull_request_id = pull_request.id
            # Fresh authoritative observation with no database transaction
            # open: the decision facts precede any irreversible mutation.
            try:
                reconciliation = reconcile_task_pull_request(
                    pool, github, workspace_id=workspace_id, task_id=task_id
                )
            except ApplicationError:
                close_obligation = _CloseObligation.UNRESOLVED
            else:
                reconciled = reconciliation.pull_request
                if _is_confirmed_merged(reconciled):
                    # The PR was already authoritatively confirmed merged at
                    # the point of decision: E10a's completion path, never an
                    # Owner CANCELLED claim over a merged PR.
                    completion = complete_confirmed_task_merge(
                        pool,
                        workspace_id=workspace_id,
                        task_id=task_id,
                        terminal_finalization_submission=terminal_finalization_submission,
                    )
                    return TaskCancellationOutcome(
                        kind=TaskCancellationOutcomeKind.COMPLETED,
                        task=completion.task,
                        owner_gate=None,
                        closed_loops=(),
                        pull_request=completion.pull_request,
                        close_intent=None,
                    )
                close_obligation = _resolve_close_obligation(reconciled)
        # --- Phase B: the one shared short decision transaction ---
        try:
            composition = _cancel_composition(
                pool,
                profile_id=profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
                expected_state_token=expected_state_token,
                owner_gate_id=None,
                close_obligation=close_obligation,
                preflight_pull_request_id=preflight_pull_request_id,
            )
        except _ConfirmedMergeAtDecision:
            # The durable canonical PR became confirmed merged between the
            # pre-decision observation and the final Task lock: the
            # read-only composition rolled back and E10a's completion path
            # applies instead of an Owner CANCELLED claim.
            completion = complete_confirmed_task_merge(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                terminal_finalization_submission=terminal_finalization_submission,
            )
            return TaskCancellationOutcome(
                kind=TaskCancellationOutcomeKind.COMPLETED,
                task=completion.task,
                owner_gate=None,
                closed_loops=(),
                pull_request=completion.pull_request,
                close_intent=None,
            )
        # --- Phase C: the one-shot closure attempt under the recorded
        # Profile's authorization, strictly after the decision commit and
        # strictly before the terminal finalization's archival (issue
        # #608): every branch settles a truthful terminal outcome, so no
        # actionable pending obligation ever reaches the archival. ---
        final_intent = composition.close_intent
        final_pull_request = reconciled
        if final_intent is not None:
            final_intent, observed = _attempt_close_intent(
                pool,
                github,
                user_token_resolver,
                workspace_id=workspace_id,
                task_id=task_id,
                intent=final_intent,
            )
            if observed is not None:
                final_pull_request = observed
        # --- Phase D: the bounded terminal finalization handoff, strictly
        # after the commit and the closure attempt (issue #317). The
        # finalizer owns the optional bounded cleanup and the mandatory
        # archival; a known-refused delivery falls back in-process to the
        # same authoritative archive-only finalization, so the committed
        # terminalization always reaches archival through an observed
        # delivery path. ---
        if composition.applied:
            arrange_task_terminal_finalization(
                pool,
                terminal_finalization_submission,
                workspace_id=workspace_id,
                task_id=task_id,
            )
        return TaskCancellationOutcome(
            kind=TaskCancellationOutcomeKind.CANCELLED,
            task=composition.task,
            owner_gate=composition.owner_gate,
            closed_loops=composition.closed_loops,
            pull_request=final_pull_request,
            close_intent=final_intent,
        )


def cancel_task_for_confirmed_pr_closure(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> TaskPrClosureOutcome:
    """Cancel the still-current Task whose canonical PR is confirmed closed-unmerged.

    The ONE trusted GitHub-observation cancellation entrypoint (E10c, issue
    #229). Callers must have just reconciled the canonical PR
    authoritatively (the B6 webhook/sweep paths, or E7's post-publication
    eligibility failure over the persisted canonical record); the evidence
    is never trusted from a webhook assertion — the authoritative persisted
    PR/current-Task facts are reloaded here under lock and re-proved. Takes
    no caller-selected actor, cause, PR number, Profile identity, or
    external status assertion, requires no user OAuth token, and cannot
    itself call GitHub.

    On the still-current, locked, non-archived Task — whatever its status,
    including autonomous progression and ``BLOCKED`` — one atomic
    composition through the shared E10b decision core closes every OPEN
    ReviewLoop and commits the exact-Task terminalization ``CANCELLED``
    with its GITHUB-provenance decision exactly once; the terminal
    finalizer then archives it with the canonical ``pr_closed_unmerged``
    terminal cause and the terminal ``TASK_CANCELLED`` (GITHUB) event. A
    pending OwnerGate is never resolved as if its Owner chose Cancel: the
    gate row stays untouched pending history and the archival clears the
    current-gate pointer. No PR-close intent is recorded and no close
    request is made — the external closure already happened.

    The evidence is serialized against concurrent observed-snapshot
    reconciliation: the canonical PR row is locked ``FOR UPDATE`` and held
    through the terminalization commitment, so a B7 write phase can never
    commit a confirmed merge between the evidence decision and the
    cancellation; a raced confirmed merge (or any other non-evidence
    durable state) refuses fail-closed and applies nothing. Terminal
    history is immutable — an already-committed or already-archived Task
    (``CANCELLED`` by Owner/GitHub or ``COMPLETED`` by merge) is the
    idempotent ``ALREADY_TERMINAL`` no-op, so duplicate webhook/sweep
    deliveries produce at most one terminalization, archival, and event
    set.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(task_id, "task_id")
    with application_span(_SERVICE_TRACER_SCOPE, _PR_CLOSURE_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_PR_CLOSURE_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        composition = _cancel_composition(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            close_obligation=_CloseObligation.NONE,
            trusted_pr_closure=True,
        )
        if composition.applied:
            arrange_task_terminal_finalization(
                pool,
                terminal_finalization_submission,
                workspace_id=workspace_id,
                task_id=task_id,
            )
        return TaskPrClosureOutcome(
            kind=(
                TaskPrClosureOutcomeKind.CANCELLED
                if composition.applied
                else TaskPrClosureOutcomeKind.ALREADY_TERMINAL
            ),
            task=composition.task,
            pull_request=composition.pull_request,
            closed_loops=composition.closed_loops,
        )


def _resume_episode_lineage_sessions(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    current_block: TaskBlock,
    intents: Sequence[TaskInterruptIntent],
) -> set[UUID]:
    """Resolve an escalation block's session-resume interruption lineage.

    The F8g accounting composition (issue #292): when the current blocking
    episode is the Level 2 escalation of a Resume continuation failure, its
    sanitized context roots at the durable session-resume record; a record
    that terminally recorded a positively proven pre-effect non-delivery
    (``non_delivered``, issue #292) or a positively observed post-effect
    terminal failure (``failed``, issue #343) hands the accounting the
    settled-intent sessions of the record's OWN OWNER_ABORT episode — the
    interrupted Executions the Owner's Resume was authorized to continue.
    Every other record state or context shape exempts nothing: a settled
    record's episode resolved with its workflow, and an
    interrupted/superseded resume never coexists with an escalation block
    (fail closed).
    """
    context = current_block.context
    if not isinstance(context, Mapping):
        return set()
    if context.get("original_attempt_kind") != OriginalAttemptKind.OWNER_CONTROL_INTENT.value:
        return set()
    original_id = context.get("original_attempt_id")
    if not isinstance(original_id, str) or not original_id.strip():
        return set()
    try:
        record = intent_records.get_task_resume_intent(
            transaction_pool, task_resume_intent_id=UUID(original_id)
        )
    except ValueError:
        return set()
    if record is None or record.task_id != current_block.task_id:
        return set()
    if record.status not in (
        TaskResumeIntentStatus.NON_DELIVERED,
        TaskResumeIntentStatus.FAILED,
    ):
        return set()
    settled_sessions = {
        intent.task_agent_session_id
        for intent in intents
        if intent.status is TaskInterruptIntentStatus.SETTLED
        and intent.task_block_id == record.task_block_id
    }
    if settled_sessions:
        return settled_sessions
    # The #537 lineage origin: the record's own authorization episode was an
    # unexpected-turn-interruption block — no Owner Interrupt intent exists
    # for it — so the record's own session is the positively correlated
    # interruption lineage when that block's evidence proves it (issue
    # #537).
    original_block = block_records.get_task_block(
        transaction_pool, task_block_id=record.task_block_id
    )
    if (
        original_block is None
        or original_block.task_id != current_block.task_id
        or original_block.workspace_id != current_block.workspace_id
    ):
        return set()
    original_receipt = _unexpected_interruption_block_evidence(
        transaction_pool, task=task, current_block=original_block
    )
    if (
        original_receipt is not None
        and original_receipt.task_agent_session_id == record.task_agent_session_id
    ):
        return {record.task_agent_session_id}
    return set()


def _resume_lineage_subject_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    subject_kind: str,
    subject_id: str,
) -> bool:
    """Whether a subject is accounted through its Resume lineage (F8g).

    The narrow composition the Owner Resume failure path requires: a
    terminal session-resume record whose immutable routing names EXACTLY
    this subject as its continued subject, whose failure episode is
    terminally escalated with the record's coherent effect evidence on the
    escalated block (the positive pre-effect non-delivery for a
    ``non_delivered`` record, the positively observed post-effect terminal
    failure for a ``failed`` record — issue #343), and whose ORIGINAL
    OWNER_ABORT episode is positively settled for the record's own session —
    the interrupted work the Owner's Resume was authorized to continue never
    produced an accountable result. Every other state vetoes: a dispatched
    or uncertain record is potentially active work, and any unrelated work
    keeps its own accounting.
    """
    for record in intent_records.list_task_resume_intents(transaction_pool, task_id=task.id):
        if record.workspace_id != task.workspace_id:
            continue
        routing = record.routing
        if routing.get("subject_kind") != subject_kind or routing.get("subject_id") != subject_id:
            continue
        if record.status is TaskResumeIntentStatus.NON_DELIVERED:
            expected_evidence: str = FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED.value
        elif record.status is TaskResumeIntentStatus.FAILED:
            expected_evidence = FailureEffectEvidence.KNOWN_FAILED.value
        elif record.status in (
            TaskResumeIntentStatus.INTERRUPTED,
            TaskResumeIntentStatus.SUPERSEDED,
        ):
            # The record's own turn was interrupted or superseded (issues
            # #343/#537): it is not dispositive for a later, newer failure
            # lineage of the same subject — the continued work was retained
            # and a newer record may carry the definitively accounted
            # outcome. Keep scanning newer records; the independent
            # uncertainty vetoes still cover any potentially active record.
            continue
        else:
            return False
        episode = failure_records.get_operational_failure_episode_by_original_attempt(
            transaction_pool,
            original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
            original_attempt_id=record.id,
        )
        if (
            episode is None
            or episode.workspace_id != task.workspace_id
            or episode.task_id != task.id
            or episode.escalated_task_block_id is None
        ):
            return False
        escalated_block = block_records.get_task_block(
            transaction_pool, task_block_id=episode.escalated_task_block_id
        )
        if (
            escalated_block is None
            or escalated_block.workspace_id != task.workspace_id
            or escalated_block.task_id != task.id
        ):
            return False
        context = escalated_block.context
        if (
            context.get("failure_episode_id") != str(episode.id)
            or context.get("effect_evidence") != expected_evidence
            or context.get("original_attempt_id") != str(record.id)
        ):
            return False
        intents = intent_records.list_task_interrupt_intents(transaction_pool, task_id=task.id)
        settled = any(
            intent.status is TaskInterruptIntentStatus.SETTLED
            and intent.task_block_id == record.task_block_id
            and intent.task_agent_session_id == record.task_agent_session_id
            for intent in intents
        )
        if settled:
            return True
        # The #537 lineage origin: the record's own authorization episode was
        # an unexpected-turn-interruption block — no Owner Interrupt intent
        # exists for it — so the original episode's positive evidence for the
        # record's own session accounts it instead (issue #537). A record
        # whose original episode block cannot positively prove the exact
        # session's settled interruption stays vetoed.
        original_block = block_records.get_task_block(
            transaction_pool, task_block_id=record.task_block_id
        )
        if (
            original_block is None
            or original_block.workspace_id != task.workspace_id
            or original_block.task_id != task.id
        ):
            return False
        original_receipt = _unexpected_interruption_block_evidence(
            transaction_pool, task=task, current_block=original_block
        )
        return (
            original_receipt is not None
            and original_receipt.task_agent_session_id == record.task_agent_session_id
        )
    return False


def _review_iteration_resume_lineage_accounted(
    transaction_pool: DatabasePool,
    *,
    task: Task,
    iteration: ReviewIteration,
) -> bool:
    """Whether the iteration is accounted through its Resume lineage (F8g)."""
    return _resume_lineage_subject_accounted(
        transaction_pool,
        task=task,
        subject_kind="review_iteration",
        subject_id=str(iteration.id),
    )
