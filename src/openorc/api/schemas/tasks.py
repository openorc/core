"""Wire DTOs for the Task discussion and conversation surface (issue #339).

Thin transport models only: the Owner-authorized application services own
every semantic rule (discussion admission authority, gate currentness,
receipt lifecycle, conversation identity) and these models never duplicate
service/domain validation — FastAPI parses the declared shapes and the
router delegates. No model ever carries conversation text durably: the
request message travels to the operation invocation, and the conversation
read projects the runtime-owned messages transiently.

The module also carries the Owner Task-command wire models (issue #378):
the Start command body and the command-outcome envelopes, which project the
application services' authoritative post-write snapshots — never a
re-derived current-state projection and never a command-status ledger —
the ordinary OwnerGate decision command models (issue #379): the
approve command body for the three ordinary decision gates and their
classified outcome envelopes, the Task-level Owner Abort and shared
Cancel Task command models (issue #380): the state_token-only command
bodies and their classified outcome envelopes with the committed
post-write snapshots and the separately-typed per-target dispatch facts,
and the exceptional gate action command models (issue #381): the
gate-scoped Ignore, Continue, and Resume command body and their outcome
envelopes with the committed post-write snapshots and the separately-typed
one-shot continuation delivery evidence.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, Field, StrictFloat, StrictInt, StrictStr, model_validator

from openorc.domain.detached_turns import TaskDetachedTurnReceiptStatus

__all__ = [
    "ArchivedTaskPurge",
    "GitHubTaskFactsRead",
    "GitHubTaskIssueSummaryRead",
    "GitHubTaskPullRequestHeadRefRead",
    "GitHubTaskPullRequestRead",
    "GitHubTaskUserRefRead",
    "OpenOrcTaskBlockDetailRead",
    "OpenOrcTaskBlockSummaryRead",
    "OpenOrcTaskCostRead",
    "OpenOrcTaskCurrentWorkRead",
    "OpenOrcTaskDetailBlockRead",
    "OpenOrcTaskDetailRead",
    "OpenOrcTaskExecutionRead",
    "OpenOrcTaskExecutionResultRead",
    "OpenOrcTaskGateDetailRead",
    "OpenOrcTaskGateSummaryRead",
    "OpenOrcTaskOutstandingIntentRead",
    "OpenOrcTaskOutstandingReceiptRead",
    "OpenOrcTaskPendingInteractionRead",
    "OpenOrcTaskPlanRead",
    "OpenOrcTaskReviewIterationRead",
    "OpenOrcTaskReviewLoopRead",
    "OpenOrcTaskRuntimeRequestRead",
    "OpenOrcTaskSessionRead",
    "OpenOrcTaskSummaryRead",
    "OpenOrcTaskTerminalizationDetailRead",
    "OpenOrcTaskTerminalizationRead",
    "RepositoryIssueTaskConfirmationRequiredRead",
    "RepositoryIssueTaskCreateCommand",
    "RepositoryIssueTaskCreatedRead",
    "RepositoryIssueTaskOutcomeRead",
    "TaskDependencyAcknowledgementCommand",
    "TaskCommandSnapshotRead",
    "TaskListItemRead",
    "TaskListRead",
    "TaskStartCommand",
    "TaskStartSnapshotRead",
    "TaskStartedRead",
    "DiscussionAdmissionRead",
    "DiscussionMessageCreate",
    "DiscussionStatusRead",
    "ImplementationAuthorizationApprovalRead",
    "MergeDecisionOutcomeRead",
    "MergeRejectionEvidenceRead",
    "MergeRetryAttemptRead",
    "OwnerGateActionCommand",
    "OwnerGateContinueRead",
    "OwnerGateDecisionCommand",
    "OwnerGateDecisionSnapshotRead",
    "OwnerGateIgnoreRead",
    "OwnerGateResolutionRead",
    "OwnerGateResumeRead",
    "PrAuthorizationApprovalRead",
    "PresentedApprovalGateRead",
    "ReviewerConversationMessageRead",
    "ReviewerConversationRead",
    "TaskAbortCommand",
    "TaskAbortInterruptOutcomeRead",
    "TaskAbortOutcomeRead",
    "TaskCancellationOutcomeRead",
    "TaskCancelCommand",
    "TaskCloseIntentRead",
    "TaskClosedReviewLoopRead",
    "TaskSessionTelemetryRead",
    "TaskTelemetryCountFactRead",
    "TaskTelemetrySnapshotRead",
    "TaskTelemetryTextFactRead",
    "TaskTelemetryUsageFactRead",
    "TaskTelemetryUsageRead",
]


class DiscussionMessageCreate(BaseModel):
    """One verbatim Owner message for the addressed current OwnerGate.

    Bounded to the service's own discussion message bound — the wire bound
    mirrors it so an oversized body is rejected at the boundary before any
    service effect. The message is Owner-authored conversational command
    input: transient on the wire and in the operation invocation, never
    durably stored by OpenOrc.
    """

    message: str = Field(min_length=1, max_length=20_000)


class DiscussionAdmissionRead(BaseModel):
    """The 202 acknowledgement of one authorized-and-queued discussion message.

    This is explicitly NOT delivery and carries no model reply: the receipt
    is committed and claimed, the admission operation was accepted for
    delivery, and the receipt-status projection reports the actual
    admission, refusal, or recorded exchange lifecycle.
    """

    receipt_id: UUID
    owner_gate_id: UUID
    reviewer_session_id: UUID
    task_id: UUID
    status: TaskDetachedTurnReceiptStatus
    claimed_at: datetime


class DiscussionStatusRead(BaseModel):
    """The Owner-visible lifecycle of one gate-bound discussion exchange.

    ``admission_attempted_at`` lets a ``claimed`` status distinguish an
    authorized message whose admission has not yet been attempted from one
    whose attempt is unresolved. ``outcome_label`` is the safe settlement or
    refusal label exactly as recorded (``None`` while claimed or admitted).
    """

    receipt_id: UUID
    status: TaskDetachedTurnReceiptStatus
    claimed_at: datetime
    admission_attempted_at: datetime | None
    admitted_at: datetime | None
    settled_at: datetime | None
    outcome_label: str | None


class ReviewerConversationMessageRead(BaseModel):
    """One projected conversation message (the runtime's own record shape).

    ``index`` is the zero-based conversation position; ``kind`` is the
    runtime message's own category token when present; ``text`` is its
    textual content when present. A message shaped beyond the projection
    carries ``None`` fields — honestly unknown, never guessed.
    """

    index: int
    kind: str | None
    text: str | None


class ReviewerConversationRead(BaseModel):
    """The transient projection of the Task's Reviewer session conversation.

    Read through the runtime-native transcript surface at request time; the
    runtime owns the conversation and OpenOrc records no transcript.
    """

    task_id: UUID
    reviewer_session_id: UUID
    messages: list[ReviewerConversationMessageRead]


# --- The authorized Task telemetry snapshot read (issue #424) ----------------


class TaskTelemetryUsageRead(BaseModel):
    """One runtime-reported usage reading's supported token/cost amounts.

    Each field is present exactly when the runtime observed it — ``null``
    is unknown, never zero, and a genuinely observed zero serializes as
    ``0``. These are runtime-reported observations, deliberately separate
    from the retained costs on the Task read.
    """

    input_tokens: StrictInt | StrictFloat | None
    output_tokens: StrictInt | StrictFloat | None
    cache_read_tokens: StrictInt | StrictFloat | None
    cache_write_tokens: StrictInt | StrictFloat | None
    cost_usd: StrictInt | StrictFloat | None


class TaskTelemetryTextFactRead(BaseModel):
    """One text-valued telemetry fact's explicit availability envelope."""

    availability: StrictStr
    freshness: StrictStr
    value: StrictStr | None


class TaskTelemetryCountFactRead(BaseModel):
    """One token-count telemetry fact's explicit availability envelope."""

    availability: StrictStr
    freshness: StrictStr
    value: StrictInt | None


class TaskTelemetryUsageFactRead(BaseModel):
    """One usage telemetry fact's explicit availability envelope."""

    availability: StrictStr
    freshness: StrictStr
    value: TaskTelemetryUsageRead | None


class TaskSessionTelemetryRead(BaseModel):
    """One existing Task role session's read-and-discard telemetry snapshot.

    Keyed by the internal TaskAgentSession identity with its explicit
    ``WorkflowRole`` and the binding's durable lifecycle status. Each fact
    carries its own availability/freshness envelope verbatim — absence is
    unknown, unsupported, or unavailable, never a zero, an idle state, or
    health; heartbeat freshness stays honestly unknown. No credentials,
    raw native data, prompts, or content appear here, and no session is
    ever fabricated.
    """

    task_agent_session_id: UUID
    role: StrictStr
    lifecycle_status: StrictStr
    connectivity: TaskTelemetryTextFactRead
    health: TaskTelemetryTextFactRead
    work: TaskTelemetryTextFactRead
    root_usage: TaskTelemetryUsageFactRead
    aggregate_usage: TaskTelemetryUsageFactRead
    reported_provider: TaskTelemetryTextFactRead
    reported_model: TaskTelemetryTextFactRead
    context_window_tokens: TaskTelemetryCountFactRead
    context_used_tokens: TaskTelemetryCountFactRead


class TaskTelemetrySnapshotRead(BaseModel):
    """The Task-scoped collection of read-and-discard telemetry snapshots.

    One authorized, bounded, on-demand read over the Task's own existing
    role sessions through the optional runtime-neutral telemetry reader:
    no presentation interest is registered, no second observer exists,
    nothing is recorded durably, and a session that cannot be read reports
    honestly unknown facts. Retained costs and configured provider/model
    remain on the Task read; the runtime-reported usage and provenance
    facts here are separate observations.
    """

    task_id: UUID
    sessions: list[TaskSessionTelemetryRead]


class ArchivedTaskPurge(BaseModel):
    """The settled result of one archived-Task administrative purge.

    Identifies the purged archived attempt within its Workspace. Only
    archived (terminal) attempts are purgeable — a current Task is a typed
    conflict, and normal workflow cancellation is the supported route. The
    purge is internal-state deletion only: the backing GitHub issue,
    branch, and PR are never touched.
    """

    workspace_id: UUID
    task_id: UUID


# --- The authorized Task read surface (issue #376) ---------------------------


class GitHubTaskIssueSummaryRead(BaseModel):
    """The linked GitHub issue's selected native-field summary.

    GitHub-owned facts only, native names/types/nullability preserved: the
    stable identity/number plus the presentation fields the GitHub issue
    projection has observed. An unprojected presentation field is ``null``
    — never fabricated. The full GitHub issue data remains available
    through the GitHub issue read surface.
    """

    id: StrictInt
    number: StrictInt
    title: StrictStr | None
    state: StrictStr | None
    html_url: StrictStr | None


class GitHubTaskUserRefRead(BaseModel):
    """The documented bounded PR author presentation subset."""

    id: StrictInt
    login: StrictStr


class GitHubTaskPullRequestHeadRefRead(BaseModel):
    """The documented PR head/base ref facts."""

    ref: StrictStr
    sha: StrictStr | None


class GitHubTaskPullRequestRead(BaseModel):
    """The canonical TaskPullRequest's observed native provider facts.

    The richer documented PR object the reconciliation retains: stable
    id/number, presentation facts, lifecycle instants, exact head
    association, and the head-bound mergeability observation context. A
    retained observation reports its own ``mergeable_observed_at`` and
    ``mergeable_head_sha`` — a stale result is never presented as the new
    head's observation, and unknown/not-determined readings stay ``null``.
    Conflict mergeability and the policy/check-dependent merge state stay
    distinct facts; neither is ever a can-merge boolean, and GitHub remains
    the final merge authority.
    """

    id: StrictInt
    number: StrictInt
    title: StrictStr | None
    body: StrictStr | None
    html_url: StrictStr | None
    user: GitHubTaskUserRefRead | None
    state: StrictStr
    draft: bool | None
    created_at: datetime | None
    updated_at: datetime | None
    closed_at: datetime | None
    merged_at: datetime | None
    head: GitHubTaskPullRequestHeadRefRead
    base: GitHubTaskPullRequestHeadRefRead
    mergeable: bool | None
    merge_state_status: StrictStr | None
    mergeable_observed_at: datetime | None
    mergeable_head_sha: StrictStr | None


class GitHubTaskFactsRead(BaseModel):
    """The ``github`` block of the ownership-separated Task read."""

    issue: GitHubTaskIssueSummaryRead | None
    pull_request: GitHubTaskPullRequestRead | None


class OpenOrcTaskCostRead(BaseModel):
    """The Task's derived expenditure block.

    Decimal USD values serialize as exact decimal strings. ``null`` retained
    cost is unknown (never zero); ``is_partial`` marks a known subtotal. A
    ``null`` effective threshold means spending policy is disabled, never
    zero. No live cost polling ever happens behind this projection.
    """

    retained_cost_usd: StrictStr | None
    authorized_task_budget_usd: StrictStr | None
    effective_cost_threshold_usd: StrictStr | None
    is_partial: bool


class OpenOrcTaskGateSummaryRead(BaseModel):
    """The exact current pending OwnerGate and its offered menu."""

    id: UUID
    gate_type: StrictStr
    status: StrictStr
    actions: list[StrictStr]


class OpenOrcTaskBlockSummaryRead(BaseModel):
    """The exact unresolved TaskBlock summary."""

    id: UUID
    reason: StrictStr
    created_at: datetime


class OpenOrcTaskTerminalizationRead(BaseModel):
    """The Task's terminalization commitment (summary shape)."""

    outcome: StrictStr
    origin: StrictStr
    established_at: datetime


class OpenOrcTaskSummaryRead(BaseModel):
    """The ``openorc`` block of the ownership-separated Task read.

    ``status`` is the canonical TaskStatus, lowercase, never a synthetic UI
    state. ``queue_position`` is the derived Workspace FIFO order context
    when queued (no guaranteed execution rank); ``terminal_cause`` is the
    canonical externally-established cancellation cause of an archived
    attempt, deliberately distinct from an active block. ``actions`` are
    the backend-generated Task-level command tokens;
    ``task_pull_request_id`` is the internal canonical PR identity.
    """

    id: UUID
    workspace_id: UUID
    repository_id: UUID
    status: StrictStr
    state_token: UUID
    task_pull_request_id: UUID | None
    cost: OpenOrcTaskCostRead
    current_owner_gate: OpenOrcTaskGateSummaryRead | None
    current_block: OpenOrcTaskBlockSummaryRead | None
    current_work: list[OpenOrcTaskCurrentWorkRead]
    actions: list[StrictStr]
    queued_at: datetime | None
    queue_position: int | None
    created_at: datetime
    updated_at: datetime
    archived_at: datetime | None
    terminal_cause: StrictStr | None
    terminalization: OpenOrcTaskTerminalizationRead | None


class TaskListItemRead(BaseModel):
    """The ownership-separated Task list item."""

    github: GitHubTaskFactsRead
    openorc: OpenOrcTaskSummaryRead


class TaskListRead(BaseModel):
    """The bounded Task list envelope with its opaque deterministic cursor."""

    items: list[TaskListItemRead]
    next_cursor: StrictStr | None


class OpenOrcTaskGateDetailRead(OpenOrcTaskGateSummaryRead):
    """The exact current gate's full subject binding (detail shape).

    The exact subject IDs/SHA the gate binds — the plan revision, the exact
    head SHA, the canonical TaskPullRequest, or the unresolved TaskBlock —
    plus the decision stamps.
    """

    plan_revision_id: UUID | None
    subject_head_sha: StrictStr | None
    task_pull_request_id: UUID | None
    task_block_id: UUID | None
    created_at: datetime
    decided_at: datetime | None


class OpenOrcTaskBlockDetailRead(OpenOrcTaskBlockSummaryRead):
    """The unresolved TaskBlock's typed reason-specific context.

    ``context`` is the block's own reason-specific recovery/continuation
    context — the durable canonical context object, never an arbitrary JSON
    serialization — plus the semantic resolution stamp.
    """

    context: dict[str, object]
    resolved_at: datetime | None


class OpenOrcTaskTerminalizationDetailRead(OpenOrcTaskTerminalizationRead):
    """The terminalization commitment with its cleanup evidence (#376).

    Preserves the committed-but-unarchived distinction: the set-once
    commitment is visible in list and detail alike, and the detail adds the
    optional cleanup send's claim/settlement instants.
    """

    cleanup_send_claimed_at: datetime | None
    cleanup_send_settled_at: datetime | None


class OpenOrcTaskPlanRead(BaseModel):
    """The current immutable plan-revision pointer target.

    Existence never implies Reviewer acceptance; the content is the exact
    immutable revision the pointer targets.
    """

    id: UUID
    revision_number: StrictInt
    content: StrictStr
    repository_base_sha: StrictStr
    created_at: datetime


class OpenOrcTaskSessionRead(BaseModel):
    """One Task/role session binding's authorized presentation facts.

    The role-array sessions carry the ``WorkflowRole`` values — no fixed
    producer/reviewer keys, no fictitious sessions, and the
    one-session-per-Task/role invariant. Configured provider/model are
    historical/observational facts — the effective adapter-specific
    configuration captured for that Task session at initialization,
    interpreted through the adapter-specific contract, never configured
    role-binding authority; reported fields are runtime observations. No
    raw configuration snapshot, prompt, secret, auth reference, native run
    ID, or internal control endpoint is ever exposed.
    """

    id: UUID
    role: StrictStr
    connection_id: UUID
    lifecycle_status: StrictStr
    configured_provider: StrictStr | None
    configured_model: StrictStr | None
    reported_provider: StrictStr | None
    reported_model: StrictStr | None
    reported_runtime_version: StrictStr | None
    retained_cost_usd: StrictStr | None
    cost_observed_at: datetime | None
    initialized_at: datetime | None
    ended_at: datetime | None
    created_at: datetime
    updated_at: datetime


class OpenOrcTaskExecutionResultRead(BaseModel):
    """The safe typed projection of one validated execution result."""

    status: StrictStr | None
    branch: StrictStr | None
    summary: StrictStr | None
    changes: list[object] | None
    validation: list[object] | None
    notes: StrictStr | None


class OpenOrcTaskExecutionRead(BaseModel):
    """One relevant current/unsettled Execution's projection.

    ``review_iteration_id`` is the durable one-shot remediation claim;
    there is deliberately no singular current-Execution pointer — this is a
    collection of relevant current/unsettled attempts.
    """

    id: UUID
    execution_number: StrictInt
    status: StrictStr
    producer_session_id: UUID
    review_iteration_id: UUID | None
    created_at: datetime
    updated_at: datetime
    result: OpenOrcTaskExecutionResultRead | None


class OpenOrcTaskReviewIterationRead(BaseModel):
    """One ReviewIteration's presentation facts.

    The exact subject reviewed (the plan revision, or the TaskPullRequest
    plus the exact reviewed head SHA) and, once finalized, the complete
    Reviewer result — outcome, summary, findings, decided_at. An
    unfinalized iteration carries all four ``None``.
    """

    id: UUID
    review_loop_id: UUID
    iteration_number: StrictInt
    plan_revision_id: UUID | None
    task_pull_request_id: UUID | None
    reviewed_head_sha: StrictStr | None
    outcome: StrictStr | None
    summary: StrictStr | None
    findings: list[object] | None
    decided_at: datetime | None
    created_at: datetime


class OpenOrcTaskReviewLoopRead(BaseModel):
    """One open/current ReviewLoop with its presented iterations.

    ``iteration_limit`` is the loop's durable autonomous-revision-budget
    snapshot — never a cap on total ReviewIterations: Owner-mediated
    evaluations can continue indefinitely within one open loop, so the
    always-present relevant current exact-subject iteration and the latest
    finalized outcome/findings are presented first, additional iterations
    up to the explicit bound, and ``iteration_total`` distinguishes a
    complete presentation from a bounded one. The full history is on the
    paginated history endpoint.
    """

    id: UUID
    purpose: StrictStr
    iteration_limit: StrictInt
    status: StrictStr
    created_at: datetime
    closed_at: datetime | None
    iterations: list[OpenOrcTaskReviewIterationRead]
    iteration_total: StrictInt
    iterations_bounded: bool


class OpenOrcTaskCurrentWorkRead(BaseModel):
    """One current outstanding workflow operation from the shared summary.

    The compact current-work projection (issue #605): the closed operation
    and role vocabulary values plus the nullable review-loop purpose and
    the exact review iteration number when the operation is positively
    bound to one current ReviewIteration — the Reviewer's reserved
    evaluation attempt, or the Producer planning revision / PR remediation
    addressing a finalized iteration's findings. Unknown review association
    reads null honestly and never removes an otherwise-current operation.
    Pending durable work is never proof of live activity or result.
    """

    operation: StrictStr
    role: StrictStr
    review_purpose: StrictStr | None
    review_iteration_number: StrictInt | None


class OpenOrcTaskPendingInteractionRead(BaseModel):
    """One current-operation fact from the pending-interaction projection.

    Operation, role, session, safe typed subject, and the committed start
    instant. Start means QUEUED; PLANNING can still await session
    establishment/PREPARE/PLAN. Pending durable work is never proof of live
    activity or result.
    """

    operation: StrictStr
    role: StrictStr
    task_agent_session_id: UUID | None
    subject: dict[str, object]
    started_at: datetime | None


class OpenOrcTaskOutstandingReceiptRead(BaseModel):
    """One detached-turn receipt's safe outstanding evidence.

    The claim/admission-attempt/admission/settlement/contradiction instants
    and the safe outcome label exactly as recorded — never raw staged result
    candidates, provider payloads, prompts, or transcripts.
    """

    id: UUID
    operation: StrictStr
    original_attempt_kind: StrictStr
    original_attempt_id: UUID
    status: StrictStr
    outcome: dict[str, object]
    claimed_at: datetime
    admission_attempted_at: datetime | None
    admitted_at: datetime | None
    settled_at: datetime | None
    contradicted_at: datetime | None


class OpenOrcTaskOutstandingIntentRead(BaseModel):
    """One outstanding intent record's safe evidence."""

    id: UUID
    kind: StrictStr
    status: StrictStr
    created_at: datetime
    updated_at: datetime


class OpenOrcTaskRuntimeRequestRead(BaseModel):
    """One pending RuntimeRequest's safe facts.

    This is the safe pending-request fact set only; no native approval
    action exists here.
    """

    id: UUID
    kind: StrictStr
    external_approval_id: StrictStr
    status: StrictStr
    created_at: datetime
    producer_session_id: UUID


class OpenOrcTaskDetailRead(BaseModel):
    """The ownership-separated Task detail.

    Extends the shared summary with the current typed records. History is
    separate; the detail includes current/relevant records only, bounded
    explicitly with companion totals, never silently truncated. No live
    runtime telemetry or transcript persistence exists behind this surface.
    """

    github: GitHubTaskFactsRead
    openorc: OpenOrcTaskDetailBlockRead


class OpenOrcTaskDetailBlockRead(OpenOrcTaskSummaryRead):
    """The detail extension of the ``openorc`` block."""

    canonical_feature_branch: StrictStr | None
    current_owner_gate: OpenOrcTaskGateDetailRead | None
    current_block: OpenOrcTaskBlockDetailRead | None
    current_plan: OpenOrcTaskPlanRead | None
    sessions: list[OpenOrcTaskSessionRead]
    executions: list[OpenOrcTaskExecutionRead]
    executions_total: StrictInt
    planning_bootstrap_stage: StrictStr | None
    review_loops: list[OpenOrcTaskReviewLoopRead]
    pending_runtime_interactions: list[OpenOrcTaskPendingInteractionRead]
    pending_runtime_requests: list[OpenOrcTaskRuntimeRequestRead]
    pending_runtime_requests_total: StrictInt
    outstanding_receipts: list[OpenOrcTaskOutstandingReceiptRead]
    outstanding_receipts_total: StrictInt
    outstanding_intents: list[OpenOrcTaskOutstandingIntentRead]
    outstanding_intents_total: StrictInt


class TaskHistoryPlanRevisionRead(BaseModel):
    """One immutable plan revision's historical record (#376)."""

    id: UUID
    revision_number: StrictInt
    content: StrictStr
    repository_base_sha: StrictStr
    created_at: datetime


class TaskHistoryReviewLoopRead(BaseModel):
    """One review loop's historical record (#376)."""

    id: UUID
    purpose: StrictStr
    iteration_limit: StrictInt
    status: StrictStr
    created_at: datetime
    closed_at: datetime | None


class TaskHistoryReviewIterationRead(BaseModel):
    """One review iteration's historical record (#376)."""

    id: UUID
    review_loop_id: UUID
    iteration_number: StrictInt
    plan_revision_id: UUID | None
    task_pull_request_id: UUID | None
    reviewed_head_sha: StrictStr | None
    outcome: StrictStr | None
    summary: StrictStr | None
    findings: list[object] | None
    decided_at: datetime | None
    created_at: datetime


class TaskHistoryOwnerGateRead(BaseModel):
    """One historical OwnerGate decision record (#376).

    History carries the decision record only — never an actionable menu on a
    historical gate.
    """

    id: UUID
    gate_type: StrictStr
    status: StrictStr
    plan_revision_id: UUID | None
    subject_head_sha: StrictStr | None
    task_pull_request_id: UUID | None
    task_block_id: UUID | None
    decided_at: datetime | None
    created_at: datetime


class TaskHistoryExecutionRead(BaseModel):
    """One execution attempt's historical record (#376)."""

    id: UUID
    execution_number: StrictInt
    status: StrictStr
    producer_session_id: UUID
    review_iteration_id: UUID | None
    created_at: datetime
    updated_at: datetime
    result: OpenOrcTaskExecutionResultRead | None


class TaskHistoryTaskBlockRead(BaseModel):
    """One TaskBlock's historical record with its safe context (#376)."""

    id: UUID
    reason: StrictStr
    context: dict[str, object]
    resolved_at: datetime | None
    created_at: datetime


class TaskHistoryRuntimeRequestRead(BaseModel):
    """One runtime request's historical record (#376)."""

    id: UUID
    kind: StrictStr
    external_approval_id: StrictStr
    status: StrictStr
    resolution: StrictStr | None
    closed_at: datetime | None
    created_at: datetime
    producer_session_id: UUID


class TaskHistoryInterruptIntentRead(BaseModel):
    """One interrupt intent's historical record with its safe outcome (#376)."""

    id: UUID
    status: StrictStr
    outcome: dict[str, object]
    created_at: datetime
    updated_at: datetime


class TaskHistoryResumeIntentRead(BaseModel):
    """One resume intent's historical record with its safe outcome (#376)."""

    id: UUID
    status: StrictStr
    outcome: dict[str, object]
    created_at: datetime
    updated_at: datetime


class TaskHistoryPrCloseIntentRead(BaseModel):
    """The Task's PR-close obligation record (#376)."""

    id: UUID
    status: StrictStr
    outcome: dict[str, object]
    created_at: datetime
    updated_at: datetime


class TaskHistoryReceiptRead(BaseModel):
    """One detached-turn receipt's historical record (#376)."""

    id: UUID
    operation: StrictStr
    original_attempt_kind: StrictStr
    original_attempt_id: UUID
    status: StrictStr
    outcome: dict[str, object]
    claimed_at: datetime
    admission_attempted_at: datetime | None
    admitted_at: datetime | None
    settled_at: datetime | None
    contradicted_at: datetime | None


class TaskHistorySendClaimRead(BaseModel):
    """One runtime send claim's attempt-ledger record (#376)."""

    id: UUID
    kind: StrictStr
    status: StrictStr
    outcome: dict[str, object]
    claimed_at: datetime
    settled_at: datetime | None


class TaskHistoryCollectionRead(BaseModel):
    """One bounded history collection with its opaque continuation.

    ``total`` is the collection's full durable count where the composition
    counts it, so a client distinguishes a complete page from a bounded one;
    ``next_cursor`` is the per-collection opaque continuation (``None`` when
    this page exhausted the collection). Never silently truncated.
    """

    name: StrictStr
    items: list[object]
    next_cursor: StrictStr | None
    total: StrictInt | None


class TaskHistoryRead(BaseModel):
    """The addressed Task's selected workflow history.

    Historical domain records, not reconstructed audit events: separate
    typed collections with per-collection opaque continuation and documented
    collection selection. The WorkflowEvent audit/history surface is the
    separate events resource; no event sourcing, no new history store, no
    transcript history, and no raw secrets, runtime payloads, prompts, or
    transcripts live behind this read.
    """

    task_id: UUID
    collections: list[TaskHistoryCollectionRead]


class TaskStartCommand(BaseModel):
    """One Owner Start command addressing the exact current Task state token.

    The opaque ``state_token`` is the optimistic-concurrency token the
    command's guarded ``queued`` write is conditional on: a token that no
    longer matches the current Task is the typed stale outcome, never a
    second logical start. No other command input exists — the addressed
    Task and the caller's authenticated Profile carry everything else.
    """

    state_token: UUID


class TaskCommandSnapshotRead(BaseModel):
    """The authoritative post-write Task facts of one command outcome.

    These are the committed facts exactly as the command's application
    service returned them — the snapshot the guarded write produced, not a
    current-state projection. Subsequent FIFO admission, workflow
    progression, or concurrent work can move the Task immediately after the
    command commits; the current-state retrieval is the Task-read
    resource's job, never a re-derivation behind this envelope and never a
    command-status ledger.
    """

    task_id: UUID
    workspace_id: UUID
    repository_id: UUID
    github_issue_id: StrictInt
    github_issue_number: StrictInt
    status: StrictStr
    state_token: UUID
    created_at: datetime
    updated_at: datetime


class TaskStartSnapshotRead(TaskCommandSnapshotRead):
    """The Start command's committed ``queued`` snapshot facts.

    ``queued_at`` is the original durable queue-entry timestamp; the frozen
    ``source_requirements_fingerprint`` and ``authorized_task_budget_usd``
    (an exact decimal string, ``null`` when spending policy is disabled)
    were captured atomically with the same guarded ``queued`` write.
    """

    queued_at: datetime | None
    source_requirements_fingerprint: StrictStr | None
    authorized_task_budget_usd: StrictStr | None


class TaskDependencyAcknowledgementCommand(BaseModel):
    """The typed explicit acknowledgement of one intake dependency warning.

    ``kind`` ``'outstanding'`` acknowledges the reported count of open
    blockers and requires the exact positive ``outstanding_count`` the
    previous ``confirmation_required`` outcome reported; ``kind``
    ``'unknown'`` acknowledges the explicitly unknown dependency status and
    must not carry a count. The acknowledgement is informed acceptance of
    the reported count/uncertainty for this exact intake invocation only —
    never an approval of a maintained dependency set, and never a waiver of
    any hard prerequisite.
    """

    kind: Literal["outstanding", "unknown"]
    outstanding_count: StrictInt | None = None

    @model_validator(mode="after")
    def _check_kind_count_consistency(self) -> TaskDependencyAcknowledgementCommand:
        if self.kind == "outstanding":
            if self.outstanding_count is None or self.outstanding_count <= 0:
                raise ValueError(
                    "an outstanding dependency acknowledgement must carry the "
                    "positive outstanding count"
                )
        elif self.outstanding_count is not None:
            raise ValueError("an unknown dependency acknowledgement must not carry a count")
        return self


class RepositoryIssueTaskCreateCommand(BaseModel):
    """The optional intake command body (issues #609, #610).

    ``expected_github_issue_id`` is the caller's expected stable GitHub
    issue ID of the addressed issue number (issue #610): the command proves
    the fresh provider issue matches BOTH the address and this stable
    identity before admission — the number alone can never silently rebind
    a Task or a confirmation. The typed optional dependency acknowledgement
    (issue #609) is unchanged: an initial invocation without one proceeds
    when GitHub reports zero outstanding dependencies and receives the
    ``confirmation_required`` advisory decision otherwise.
    """

    expected_github_issue_id: StrictInt | None = None
    dependencies_acknowledgement: TaskDependencyAcknowledgementCommand | None = None


class RepositoryIssueTaskCreatedRead(BaseModel):
    """The intake command's successful outcome for one addressed issue.

    ``task`` is the returned Task snapshot exactly as the intake service
    produced it — its ``status`` is the Task's actual returned status, never
    an assumed ``ready_to_plan``. ``created`` is the intake uniqueness
    evidence: ``true`` exactly for the invocation whose insert won the
    current-Task invariant, ``false`` when a concurrent duplicate converged
    onto the existing current Task. A fresh Task carries no requirements
    baseline and no budget — Owner Start, not intake, freezes them — and
    successful intake never enqueues, never begins planning.
    """

    outcome: Literal["task_created"]
    task: TaskCommandSnapshotRead
    created: bool


class RepositoryIssueTaskConfirmationRequiredRead(BaseModel):
    """The intake command's advisory ``confirmation_required`` decision (issue #609).

    A normal advisory outcome — not an error, not durable state: NO Task
    was created, no task-created fact exists, nothing was enqueued, gated,
    or blocked. ``warning`` ``'outstanding'`` carries the positively
    observed count of issues with an open state that block the addressed
    issue in ``outstanding_count``; ``'unknown'`` means the dependency
    status could not be observed and is explicitly unknown (the count is
    null, never an invented zero). ``issue_html_url`` is the authorized
    issue's native link. The caller may cancel (do nothing) or re-invoke
    the same exactly scoped command with the matching
    ``TaskDependencyAcknowledgementCommand``: the re-invocation re-proves
    every hard prerequisite freshly, re-consults the dependency status, and
    requires an acknowledgement of the same warning — a changed warning
    returns the new warning, and a now-clear issue creates without one.
    """

    outcome: Literal["confirmation_required"]
    warning: Literal["outstanding", "unknown"]
    outstanding_count: StrictInt | None
    issue_html_url: StrictStr | None


RepositoryIssueTaskOutcomeRead = Annotated[
    RepositoryIssueTaskCreatedRead | RepositoryIssueTaskConfirmationRequiredRead,
    Field(discriminator="outcome"),
]


class TaskStartedRead(BaseModel):
    """The Start command outcome: the committed queue entry plus wake evidence.

    ``task`` is the post-write snapshot of the guarded ``queued`` write,
    even when FIFO admission advances the Task before this response is
    written — successful Start means enqueue, never FIFO admission, READY
    sessions, or completed planning. ``queue_wake_outcome`` is the actual
    post-commit queue-wake delivery evidence the owning service captured —
    ``accepted_for_delivery``, ``known_refused``, or ``uncertain`` — with
    ``null`` when queue-wake delivery is not configured. Delivery evidence is transport
    information only, kept deliberately separate from the committed queue
    entry: a refused or uncertain wake never fails or reverses the
    committed entry, and the durable ``queued`` facts own recovery.
    """

    task: TaskStartSnapshotRead
    queue_wake_outcome: StrictStr | None


# --- The ordinary OwnerGate decision commands (issue #379) -------------------


class OwnerGateDecisionCommand(BaseModel):
    """The ordinary gate decision command body.

    The same single-input contract as the Start command: the opaque
    ``state_token`` is the optimistic-concurrency token the guarded gate
    resolution is conditional on — a token that no longer matches the
    current Task is the typed stale outcome, never a second logical
    decision. The addressed Task, its exact current gate, and the caller's
    authenticated Profile carry everything else; a projected ``approve``
    action never grants authority by itself — every command independently
    revalidates the Profile, the current Task token, the exact current
    gate, and the applicable subject at the service boundary.
    """

    state_token: UUID


class OwnerGateDecisionSnapshotRead(TaskCommandSnapshotRead):
    """The gate decision commands' authoritative post-write Task facts.

    The command snapshot contract plus ``archived_at``: the merge decision's
    ``completed`` outcome kind confirms the GitHub-confirmed merge and
    commits the Task's terminalization, while the mandatory archival
    belongs to the terminal finalizer strictly after that commitment — so a
    completed merge can truthfully coexist with a still ``null``
    ``archived_at``. The snapshot is the service's returned facts verbatim
    and never claims archival the Task does not yet carry.
    """

    archived_at: datetime | None


class OwnerGateResolutionRead(BaseModel):
    """One OwnerGate's resolved or pending subject facts.

    The gate identity, type, status, ``decided_at``, and the exact bound
    subject form — ``plan_revision_id`` for the plan subject,
    ``subject_head_sha`` for pre-PR head subjects, and
    ``task_pull_request_id`` plus the exact ``subject_head_sha`` for PR
    subjects — verbatim from the service's returned OwnerGate. Deliberately
    no action menu: menus are the Task read surface's current-context
    projection, never a command re-derivation; subsequent gate state comes
    from the Task reads.
    """

    id: UUID
    gate_type: StrictStr
    status: StrictStr
    decided_at: datetime | None
    plan_revision_id: UUID | None
    subject_head_sha: StrictStr | None
    task_pull_request_id: UUID | None


class OwnerGateApprovalRead(BaseModel):
    """The committed ordinary approval outcome of both pure-decision gates (#379).

    ``task`` is the authoritative post-write snapshot (``implementing``
    after the implementation authorization — the one irreversible planning
    boundary; still ``waiting_for_owner`` after the PR authorization — that
    approval is neither a transition nor a PR creation), ``owner_gate`` is
    the gate resolved APPROVED with truthful OWNER provenance, and
    ``continuation_outcome`` is the separately-typed post-commit F1
    delivery evidence for the workflow continuation the approval arranged —
    ``accepted_for_delivery``, ``known_refused``, or ``uncertain``.
    Delivery evidence is transport information only, kept deliberately
    separate from the committed decision: a refused or uncertain
    continuation never fails or reverses the committed approval, and the
    committed facts own recovery. Approval alone never certifies
    implementation completion or PR publication; subsequent state comes
    from the G2b reads.
    """

    task: OwnerGateDecisionSnapshotRead
    owner_gate: OwnerGateResolutionRead
    continuation_outcome: StrictStr | None


class ImplementationAuthorizationApprovalRead(OwnerGateApprovalRead):
    """The implementation-authorization approval outcome.

    The committed APPROVED resolution of the exact current
    IMPLEMENTATION_AUTHORIZATION gate bound to the review-cleared plan
    revision, the ``implementing`` Task with its rotated token, and the
    separately-typed follow-on continuation delivery evidence.
    """


class PrAuthorizationApprovalRead(OwnerGateApprovalRead):
    """The PR-authorization approval outcome.

    The committed APPROVED resolution of the exact current
    PR_AUTHORIZATION gate bound to the authorized committed head (before a
    canonical PR exists), the still-``waiting_for_owner`` Task under its
    rotated token, and the separately-typed PR-composition continuation
    delivery evidence.
    """


class MergeRetryAttemptRead(BaseModel):
    """The durably authorized automatic merge retry attempt.

    The classified ``retry_authorized`` outcome's committed facts: the
    exact authorized attempt identity, its 1..3 ``ordinal`` within the
    episode's bounded budget, the persisted exponential-backoff ``due``
    instant, and the typed ``error_code`` classification. The due-time
    wakeup scheduling happens backend-side and is not represented in this
    envelope: the Task stays ``waiting_for_owner`` with no current gate and the committed
    authorization row owns recovery.
    """

    id: UUID
    ordinal: StrictInt
    due: datetime
    error_code: StrictStr


class MergeRejectionEvidenceRead(BaseModel):
    """The bounded refusal evidence of a definitive GitHub merge rejection (issue #617).

    Present exactly when GitHub itself received and refused the merge —
    including the ``blocked_uncertain`` outcome whose post-refusal
    authoritative reconciliation read failed — and never for a proven
    pre-delivery failure or an uncertain outcome, which carry no refusal
    evidence at all. ``reason`` is the bounded machine-readable refusal
    classification: ``not_mergeable`` when GitHub answered its documented
    not-mergeable class, ``unknown`` when the refusal detail was not safely
    classifiable — the Owner is directed to the actual PR in that case, and
    no provider payload, credentials, or unbounded exception text is ever
    exposed. ``merge_state_support`` carries the one recognized supporting
    fact from the fresh authoritative PR reconciliation at the unchanged
    accepted head: ``behind`` means GitHub itself reports the branch behind
    its base, so the Owner/Operator updates the branch (merge or rebase as
    appropriate) and finishes the merge directly in GitHub — GitHub owns
    update, CI, merge policy, and the actual merge. ``null`` means no such
    supporting fact is asserted: the supporting observation is deliberately
    separate from the refusal's cause and is never fabricated, and an
    unexpected provider value is omitted rather than guessed. Uncertainty
    about the merge send itself carries no refusal evidence; uncertainty
    about the post-refusal reconciliation read does not erase a known
    refusal — the classification is still returned without the support
    fact.
    """

    reason: StrictStr
    merge_state_support: StrictStr | None


class MergeDecisionOutcomeRead(BaseModel):
    """The classified outcome of one Owner merge decision command.

    ``kind`` states which external effect actually occurred:
    ``completed`` — a GitHub-confirmed merge committed the Task's
    terminalization (the ``terminalization`` facts projected from the
    returned Task; the mandatory archival is the terminal finalizer's
    follow-up, so a confirmed merge can be visible while
    ``task.archived_at`` is still ``null``); ``retry_gate_installed`` — a
    definitive no-merge outcome installed the NEW pending exact-head
    ``retry_gate`` (fresh Owner authorization required);
    ``retry_authorized`` — the merge send's own classified transient
    transport failure received exactly one durably authorized bounded retry
    (``retry_attempt``); and ``blocked_stale_operation`` /
    ``blocked_uncertain`` — the expected-head mismatch or unconfirmable
    outcome applied the ``task_block`` blocking condition. Every classified
    kind is a committed durable disposition of a validly addressed command
    — not an HTTP error. ``pull_request`` is the authoritative reconciled
    canonical PR the classification is grounded in;
    ``merge_commit_sha`` carries GitHub's confirmed merge commit exactly
    where the merge send itself confirmed it — ``null`` when the merge was
    confirmed through authoritative reconciliation without that SHA, never
    synthesized. ``merge_rejection`` (issue #617) preserves the bounded,
    sanitized reason of a definitive GitHub merge rejection — including
    when a fresh retry gate is installed and when the post-refusal
    reconciliation read failed (``blocked_uncertain`` keeps the
    classification without merge-state evidence) — so the outcome token
    alone is never the user-facing explanation: a refusal whose detail is
    unknown stays explicitly unknown and directs the Owner to the actual
    PR, and a proven pre-delivery failure or an uncertain merge send
    carries ``null``.
    Hard precondition failures are typed HTTP errors, never a classified
    outcome; approval alone does not certify the merge (an uncertain
    outcome blocks) and subsequent state comes from the Task reads.
    """

    kind: StrictStr
    task: OwnerGateDecisionSnapshotRead
    pull_request: GitHubTaskPullRequestRead
    terminalization: OpenOrcTaskTerminalizationRead | None
    retry_gate: OwnerGateResolutionRead | None
    task_block: OpenOrcTaskBlockSummaryRead | None
    merge_commit_sha: StrictStr | None
    retry_attempt: MergeRetryAttemptRead | None
    merge_rejection: MergeRejectionEvidenceRead | None


# --- The Task-level Owner Abort and shared Cancel Task commands (issue #380) --


class TaskAbortCommand(BaseModel):
    """The Task-level Owner Abort command body.

    The same single-input contract as the Start command: the opaque
    ``state_token`` is the optimistic-concurrency token the guarded blocking
    composition is conditional on — a token that no longer matches the
    current Task is the typed stale outcome, never a second logical abort.
    No client-selected interruption targets exist: the application service
    derives the exact targets from the Task's durable admitted-operation
    evidence, and no settlement evidence is an HTTP input — the addressed
    Task and the caller's authenticated Profile carry everything else.
    """

    state_token: UUID


class TaskAbortInterruptOutcomeRead(BaseModel):
    """One exact-target Interrupt's durable post-dispatch facts.

    The safe classified outcome recorded on the durable one-shot intent,
    verbatim: the intent identity, the targeted workflow role, the durable
    intent status (an acknowledgement stays ``unsettled`` — an SDK
    acknowledgement proves request acceptance, never quiescence), and the
    safe classified detail. These are separately typed follow-on-submission
    facts, kept deliberately distinct from the committed blocking
    composition.
    """

    task_interrupt_intent_id: UUID
    workflow_role: StrictStr
    status: StrictStr
    detail: StrictStr


class TaskAbortOutcomeRead(BaseModel):
    """The classified outcome of one Task-level Owner Abort command.

    ``kind`` maps the service's classified outcome verbatim (the HTTP
    command's dispatch is ``interrupted``; the settlement kinds require
    positive observation evidence that is never an HTTP input, so an
    already-``blocked`` Task aborts to the typed unresolved-interruption
    conflict instead). ``task`` is the authoritative post-write snapshot of
    the committed blocking composition — the Task blocked under its rotated
    token with the pending ``OWNER_ABORT`` gate installed — and
    ``task_block`` is the applied blocking condition's summary.
    ``interrupt_outcomes`` carries each exact target's separately-typed
    dispatch facts: the committed Abort and the acknowledged or uncertain
    follow-on submissions are distinct facts, and an acknowledged Interrupt
    is never settlement. Subsequent state comes from the Task reads.
    """

    kind: StrictStr
    task: OwnerGateDecisionSnapshotRead
    task_block: OpenOrcTaskBlockSummaryRead | None
    interrupt_outcomes: list[TaskAbortInterruptOutcomeRead]


class TaskCancelCommand(BaseModel):
    """The shared Owner Cancel Task command body.

    The same single-input contract as the Start and decision commands: the
    opaque ``state_token`` is the optimistic-concurrency token the guarded
    terminalization is conditional on. One shared command serves both the
    Task-level ``cancel_task`` offering and the current gate's menu — no
    gate identifier exists and no gate-scoped cancel route does: the service
    re-proves the exact current gate under the Task lock itself, and a
    projected ``cancel_task`` action never grants authority by itself.
    """

    state_token: UUID


class TaskAbandonCommand(BaseModel):
    """The Task-level Owner abandon command body (issue #575).

    The optimistic-concurrency ``state_token`` is the token the guarded
    terminalization is conditional on. ``acknowledge_uncertain_delivery`` is
    the explicit, current Owner decision: it accepts the residual native
    execution and token-consumption risk of the stranded uncertain-delivery
    dispatch WITHOUT proving the original send was never delivered, and
    authorizes permanent workflow abandonment only — the archival, the
    fresh-intake capacity release, and never any replay or settlement of
    the original claim. The bounded run-activity inspection of both exact
    bound sessions is the command's release condition; a failed or
    inconclusive inspection refuses the abandonment.
    """

    state_token: UUID
    acknowledge_uncertain_delivery: bool


class TaskAbandonOutcomeRead(BaseModel):
    """The classified outcome of one Task-level Owner abandon command.

    ``kind`` is ``abandoned`` — the exact-Task ``CANCELLED`` terminalization
    committed through the resolved pending gate with truthful OWNER
    provenance (the ``terminalization`` facts projected from the returned
    Task; the mandatory archival is the terminal finalizer's follow-up, so a
    committed terminalization can truthfully coexist with a still ``null``
    ``task.archived_at``). The stranded claim, its receipt, the uncertainty,
    and the costs are never re-statused and stay durable and auditable;
    ``owner_gate`` is the exact resolved gate, ``closed_loops`` the
    ReviewLoops closed as actually present. Subsequent state comes from the
    Task reads.
    """

    kind: StrictStr
    task: OwnerGateDecisionSnapshotRead
    terminalization: OpenOrcTaskTerminalizationRead | None
    owner_gate: OwnerGateResolutionRead | None
    closed_loops: list[TaskClosedReviewLoopRead]


class TaskClosedReviewLoopRead(BaseModel):
    """One ReviewLoop the Cancel command closed, as the service returned it."""

    id: UUID
    purpose: StrictStr
    status: StrictStr
    closed_at: datetime | None


class TaskCloseIntentRead(BaseModel):
    """The cancellation's one-shot PR-close obligation facts.

    The durable one-shot close intent recorded atomically with the
    terminalization exactly when the canonical open/unmerged pull request
    may require closure, verbatim: its identity, the bound stable GitHub PR
    identity, and the forward-only status (``pending`` is the unresolved
    obligation; the terminal values are outcome records). The post-commit
    closure attempt's classified outcome lives on the durable intent, never
    synthesized here.
    """

    id: UUID
    github_pr_id: StrictInt
    github_pr_number: StrictInt
    status: StrictStr


class TaskCancellationOutcomeRead(BaseModel):
    """The classified outcome of one shared Owner Cancel Task command.

    ``kind`` states which committed disposition actually occurred, verbatim:
    ``cancelled`` — the exact-Task terminalization committed (the
    ``terminalization`` facts projected from the returned Task; the mandatory
    archival is the terminal finalizer's follow-up, so a committed
    terminalization can truthfully coexist with a still ``null``
    ``task.archived_at``); ``completed`` — the canonical PR was already
    authoritatively confirmed merged at the point of decision, so the command
    routed to the shared completion path instead of an Owner ``CANCELLED``
    claim. ``owner_gate`` is the exact current gate resolved with truthful
    OWNER provenance (``null`` when none existed), ``closed_loops`` the
    ReviewLoops closed as actually present, ``pull_request`` the
    authoritative canonical PR the classification is grounded in, and
    ``close_intent`` the pending one-shot close obligation when applicable.
    Cancel does not mean Interrupt, and committed terminalization never
    implies archived or capacity-released status before the final archival
    transaction; subsequent state comes from the Task reads.
    """

    kind: StrictStr
    task: OwnerGateDecisionSnapshotRead
    terminalization: OpenOrcTaskTerminalizationRead | None
    owner_gate: OwnerGateResolutionRead | None
    closed_loops: list[TaskClosedReviewLoopRead]
    pull_request: GitHubTaskPullRequestRead | None
    close_intent: TaskCloseIntentRead | None


class OwnerGateActionCommand(BaseModel):
    """The exceptional gate action command body.

    The same single-input contract as the Start, decision, Abort, and Cancel
    commands: the opaque ``state_token`` is the optimistic-concurrency token
    the guarded action is conditional on — a token that no longer matches the
    current Task is the typed stale outcome, never a second logical action.
    The addressed Task, its exact current gate, and the caller's authenticated
    Profile carry everything else; a projected ``ignore``, ``continue``, or
    ``resume`` action never grants authority by itself — every command
    independently revalidates the Profile, the current Task token, the exact
    current gate, and the applicable subject at the service boundary.
    """

    state_token: UUID


class PresentedApprovalGateRead(BaseModel):
    """The interrupted approval boundary's re-presented gate.

    ``owner_gate`` is the existing ordinary approval gate a successful Ignore
    re-presents in the same commit — the durable handoff the Owner addresses
    next — together with the boundary's exact bound subject facts: the bound
    plan revision for the implementation-authorization boundary, or the
    verified canonical branch and the GitHub-observed head SHA for the
    PR-authorization boundary.
    """

    owner_gate: OwnerGateResolutionRead
    plan_revision_id: UUID | None
    canonical_branch: str | None
    verified_head_sha: str | None


class OwnerGateIgnoreRead(BaseModel):
    """The committed outcome of one Owner Ignore command.

    The gate-scoped ``ignore`` action for a pending ``GITHUB_ISSUE_CHANGE``
    gate. ``task`` is the authoritative post-presentation snapshot (the
    Task restored to the interrupted boundary's approval gate under a
    rotated token), ``owner_gate`` the exceptional gate resolved APPROVED
    with truthful OWNER provenance, ``task_block`` the resolved blocking
    condition whose fingerprint evidence stays retained untouched,
    ``boundary`` the interrupted approval boundary the Ignore resumed, and
    ``acknowledged_fingerprint`` the exact observed fingerprint the Task
    baseline was overwritten with. ``presented`` documents the re-presented
    approval gate committed in the same transaction. The service's fresh
    GitHub exactness, boundary safety, and all-or-nothing rollback are its
    own: a refusal or failure applies nothing and leaves the Task blocked at
    the pending gate, and HTTP success certifies only these committed facts.
    """

    task: OwnerGateDecisionSnapshotRead
    owner_gate: OwnerGateResolutionRead
    task_block: OpenOrcTaskBlockSummaryRead
    boundary: StrictStr
    acknowledged_fingerprint: StrictStr
    presented: PresentedApprovalGateRead


class OwnerGateContinueRead(BaseModel):
    """The committed outcome of one Owner Continue command.

    The gate-scoped ``continue`` action for a pending ``COST_LIMIT`` gate.
    ``task`` is the authoritative post-write snapshot (the guarded
    pre-block status restored under a rotated token carrying the refreshed
    allowance), ``effective_cost_threshold_usd`` the committed refreshed
    cumulative spending threshold (latest retained known spend plus the
    frozen original budget) as canonical decimal text, ``owner_gate`` the
    exceptional gate resolved APPROVED with truthful OWNER provenance, and
    ``task_block`` the resolved blocking condition. ``continuation_outcome``
    is the separately-typed post-commit one-shot session-resume submission
    evidence — ``accepted_for_delivery``, ``known_refused``, or
    ``uncertain`` — a refused or uncertain submission never fails or
    reverses the committed authorization, and the continuation's later
    outcome and operation settlement are new episodes observed through the
    Task reads, never a result of HTTP success.
    """

    task: OwnerGateDecisionSnapshotRead
    owner_gate: OwnerGateResolutionRead
    task_block: OpenOrcTaskBlockSummaryRead
    effective_cost_threshold_usd: StrictStr
    continuation_outcome: StrictStr


class OwnerGateResumeRead(BaseModel):
    """The committed outcome of one Owner Resume command.

    The gate-scoped ``resume`` action for a pending ``OWNER_ABORT`` gate.
    ``task`` is the authoritative post-write snapshot (the guarded
    pre-abort status restored under a rotated token), ``owner_gate`` the
    exceptional gate resolved APPROVED with truthful OWNER provenance, and
    ``task_block`` the resolved blocking condition whose evidence stays
    retained untouched. ``continuation_outcome`` is the separately-typed
    post-commit one-shot session-resume submission evidence —
    ``accepted_for_delivery``, ``known_refused``, or ``uncertain`` — a
    refused or uncertain submission never fails or reverses the committed
    authorization, and the original gate and block remain resolved history
    whatever later happens to the runtime continuation: a failed Resume is
    a new operational episode observed through the Task reads, never a
    reopen.
    """

    task: OwnerGateDecisionSnapshotRead
    owner_gate: OwnerGateResolutionRead
    task_block: OpenOrcTaskBlockSummaryRead
    continuation_outcome: StrictStr
