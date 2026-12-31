"""Thin Task discussion, conversation, and archived-purge transport (issues #339, #374).

Public paths compose under the versioned ``/api/v1`` namespace (issue #369).

This router owns HTTP concerns only: authenticated Profile extraction (the
#52 dependency), request path/body parsing, delegation to the shared
Owner-authorized application services, and the domain-to-wire response
mapping. It owns no authorization policy, no discussion admission semantics,
no receipt lifecycle, and no persistence behavior — those belong to the
service layer. The issue #374 archived-Task purge delegates to the issue #97
administrative-deletion service unchanged. Blocking database and submission
work runs off the event loop (sync route handlers; the v1 persistence
surface is synchronous). The
addressed errors are the typed application vocabulary, mapped to HTTP by
the application-level application-error handler.

The discussion POST is asynchronous by contract: a 202 acknowledges that
the message was authorized and its admission operation accepted for
delivery — never that it was delivered, and never a model reply.

The ordinary OwnerGate decision commands (issue #379) are synchronous
committed decisions, never blanket 202s: the implementation-authorization
and PR-authorization approvals resolve their exact current gate APPROVED
through the existing dedicated services and arrange the already-owned E5→E6
/ E7→E8 F1 continuations post-commit, documenting the separately-typed
delivery evidence without ever failing the committed approval on a refused
or uncertain submission; the merge decision delegates to the ONE Owner
merge command service with its GitHub App and Profile user-token
boundaries and the F10/F12 submission seams composed, and maps the
service's classified outcome kinds verbatim. The commands never re-derive
action menus (the G2b read owns that projection), never add cancellation
routes (G3c #380 owns the shared ``cancel_task`` command), and never treat
a projected ``approve`` action as granted authority.

The Task-level Owner Abort and shared Cancel Task commands (issue #380) are
two synchronous sync-handler delegations with state_token-only bodies: the
Abort command delegates to the ONE Owner Abort service, which derives the
exact interruption targets from the durable admitted-operation evidence
inside its establish transaction (never a client-selected role list, never
settlement evidence) and dispatches each registered Interrupt post-commit
through the composition-rooted ``cline_attachment`` seam; the one shared
Cancel command serves both the Task-level ``cancel_task`` offering and the
current gate's menu (no gate identifier, no gate-scoped cancel route — G3d
#381 reuses it) with the GitHub App and Profile user-token boundaries and
the F10 terminal-finalization seam composed per request. Responses project
the services' authoritative post-write snapshots and the separately-typed
per-target dispatch/close-obligation facts verbatim — committed
terminalization never implies archived or capacity-released status, an
acknowledged Interrupt is never settlement, and no event is ever emitted
from HTTP.

The exceptional gate action commands (G3d, issue #381) are three synchronous
sync-handler delegations with the same state_token-only body, each mapping
exactly one G2b gate-scoped action token to its ONE dedicated service: the
gate-scoped ``ignore`` action (a pending ``GITHUB_ISSUE_CHANGE`` gate) to
``task_source_change_ignore`` with the GitHub App boundary composed per
request, the gate-scoped ``continue`` action (a pending ``COST_LIMIT`` gate)
to ``task_owner_cost_continue``, and the gate-scoped ``resume`` action (a
pending ``OWNER_ABORT`` gate) to ``task_owner_resume``. The committed
Continue and Resume authorizations arrange the ONE shared post-commit
one-shot original-session continuation submission through the process's
operation-invocation seam with separately-typed delivery evidence; a refused
or uncertain submission never fails the committed authorization, and the
continuation's later outcome and operation settlement are new episodes the
G2b reads own — HTTP success never implies a model result, and the settled
gate and block are never reopened. Every exceptional-gate ``cancel_task``
offering reuses the single shared Cancel command (issue #380), and status
and diagnostics stay on the existing G2b Task/pending-interaction reads —
no gate-scoped cancellation or diagnostics routes exist.
"""

from __future__ import annotations

from math import isfinite
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from openorc.adapters.agent_runtime.telemetry import (
    RuntimeTelemetrySnapshot,
    TelemetryAvailability,
    TelemetryFact,
    TelemetryFreshness,
    TelemetryUsage,
)
from openorc.api.dependencies.application_errors import (
    DOCUMENTED_AUTH_401,
    DOCUMENTED_CONFLICT_409,
    DOCUMENTED_INVALID_COMMAND_422,
    DOCUMENTED_NOT_FOUND_404,
    DOCUMENTED_UNAVAILABLE_503,
)
from openorc.api.dependencies.authentication import authenticated_profile
from openorc.api.dependencies.github_app_client import resolve_github_app_client
from openorc.api.dependencies.github_user_flow import resolve_profile_user_token_resolver
from openorc.api.schemas.tasks import (
    ArchivedTaskPurge,
    DiscussionAdmissionRead,
    DiscussionMessageCreate,
    DiscussionStatusRead,
    GitHubTaskPullRequestHeadRefRead,
    GitHubTaskPullRequestRead,
    GitHubTaskUserRefRead,
    ImplementationAuthorizationApprovalRead,
    MergeDecisionOutcomeRead,
    MergeRejectionEvidenceRead,
    MergeRetryAttemptRead,
    OpenOrcTaskBlockSummaryRead,
    OpenOrcTaskTerminalizationRead,
    OwnerGateActionCommand,
    OwnerGateContinueRead,
    OwnerGateDecisionCommand,
    OwnerGateDecisionSnapshotRead,
    OwnerGateIgnoreRead,
    OwnerGateResolutionRead,
    OwnerGateResumeRead,
    PrAuthorizationApprovalRead,
    PresentedApprovalGateRead,
    ReviewerConversationMessageRead,
    ReviewerConversationRead,
    TaskAbandonCommand,
    TaskAbandonOutcomeRead,
    TaskAbortCommand,
    TaskAbortInterruptOutcomeRead,
    TaskAbortOutcomeRead,
    TaskCancelCommand,
    TaskCancellationOutcomeRead,
    TaskClosedReviewLoopRead,
    TaskCloseIntentRead,
    TaskSessionTelemetryRead,
    TaskTelemetryCountFactRead,
    TaskTelemetrySnapshotRead,
    TaskTelemetryTextFactRead,
    TaskTelemetryUsageFactRead,
    TaskTelemetryUsageRead,
)
from openorc.config import Settings
from openorc.domain.blocks import TaskBlock
from openorc.domain.gates import OwnerGate
from openorc.domain.ownership import Profile
from openorc.domain.pull_requests import TaskPullRequest
from openorc.domain.tasks import Task
from openorc.persistence.pool import get_database_pool
from openorc.services import (
    administrative_deletion,
    task_abort,
    task_cancellation,
    task_implementation_authorization,
    task_merge_lifecycle,
    task_owner_abandon,
    task_owner_cost_continue,
    task_owner_resume,
    task_pr_authorization,
    task_source_change_ignore,
)
from openorc.services.cline_attachment import OwnerAbortInterruptDispatcher
from openorc.services.errors import (
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    NotFoundError,
)
from openorc.services.task_implementation_authorization import ImplementationGateOpened
from openorc.services.task_owner_reviewer_discussion import (
    get_owner_gate_discussion_status,
    prepare_owner_reviewer_discussion,
    release_prepared_discussion_receipt,
)
from openorc.services.task_pr_authorization import PrAuthorizationGateOpened
from openorc.services.task_reads import terminalization_facts
from openorc.services.task_reviewer_conversation_projection import (
    build_cline_reviewer_conversation_factory,
    project_task_reviewer_conversation,
)
from openorc.services.task_source_change_ignore import IgnoredSourceChange
from openorc.services.task_telemetry_projection import (
    TaskSessionTelemetry,
    build_cline_telemetry_factory,
    project_task_telemetry_snapshot,
)
from openorc.workers.invocation import (
    OperationDependencies,
    OperationInvocation,
    OperationKind,
    OperationSubmitter,
    SubmissionOutcome,
    TaskOwnerReviewerDiscussionPayload,
    TaskScope,
    WorkflowRoleRef,
)
from openorc.workers.task_cleanup_operations import F1TerminalFinalizationSubmission
from openorc.workers.task_queue_operations import F1TaskQueueWakeSubmission
from openorc.workers.task_workflow import (
    F1AuthorizedRetrySubmission,
    submit_authorized_implementation_after_approval,
    submit_pr_composition_after_approval,
    submit_task_session_resume_after_authorization,
)

router = APIRouter(tags=["tasks"])

AuthenticatedProfile = Annotated[Profile, Depends(authenticated_profile)]


@router.post(
    "/workspaces/{workspace_id}/tasks/{task_id}/owner-gates/{owner_gate_id}/discussion-message",
    status_code=202,
    response_model=DiscussionAdmissionRead,
    operation_id="send_owner_gate_discussion_message",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def send_discussion_message(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    payload: DiscussionMessageCreate,
    request: Request,
    profile: AuthenticatedProfile,
) -> DiscussionAdmissionRead:
    """Authorize and queue one Owner ↔ Reviewer discussion message.

    Synchronous preflight maps every immediately detectable failure to its
    typed HTTP error — unauthorized, absent subject, an outstanding run on
    the Reviewer session (conflict), or a no-longer-current/non-permitted
    gate (stale). A 202 acknowledges authorization and transport acceptance
    only; the receipt-status projection reports actual admission and
    refusal.
    """
    settings: Settings = request.app.state.settings
    submitter: OperationSubmitter = request.app.state.operation_submitter
    pool = get_database_pool(settings)
    prepared = prepare_owner_reviewer_discussion(
        pool,
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        message=payload.message,
    )
    invocation = OperationInvocation(
        kind=OperationKind.TASK_OWNER_REVIEWER_DISCUSSION,
        payload=TaskOwnerReviewerDiscussionPayload(
            task=TaskScope(
                workspace_id=str(workspace_id),
                task_id=str(task_id),
                role=WorkflowRoleRef.REVIEWER,
            ),
            profile_id=str(profile.id),
            owner_gate_id=str(owner_gate_id),
            receipt_id=str(prepared.receipt.id),
            message=payload.message,
        ),
    )
    result = submitter.submit(invocation)
    if result.outcome is SubmissionOutcome.ACCEPTED_FOR_DELIVERY:
        return DiscussionAdmissionRead(
            receipt_id=prepared.receipt.id,
            owner_gate_id=owner_gate_id,
            reviewer_session_id=prepared.reviewer_session.id,
            task_id=task_id,
            status=prepared.receipt.status,
            claimed_at=prepared.receipt.claimed_at,
        )
    if result.outcome is SubmissionOutcome.KNOWN_REFUSED:
        # A positively refused submission means no worker will ever run: the
        # prepared receipt is released through the one-shot refusal
        # transition (a raced delivered admission is a rejected no-op), and
        # the response is the honest failure — never 202.
        release_prepared_discussion_receipt(
            pool,
            receipt_id=prepared.receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
        )
        raise ExternalOperationFailedError(
            "the discussion admission submission was refused before delivery; "
            "the prepared message was released and the reviewer session's "
            "discussion slot is free again"
        )
    # An uncertain submission is neither acceptance nor proven non-delivery:
    # the receipt stays conservatively claimed (the operation may still run),
    # OpenOrc never blindly re-submits, and the status projection remains the
    # Owner-visible truth.
    raise ExternalOperationUncertainError(
        "the outcome of the discussion admission submission is unknown; the "
        "prepared receipt stays conservatively claimed and the status "
        "projection reports whether the admission was delivered"
    )


@router.get(
    "/workspaces/{workspace_id}/tasks/{task_id}/owner-gates/{owner_gate_id}/discussion-status",
    response_model=DiscussionStatusRead,
    operation_id="get_owner_gate_discussion_status",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def read_discussion_status(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> DiscussionStatusRead:
    """Read one gate-bound discussion's durable lifecycle for its Owner."""
    settings: Settings = request.app.state.settings
    status = get_owner_gate_discussion_status(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
    )
    if status is None:
        raise NotFoundError("the addressed owner gate has no discussion exchange in this workspace")
    return DiscussionStatusRead(
        receipt_id=status.receipt_id,
        status=status.status,
        claimed_at=status.claimed_at,
        admission_attempted_at=status.admission_attempted_at,
        admitted_at=status.admitted_at,
        settled_at=status.settled_at,
        outcome_label=status.outcome_label,
    )


@router.get(
    "/workspaces/{workspace_id}/tasks/{task_id}/reviewer-conversation",
    response_model=ReviewerConversationRead,
    operation_id="get_task_reviewer_conversation",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def read_reviewer_conversation(
    workspace_id: UUID,
    task_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> ReviewerConversationRead:
    """Read the Task's Reviewer conversation through the runtime-native surface.

    A transient authorized read: the runtime owns the conversation, the
    projection takes no effect and records nothing durable, and the exact
    existing admitted READY Reviewer session is the only session ever read.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    factory = build_cline_reviewer_conversation_factory(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
    )
    projection = project_task_reviewer_conversation(
        pool,
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        reviewer_runtime_factory=factory,
    )
    return ReviewerConversationRead(
        task_id=projection.task_id,
        reviewer_session_id=projection.reviewer_session_id,
        messages=[
            ReviewerConversationMessageRead(
                index=message.index, kind=message.kind, text=message.text
            )
            for message in projection.messages
        ],
    )


def _unknown_text_fact() -> TaskTelemetryTextFactRead:
    return TaskTelemetryTextFactRead(
        availability=TelemetryAvailability.UNKNOWN.value,
        freshness=TelemetryFreshness.UNKNOWN.value,
        value=None,
    )


def _unknown_count_fact() -> TaskTelemetryCountFactRead:
    return TaskTelemetryCountFactRead(
        availability=TelemetryAvailability.UNKNOWN.value,
        freshness=TelemetryFreshness.UNKNOWN.value,
        value=None,
    )


def _unknown_usage_fact() -> TaskTelemetryUsageFactRead:
    return TaskTelemetryUsageFactRead(
        availability=TelemetryAvailability.UNKNOWN.value,
        freshness=TelemetryFreshness.UNKNOWN.value,
        value=None,
    )


def _projected_text_fact(fact: TelemetryFact[str]) -> TaskTelemetryTextFactRead:
    value = fact.value
    if fact.availability is TelemetryAvailability.OBSERVED and not isinstance(value, str):
        # Defensive projection: an observed fact without its declared value
        # shape is honestly unknown, never guessed.
        return _unknown_text_fact()
    return TaskTelemetryTextFactRead(
        availability=fact.availability.value,
        freshness=fact.freshness.value,
        value=value,
    )


def _projected_count_fact(fact: TelemetryFact[int]) -> TaskTelemetryCountFactRead:
    value = fact.value
    if fact.availability is TelemetryAvailability.OBSERVED and (
        not isinstance(value, int) or isinstance(value, bool)
    ):
        return _unknown_count_fact()
    return TaskTelemetryCountFactRead(
        availability=fact.availability.value,
        freshness=fact.freshness.value,
        value=value,
    )


def _finite_number(value: object) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not isfinite(value):
        return None
    return value


def _projected_usage_read(usage: object) -> TaskTelemetryUsageRead:
    if not isinstance(usage, TelemetryUsage):
        return TaskTelemetryUsageRead(
            input_tokens=None,
            output_tokens=None,
            cache_read_tokens=None,
            cache_write_tokens=None,
            cost_usd=None,
        )
    return TaskTelemetryUsageRead(
        input_tokens=_finite_number(usage.input_tokens),
        output_tokens=_finite_number(usage.output_tokens),
        cache_read_tokens=_finite_number(usage.cache_read_tokens),
        cache_write_tokens=_finite_number(usage.cache_write_tokens),
        cost_usd=_finite_number(usage.cost_usd),
    )


def _projected_usage_fact(
    fact: TelemetryFact[TelemetryUsage],
) -> TaskTelemetryUsageFactRead:
    if fact.availability is TelemetryAvailability.OBSERVED and fact.value is None:
        return _unknown_usage_fact()
    return TaskTelemetryUsageFactRead(
        availability=fact.availability.value,
        freshness=fact.freshness.value,
        value=_projected_usage_read(fact.value),
    )


def _session_telemetry_read(entry: TaskSessionTelemetry) -> TaskSessionTelemetryRead:
    snapshot = entry.snapshot
    if snapshot is None or not isinstance(snapshot, RuntimeTelemetrySnapshot):
        return TaskSessionTelemetryRead(
            task_agent_session_id=entry.task_agent_session_id,
            role=entry.role.value,
            lifecycle_status=entry.lifecycle_status.value,
            connectivity=_unknown_text_fact(),
            health=_unknown_text_fact(),
            work=_unknown_text_fact(),
            root_usage=_unknown_usage_fact(),
            aggregate_usage=_unknown_usage_fact(),
            reported_provider=_unknown_text_fact(),
            reported_model=_unknown_text_fact(),
            context_window_tokens=_unknown_count_fact(),
            context_used_tokens=_unknown_count_fact(),
        )
    return TaskSessionTelemetryRead(
        task_agent_session_id=entry.task_agent_session_id,
        role=entry.role.value,
        lifecycle_status=entry.lifecycle_status.value,
        connectivity=_projected_text_fact(snapshot.connectivity),
        health=_projected_text_fact(snapshot.health),
        work=_projected_text_fact(snapshot.work),
        root_usage=_projected_usage_fact(snapshot.root_usage),
        aggregate_usage=_projected_usage_fact(snapshot.aggregate_usage),
        reported_provider=_projected_text_fact(snapshot.reported_provider),
        reported_model=_projected_text_fact(snapshot.reported_model),
        context_window_tokens=_projected_count_fact(snapshot.context_window_tokens),
        context_used_tokens=_projected_count_fact(snapshot.context_used_tokens),
    )


@router.get(
    "/workspaces/{workspace_id}/tasks/{task_id}/telemetry",
    response_model=TaskTelemetrySnapshotRead,
    operation_id="get_task_telemetry_snapshot",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
    },
)
def read_task_telemetry_snapshot(
    workspace_id: UUID,
    task_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> TaskTelemetrySnapshotRead:
    """Read the Task's existing role sessions' current runtime telemetry.

    One authorized, bounded, read-and-discard snapshot consultation per
    existing session through the optional runtime-neutral telemetry reader:
    no presentation interest is registered, no second observer exists,
    nothing is recorded durably, and a session that cannot be read reports
    honestly unknown facts. Retained costs and configured provider/model
    stay on the Task read; the runtime-reported usage and provenance
    facts here are separate observations.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    factory = build_cline_telemetry_factory(pool, workspace_id=workspace_id, task_id=task_id)
    projection = project_task_telemetry_snapshot(
        pool,
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        telemetry_runtime_factory=factory,
    )
    return TaskTelemetrySnapshotRead(
        task_id=projection.task_id,
        sessions=[_session_telemetry_read(entry) for entry in projection.sessions],
    )


@router.delete(
    "/workspaces/{workspace_id}/tasks/{task_id}",
    response_model=ArchivedTaskPurge,
    operation_id="purge_archived_task",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def purge_archived_task(
    workspace_id: UUID,
    task_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> ArchivedTaskPurge:
    """Purge one archived Task attempt with its complete OpenOrc aggregate.

    Only archived (terminal) attempts are purgeable: a current Task is a
    typed conflict, and normal workflow cancellation is the supported
    route — this is never a cancellation substitute. The purge deletes
    OpenOrc's internal aggregate only; the backing GitHub issue, branch,
    and PR are never touched.
    """
    settings: Settings = request.app.state.settings
    purged = administrative_deletion.purge_archived_task_record(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
    )
    return ArchivedTaskPurge(workspace_id=purged.workspace_id, task_id=purged.id)


# --- The ordinary OwnerGate decision commands (issue #379) --------------------


def _decision_snapshot_to_wire(task: Task) -> OwnerGateDecisionSnapshotRead:
    """Map one authoritative post-write Task snapshot onto the decision wire.

    Verbatim over the service-returned snapshot — the exact facts the
    guarded write committed, including the Task's actual returned status
    and ``archived_at`` (a committed terminalization can coexist with a
    still-pending archival). No current-state re-derivation happens here.
    """
    return OwnerGateDecisionSnapshotRead(
        task_id=task.id,
        workspace_id=task.workspace_id,
        repository_id=task.repository_id,
        github_issue_id=task.github_issue_id,
        github_issue_number=task.github_issue_number,
        status=task.status.value,
        state_token=task.state_token,
        created_at=task.created_at,
        updated_at=task.updated_at,
        archived_at=task.archived_at,
    )


def _gate_resolution_to_wire(gate: OwnerGate) -> OwnerGateResolutionRead:
    """Map one service-returned OwnerGate onto its subject-facts wire shape.

    Verbatim identity/type/status/decided_at plus the exact bound subject
    form. Deliberately no action menu: menus are the G2b read surface's
    current-context projection, never a command re-derivation.
    """
    return OwnerGateResolutionRead(
        id=gate.id,
        gate_type=gate.gate_type.value,
        status=gate.status.value,
        decided_at=gate.decided_at,
        plan_revision_id=gate.plan_revision_id,
        subject_head_sha=gate.subject_head_sha,
        task_pull_request_id=gate.task_pull_request_id,
    )


def _pull_request_to_wire(pull_request: TaskPullRequest) -> GitHubTaskPullRequestRead:
    """Map the authoritative reconciled canonical PR onto the #376 PR read."""
    return GitHubTaskPullRequestRead(
        id=pull_request.github_pr_id,
        number=pull_request.github_pr_number,
        title=pull_request.title,
        body=pull_request.body,
        html_url=pull_request.html_url,
        user=(
            None
            if pull_request.user_id is None or pull_request.user_login is None
            else GitHubTaskUserRefRead(id=pull_request.user_id, login=pull_request.user_login)
        ),
        state=pull_request.state.value,
        draft=pull_request.draft,
        created_at=pull_request.provider_created_at,
        updated_at=pull_request.provider_updated_at,
        closed_at=pull_request.provider_closed_at,
        merged_at=pull_request.merged_at,
        head=GitHubTaskPullRequestHeadRefRead(ref=pull_request.head_ref, sha=pull_request.head_sha),
        base=GitHubTaskPullRequestHeadRefRead(ref=pull_request.base_ref, sha=pull_request.base_sha),
        mergeable=pull_request.mergeable,
        merge_state_status=pull_request.merge_state_status,
        mergeable_observed_at=pull_request.pr_mergeability_observed_at,
        mergeable_head_sha=pull_request.pr_mergeability_head_sha,
    )


def _block_summary_to_wire(block: TaskBlock) -> OpenOrcTaskBlockSummaryRead:
    """Map one applied TaskBlock onto the #376 block summary shape."""
    return OpenOrcTaskBlockSummaryRead(
        id=block.id,
        reason=block.reason.value,
        created_at=block.created_at,
    )


def _terminalization_to_wire(task: Task) -> OpenOrcTaskTerminalizationRead | None:
    """Project the returned Task's committed terminalization facts (#376 shape)."""
    facts = terminalization_facts(task)
    if facts is None:
        return None
    return OpenOrcTaskTerminalizationRead(
        outcome=facts.outcome.value,
        origin=facts.origin,
        established_at=facts.established_at,
    )


def _continuation_dependencies(request: Request) -> OperationDependencies:
    """The continuation dependencies resolving this process's F1 submitter.

    The serving process's own submission seam (the bounded local executor
    in regular mode, the canonical queue submission in queue mode) is the
    transport the already-owned E5→E6 / E7→E8 continuation helpers submit
    through; no other dependency is ever resolved behind an HTTP request.
    """
    return OperationDependencies(
        settings=request.app.state.settings,
        database_pool_provider=lambda _settings: get_database_pool(request.app.state.settings),
        continuation_submitter_provider=lambda _settings: request.app.state.operation_submitter,
    )


_GATE_COMMAND_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: DOCUMENTED_AUTH_401,
    404: DOCUMENTED_NOT_FOUND_404,
    409: DOCUMENTED_CONFLICT_409,
    422: DOCUMENTED_INVALID_COMMAND_422,
    503: DOCUMENTED_UNAVAILABLE_503,
}

_GATE_PATH = "/workspaces/{workspace_id}/tasks/{task_id}/owner-gates/{owner_gate_id}"


@router.post(
    _GATE_PATH + "/approve-implementation-authorization",
    response_model=ImplementationAuthorizationApprovalRead,
    operation_id="approve_implementation_authorization",
    responses=_GATE_COMMAND_RESPONSES,
)
def approve_implementation_authorization(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateDecisionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> ImplementationAuthorizationApprovalRead:
    """Approve the exact current implementation-authorization gate.

    One synchronous committed decision through the dedicated service: the
    exact current pending gate bound to the review-cleared plan revision
    resolves APPROVED with truthful OWNER provenance, the planning loop
    closes, and the Task moves to ``implementing`` under a rotated token —
    or a stale/conflicting command fails with its typed HTTP outcome and
    applies nothing. The response is the committed post-write snapshot plus
    the separately-typed follow-on delivery evidence:
    ``accepted_for_delivery``, ``known_refused``, or ``uncertain`` — a
    refused or uncertain continuation never fails or reverses the committed
    approval. Approval never certifies implementation completion.
    """
    settings: Settings = request.app.state.settings
    authorization = task_implementation_authorization.approve_implementation_authorization(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
    )
    submission = submit_authorized_implementation_after_approval(
        authorization,
        profile_id=profile.id,
        dependencies=_continuation_dependencies(request),
    )
    return ImplementationAuthorizationApprovalRead(
        task=_decision_snapshot_to_wire(authorization.task),
        owner_gate=_gate_resolution_to_wire(authorization.owner_gate),
        continuation_outcome=submission.outcome.value,
    )


@router.post(
    _GATE_PATH + "/approve-pr-authorization",
    response_model=PrAuthorizationApprovalRead,
    operation_id="approve_pr_authorization",
    responses=_GATE_COMMAND_RESPONSES,
)
def approve_pr_authorization(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateDecisionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> PrAuthorizationApprovalRead:
    """Approve publication of the exact gate head.

    One synchronous committed decision through the dedicated service: the
    exact current pending PR-authorization gate bound to the authorized
    committed head (before a canonical PR exists) resolves APPROVED with
    truthful OWNER provenance under a rotated token, while the Task stays
    ``waiting_for_owner`` — this approval is neither a transition nor a PR
    creation. The response is the committed post-write snapshot plus the
    separately-typed PR-composition continuation delivery evidence; a
    refused or uncertain continuation never fails or reverses the committed
    approval. Approval never certifies PR publication.
    """
    settings: Settings = request.app.state.settings
    authorization = task_pr_authorization.approve_pr_authorization(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
    )
    submission = submit_pr_composition_after_approval(
        authorization,
        profile_id=profile.id,
        dependencies=_continuation_dependencies(request),
    )
    return PrAuthorizationApprovalRead(
        task=_decision_snapshot_to_wire(authorization.task),
        owner_gate=_gate_resolution_to_wire(authorization.owner_gate),
        continuation_outcome=submission.outcome.value,
    )


@router.post(
    _GATE_PATH + "/approve-merge-decision",
    response_model=MergeDecisionOutcomeRead,
    operation_id="approve_merge_decision",
    responses=_GATE_COMMAND_RESPONSES,
)
def approve_merge_decision(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateDecisionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> MergeDecisionOutcomeRead:
    """Approve the exact current merge decision gate and command its merge.

    One synchronous Owner-accountable command through the dedicated merge
    service: the exact current pending merge-decision gate bound to the
    canonical PR and the Reviewer-accepted head resolves APPROVED, the
    canonical PR is reconciled authoritatively and the source issue proven
    open, and the exact-head merge runs under the approving Profile's own
    GitHub user-write authority — or a hard precondition failure maps to
    its typed HTTP outcome and applies nothing. The response maps the
    service's classified outcome kinds verbatim — every kind is a committed
    durable disposition, never blanket 202: ``completed`` confirms the
    GitHub-confirmed merge (with the committed terminalization facts;
    the mandatory archival is the terminal finalizer's follow-up, so
    ``archived_at`` can still be ``null``), ``retry_gate_installed`` installs
    the NEW pending exact-head gate, ``retry_authorized`` documents the
    durably authorized bounded retry, and the ``blocked_*`` kinds document
    the applied blocking condition. ``merge_commit_sha`` stays ``null``
    exactly when the merge was confirmed through authoritative
    reconciliation without that SHA. ``merge_rejection`` (issue #617)
    preserves the bounded, sanitized reason of a definitive GitHub merge
    rejection — including when a fresh retry gate is installed: the bounded
    refusal classification plus, where the fresh exact-head PR
    reconciliation observed GitHub's documented ``behind`` merge state, the
    branch-update support fact telling the Owner/Operator to update the
    branch (merge or rebase as appropriate) and finish the merge directly
    in GitHub. A refusal whose detail is unknown stays explicitly unknown
    and directs the Owner to the actual PR. A proven pre-delivery failure
    and an uncertain merge send carry no refusal evidence; uncertainty
    about the post-refusal reconciliation read does not erase a known
    refusal — a definitively refused merge whose follow-up reconciliation
    read failed returns ``blocked_uncertain`` with the refusal
    classification and no merge-state evidence or branch-update
    recommendation. Approval alone does not certify the merge: an
    uncertain outcome blocks.
    """
    settings: Settings = request.app.state.settings
    submitter: OperationSubmitter = request.app.state.operation_submitter
    outcome = task_merge_lifecycle.request_task_merge(
        get_database_pool(settings),
        resolve_github_app_client(settings),
        resolve_profile_user_token_resolver(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
        terminal_finalization_submission=F1TerminalFinalizationSubmission(submitter),
        retry_submission=F1AuthorizedRetrySubmission(lambda: submitter),
    )
    return MergeDecisionOutcomeRead(
        kind=outcome.kind.value,
        task=_decision_snapshot_to_wire(outcome.task),
        pull_request=_pull_request_to_wire(outcome.pull_request),
        terminalization=_terminalization_to_wire(outcome.task),
        retry_gate=(
            None if outcome.retry_gate is None else _gate_resolution_to_wire(outcome.retry_gate)
        ),
        task_block=(
            None if outcome.task_block is None else _block_summary_to_wire(outcome.task_block)
        ),
        merge_commit_sha=outcome.merge_commit_sha,
        retry_attempt=(
            None
            if outcome.retry_attempt is None
            else MergeRetryAttemptRead(
                id=outcome.retry_attempt.id,
                ordinal=outcome.retry_attempt.ordinal,
                due=outcome.retry_attempt.not_before,
                error_code=outcome.retry_attempt.error_code.value,
            )
        ),
        merge_rejection=(
            None
            if outcome.merge_rejection is None
            else MergeRejectionEvidenceRead(
                reason=outcome.merge_rejection.reason.value,
                merge_state_support=outcome.merge_rejection.merge_state_support,
            )
        ),
    )


# --- The Task-level Owner Abort and shared Cancel Task commands (issue #380) --


def _interrupt_outcomes_to_wire(
    outcomes: Any,
) -> list[TaskAbortInterruptOutcomeRead]:
    """Map the service's per-target Interrupt outcomes onto the #380 wire."""
    return [
        TaskAbortInterruptOutcomeRead(
            task_interrupt_intent_id=interrupt.task_interrupt_intent_id,
            workflow_role=interrupt.workflow_role.value,
            status=interrupt.status.value,
            detail=interrupt.detail,
        )
        for interrupt in outcomes
    ]


@router.post(
    "/workspaces/{workspace_id}/tasks/{task_id}/abort",
    response_model=TaskAbortOutcomeRead,
    operation_id="abort_task",
    responses=_GATE_COMMAND_RESPONSES,
)
def abort_task(
    workspace_id: UUID,
    task_id: UUID,
    command: TaskAbortCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> TaskAbortOutcomeRead:
    """Abort the Task's authorized active workflow activity with an Interrupt.

    One synchronous Owner-accountable command through the dedicated Owner
    Abort service: the exact current Task under its optimistic-concurrency
    token is blocked by the atomic ``OWNER_ABORT`` blocking composition (the
    ``owner_action_required`` TaskBlock, its pending ``OWNER_ABORT`` gate,
    and the one-shot exact-session Interrupt intents) BEFORE any runtime
    I/O, and the service derives the interruption targets from the Task's
    durable admitted-operation evidence — never a client-selected role
    list. The response projects the committed post-write snapshot plus each
    exact target's separately-typed dispatch facts: the
    committed Abort and the acknowledged or uncertain follow-on submissions
    are distinct facts, an acknowledged Interrupt is never settlement, and
    an already-``blocked`` Task aborts to the typed unresolved-interruption
    conflict. Subsequent state comes from the Task reads.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    outcome = task_abort.abort_task_activity_for_owner(
        pool,
        OwnerAbortInterruptDispatcher(pool),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=command.state_token,
    )
    return TaskAbortOutcomeRead(
        kind=outcome.kind.value,
        task=_decision_snapshot_to_wire(outcome.task),
        task_block=(
            None if outcome.task_block is None else _block_summary_to_wire(outcome.task_block)
        ),
        interrupt_outcomes=_interrupt_outcomes_to_wire(outcome.interrupt_outcomes),
    )


@router.post(
    "/workspaces/{workspace_id}/tasks/{task_id}/cancel",
    response_model=TaskCancellationOutcomeRead,
    operation_id="cancel_task",
    responses=_GATE_COMMAND_RESPONSES,
)
def cancel_task(
    workspace_id: UUID,
    task_id: UUID,
    command: TaskCancelCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> TaskCancellationOutcomeRead:
    """Cancel the Task from a current safely inactive state (the shared command).

    One synchronous Owner-accountable command through the unified Cancel
    service — the shared ``cancel_task`` command for both the Task-level
    offering and the current gate's menu, with no gate identifier: the
    service re-proves the exact current gate under the Task lock itself and
    the outstanding-work guards hold as established. The canonical PR facts
    are established before any irreversible mutation, and the guarded
    terminalization commits atomically (the exact current gate resolved with
    truthful OWNER provenance, the OPEN ReviewLoops closed, the one-shot
    PR-close obligation recorded when applicable). The response projects the
    committed post-write snapshot verbatim: a committed terminalization can
    truthfully coexist with a still ``null`` ``archived_at`` (the mandatory
    archival is the terminal finalizer's follow-up), and a canonical PR
    already confirmed merged routes to the shared completion instead of an
    Owner ``CANCELLED`` claim. Cancel does not mean Interrupt; subsequent
    state comes from the Task reads.
    """
    settings: Settings = request.app.state.settings
    submitter: OperationSubmitter = request.app.state.operation_submitter
    outcome = task_cancellation.cancel_task(
        get_database_pool(settings),
        resolve_github_app_client(settings),
        resolve_profile_user_token_resolver(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=command.state_token,
        terminal_finalization_submission=F1TerminalFinalizationSubmission(submitter),
    )
    return TaskCancellationOutcomeRead(
        kind=outcome.kind.value,
        task=_decision_snapshot_to_wire(outcome.task),
        terminalization=_terminalization_to_wire(outcome.task),
        owner_gate=(
            None if outcome.owner_gate is None else _gate_resolution_to_wire(outcome.owner_gate)
        ),
        closed_loops=[
            TaskClosedReviewLoopRead(
                id=loop.id,
                purpose=loop.purpose.value,
                status=loop.status.value,
                closed_at=loop.closed_at,
            )
            for loop in outcome.closed_loops
        ],
        pull_request=(
            None if outcome.pull_request is None else _pull_request_to_wire(outcome.pull_request)
        ),
        close_intent=(
            None
            if outcome.close_intent is None
            else TaskCloseIntentRead(
                id=outcome.close_intent.id,
                github_pr_id=outcome.close_intent.github_pr_id,
                github_pr_number=outcome.close_intent.github_pr_number,
                status=outcome.close_intent.status.value,
            )
        ),
    )


@router.post(
    "/workspaces/{workspace_id}/tasks/{task_id}/abandon",
    response_model=TaskAbandonOutcomeRead,
    operation_id="abandon_task",
    responses=_GATE_COMMAND_RESPONSES,
)
def abandon_task(
    workspace_id: UUID,
    task_id: UUID,
    command: TaskAbandonCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> TaskAbandonOutcomeRead:
    """Abandon the stranded planning Task under the Owner's decision (issue #575).

    One synchronous Owner-accountable command for exactly the stranded
    pre-implementation planning-revision shape: the Task's current
    ``BLOCK_RESOLUTION`` gate is bound to the ``runtime_delivery_uncertain``
    planning-revision block whose claimed send claim and correlated claimed
    receipt carry no acknowledged admission and no ordinary exit. The
    bounded run-activity inspection of both exact bound sessions (the
    status-only Hub ``run.list`` seam) is the release condition — an active
    or queued run, a failed consultation, or an inconclusive verdict refuses
    the abandonment without mutation. The explicit
    ``acknowledge_uncertain_delivery`` decision accepts the residual native
    execution and token-consumption risk without proving non-delivery and
    authorizes permanent workflow abandonment only: the guarded
    terminalization commits atomically (the exact current gate resolved with
    truthful OWNER provenance, the open ReviewLoops closed, the
    ``CANCELLED`` commitment) and the archive-only final finalization
    follows strictly after the commit — no checkout cleanup is dispatched
    for the abandoned attempt. The stranded claim, receipt, uncertainty, and
    costs are never re-statused and stay durable and auditable; subsequent
    state comes from the Task reads, and a fresh Task can start on the same
    issue after the archival releases it.
    """
    settings: Settings = request.app.state.settings
    observer = getattr(request.app.state, "detached_turn_observer", None)
    submitter: OperationSubmitter = request.app.state.operation_submitter
    outcome = task_owner_abandon.abandon_task(
        get_database_pool(settings),
        observer,
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=command.state_token,
        acknowledge_uncertain_delivery=command.acknowledge_uncertain_delivery,
        queue_wake=F1TaskQueueWakeSubmission(submitter),
    )
    return TaskAbandonOutcomeRead(
        kind=outcome.kind.value,
        task=_decision_snapshot_to_wire(outcome.task),
        terminalization=_terminalization_to_wire(outcome.task),
        owner_gate=(
            None if outcome.owner_gate is None else _gate_resolution_to_wire(outcome.owner_gate)
        ),
        closed_loops=[
            TaskClosedReviewLoopRead(
                id=loop.id,
                purpose=loop.purpose.value,
                status=loop.status.value,
                closed_at=loop.closed_at,
            )
            for loop in outcome.closed_loops
        ],
    )


# --- The exceptional OwnerGate action commands (G3d, issue #381) ----------------


def _presented_approval_gate_to_wire(outcome: IgnoredSourceChange) -> PresentedApprovalGateRead:
    """Map the interrupted boundary's re-presented approval gate onto the wire.

    Verbatim identity/type/status for the re-presented gate plus the
    boundary's exact bound subject: the bound PlanRevision for the
    implementation-authorization boundary, or the verified canonical branch
    and the GitHub-observed head SHA for the PR-authorization boundary. No
    action menu is projected here — menus stay the G2b read surface's
    current-context projection, never a command re-derivation.
    """
    presented: ImplementationGateOpened | PrAuthorizationGateOpened = outcome.presented
    if isinstance(presented, PrAuthorizationGateOpened):
        return PresentedApprovalGateRead(
            owner_gate=_gate_resolution_to_wire(presented.owner_gate),
            plan_revision_id=None,
            canonical_branch=presented.canonical_branch,
            verified_head_sha=presented.verified_head_sha,
        )
    return PresentedApprovalGateRead(
        owner_gate=_gate_resolution_to_wire(presented.owner_gate),
        plan_revision_id=presented.plan_revision.id,
        canonical_branch=None,
        verified_head_sha=None,
    )


@router.post(
    _GATE_PATH + "/ignore-source-change",
    response_model=OwnerGateIgnoreRead,
    operation_id="ignore_github_source_change",
    responses=_GATE_COMMAND_RESPONSES,
)
def ignore_github_source_change(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateActionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> OwnerGateIgnoreRead:
    """Ignore the exact observed GitHub issue change (the ``ignore`` action).

    One synchronous Owner-accountable command for the exact current pending
    ``GITHUB_ISSUE_CHANGE`` gate: the exact current gate and its sole
    unresolved ``github_source_changed`` block resolve APPROVED with
    truthful OWNER provenance, the Task's single source fingerprint is
    overwritten with the exact observed value the block carries (freshly
    re-proven against the authoritative GitHub issue by the service), and
    the interrupted implementation-authorization or PR-authorization
    approval boundary re-presents its existing approval gate in the same
    all-or-nothing commit. The response projects the service's committed
    post-write facts verbatim, and a refusal or failure applies nothing —
    the Task stays blocked at the pending gate, safe for a re-issued Ignore
    or the shared Cancel command. No continuation is submitted here: the
    re-presented approval gate is the committed handoff the Owner addresses
    next through the ordinary decision commands.
    """
    settings: Settings = request.app.state.settings
    outcome = task_source_change_ignore.ignore_github_source_change(
        get_database_pool(settings),
        resolve_github_app_client(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
    )
    return OwnerGateIgnoreRead(
        task=_decision_snapshot_to_wire(outcome.task),
        owner_gate=_gate_resolution_to_wire(outcome.resolved_owner_gate),
        task_block=_block_summary_to_wire(outcome.resolved_task_block),
        boundary=outcome.boundary.value,
        acknowledged_fingerprint=outcome.acknowledged_fingerprint,
        presented=_presented_approval_gate_to_wire(outcome),
    )


@router.post(
    _GATE_PATH + "/continue-cost-limit",
    response_model=OwnerGateContinueRead,
    operation_id="continue_task_after_cost_limit",
    responses=_GATE_COMMAND_RESPONSES,
)
def continue_task_after_cost_limit(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateActionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> OwnerGateContinueRead:
    """Refresh the spending allowance and reauthorize the work (the ``continue`` action).

    One synchronous Owner-accountable command for the exact current pending
    ``COST_LIMIT`` gate: the exact current gate resolves APPROVED with
    truthful OWNER provenance, its sole unresolved block resolves, and the
    guarded pre-block status restores under a rotated token carrying the
    refreshed effective cumulative spending threshold (latest retained
    known spend plus the frozen original budget) in the same atomic commit.
    The committed authorization then arranges the separately-typed one-shot
    original-session continuation submission: ``continuation_outcome`` is
    delivery evidence only — a refused or uncertain submission never fails
    or reverses the committed authorization — and the continuation's later
    outcome and operation settlement are new episodes the Task and
    pending-interaction reads own. HTTP success never implies a model
    result, and the settled gate and block are never reopened.
    """
    settings: Settings = request.app.state.settings
    outcome = task_owner_cost_continue.continue_task_after_cost_limit(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
    )
    submission = submit_task_session_resume_after_authorization(
        outcome,
        dependencies=_continuation_dependencies(request),
    )
    return OwnerGateContinueRead(
        task=_decision_snapshot_to_wire(outcome.task),
        owner_gate=_gate_resolution_to_wire(outcome.resolved_owner_gate),
        task_block=_block_summary_to_wire(outcome.resolved_task_block),
        effective_cost_threshold_usd=str(outcome.effective_cost_threshold_usd),
        continuation_outcome=submission.outcome.value,
    )


@router.post(
    _GATE_PATH + "/resume-abort",
    response_model=OwnerGateResumeRead,
    operation_id="resume_task_after_abort",
    responses=_GATE_COMMAND_RESPONSES,
)
def resume_task_after_abort(
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    command: OwnerGateActionCommand,
    request: Request,
    profile: AuthenticatedProfile,
) -> OwnerGateResumeRead:
    """Reauthorize the blocked work on its original session (the ``resume`` action).

    One synchronous Owner-accountable command for the exact current pending
    ``OWNER_ABORT`` gate or the exact current pending ``BLOCK_RESOLUTION``
    gate whose block positively evidences an unexpectedly interrupted turn:
    the exact current gate resolves APPROVED with truthful OWNER provenance,
    its sole unresolved block resolves, and the guarded pre-block status
    restores under a rotated token — with the service independently proving
    the exact interrupted session identities, the positive interruption
    evidence, the unique original operation/session routing, and no
    independently outstanding or uncertain runtime work. A blocked task
    whose block cannot prove a safe interrupted operation refuses the
    action without changing any workflow state; a displayed resume is an
    opportunity to ask, never a promise of continuation.
    The committed authorization then arranges the separately-typed one-shot
    original-session continuation submission: ``continuation_outcome`` is
    delivery evidence only — a refused or uncertain submission never fails
    or reverses the committed authorization — and the continuation's later
    outcome and operation settlement are new episodes the Task and
    pending-interaction reads own: the original gate and block remain
    resolved history and are never reopened, and HTTP success never implies
    a model result.
    """
    settings: Settings = request.app.state.settings
    outcome = task_owner_resume.resume_task_after_abort(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=command.state_token,
    )
    submission = submit_task_session_resume_after_authorization(
        outcome,
        dependencies=_continuation_dependencies(request),
    )
    return OwnerGateResumeRead(
        task=_decision_snapshot_to_wire(outcome.task),
        owner_gate=_gate_resolution_to_wire(outcome.resolved_owner_gate),
        task_block=_block_summary_to_wire(outcome.resolved_task_block),
        continuation_outcome=submission.outcome.value,
    )
