"""The C4 Governed engineering workflow MCP tool transport (issue #543).

The MCP projection of the approved 20-tool catalog onto the existing
authenticated application services — the issue read services (#546, #375),
the Task read/history/event services (#376, #377), the intake/Start/Abort/
Cancel services (#378, #380), the OwnerGate decision and exceptional action
services (#379, #381), and the Reviewer discussion, conversation and
telemetry projections (#339, #374). This is a parallel thin transport: it
never calls REST over HTTP, never queries persistence directly, never
duplicates workflow/eligibility or currentness rules, and never adds
authority — the shared Workspace-scoped services keep every authorization,
ownership, currentness and trust-boundary decision (their uniform not-found
vocabulary hides missing and foreign subjects), and every consequential
command is accountable to the authenticated Owner.

The complete serving-process command composition is preserved verbatim from
the REST routers: the implementation-authorization and PR-authorization
approvals submit their already-owned F1 continuations post-commit through
the serving process's operation-submitter seam, the Continue and Resume
authorizations submit the one-shot original-session continuation, the merge
and Cancel commands compose the F10/F12 submission seams, Start submits the
F11 queue wake, and the discussion admission runs the prepare → submit
sequence with the one-shot prepared-receipt release on a positively proven
refusal. Delivery evidence is always separately typed: a refused or
uncertain submission never fails or reverses a committed authorization.

The handlers resolve the caller's Profile only from the per-request verified
admission, run blocking service work off the event loop via
``asyncio.to_thread``, and project the REST wire semantics without importing
the FastAPI DTOs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from math import isfinite
from typing import Any
from uuid import UUID

from openorc.adapters.agent_runtime.telemetry import (
    RuntimeTelemetrySnapshot,
    TelemetryAvailability,
    TelemetryFact,
    TelemetryFreshness,
    TelemetryUsage,
)
from openorc.api.dependencies.github_app_client import resolve_github_app_client
from openorc.api.dependencies.github_user_flow import resolve_profile_user_token_resolver
from openorc.api.mcp.tools.catalog_workflow import WORKFLOW_CATALOG_TOOLS
from openorc.api.mcp.tools.transport import (
    ToolHandler,
    ToolLeaf,
    int_argument,
    iso,
    leaf_call_handler,
    optional_iso,
    optional_uuid,
    text_argument,
    uuid_argument,
)
from openorc.config import Settings
from openorc.domain.blocks import TaskBlock
from openorc.domain.detached_turns import TaskDetachedTurnReceipt
from openorc.domain.events import WorkflowEventActor, WorkflowEventType
from openorc.domain.executions import Execution
from openorc.domain.gates import OwnerGate
from openorc.domain.github_issues import (
    GitHubIssueLabel,
    GitHubIssueMilestone,
    GitHubIssueProjection,
    GitHubIssueUserRef,
)
from openorc.domain.intents import TaskInterruptIntent, TaskPullRequestCloseIntent, TaskResumeIntent
from openorc.domain.planning import PlanRevision
from openorc.domain.pull_requests import TaskPullRequest
from openorc.domain.reviews import ReviewIteration, ReviewLoop
from openorc.domain.runtime_requests import RuntimeRequest
from openorc.domain.send_claims import TaskRuntimeSendClaim
from openorc.domain.tasks import Task, TaskStatus
from openorc.persistence.pool import DatabasePool, get_database_pool
from openorc.services import (
    event_reads,
    github_issue_reads,
    task_abort,
    task_cancellation,
    task_history,
    task_implementation_authorization,
    task_intake,
    task_merge_lifecycle,
    task_owner_abandon,
    task_owner_cost_continue,
    task_owner_resume,
    task_owner_reviewer_discussion,
    task_pr_authorization,
    task_reads,
    task_source_change_ignore,
    task_start,
)
from openorc.services.cline_attachment import OwnerAbortInterruptDispatcher
from openorc.services.errors import (
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
)
from openorc.services.task_implementation_authorization import ImplementationGateOpened
from openorc.services.task_intake import (
    DependencyWarningKind,
    TaskDependencyAcknowledgement,
    TaskIntakeConfirmationRequired,
)
from openorc.services.task_pr_authorization import PrAuthorizationGateOpened
from openorc.services.task_reviewer_conversation_projection import (
    build_cline_reviewer_conversation_factory,
    project_task_reviewer_conversation,
)
from openorc.services.task_telemetry_projection import (
    TaskSessionTelemetry,
    build_cline_telemetry_factory,
    project_task_telemetry_snapshot,
)
from openorc.workers.invocation import (
    OperationDependencies,
    OperationInvocation,
    OperationKind,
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

__all__ = ["build_workflow_governance_tools"]


def _pool(settings: Settings) -> DatabasePool:
    """The leaf's own pool seam (deterministic tests patch this module)."""
    return get_database_pool(settings)


def _submitter(request: Any) -> Any:
    """The serving process's own submission seam (never caller-supplied)."""
    return request.app.state.operation_submitter


def _continuation_dependencies(settings: Settings, request: Any) -> OperationDependencies:
    """The continuation dependencies resolving this process's F1 submitter.

    The already-owned continuation helpers submit through the serving
    process's own submission seam — the bounded local executor in regular
    mode, the canonical queue submission in queue mode — resolved lazily
    inside the executing process, never in the tool call.
    """
    return OperationDependencies(
        settings=settings,
        database_pool_provider=lambda _settings: _pool(_settings),
        continuation_submitter_provider=lambda _settings: _submitter(request),
    )


def _decimal_text(value: Decimal | None) -> str | None:
    """Serialize an exact decimal USD value as its exact decimal string."""
    return None if value is None else format(value, "f")


# --- argument shaping (schema-validated, fail closed) ---------------------------


def _statuses_argument(arguments: Mapping[str, object]) -> tuple[TaskStatus, ...]:
    """The canonical status filter (default: every canonical status)."""
    raw = arguments.get("status")
    if raw is None:
        return tuple(TaskStatus)
    if not isinstance(raw, list) or not all(isinstance(value, str) for value in raw):
        raise InvalidCommandError("the status filter must use canonical TaskStatus values")
    try:
        return tuple(TaskStatus(value) for value in raw)
    except ValueError as error:
        raise InvalidCommandError(
            "the status filter must use canonical TaskStatus values"
        ) from error


def _archival_argument(arguments: Mapping[str, object], scope: str) -> str:
    """The archival filter, with the documented per-scope defaults.

    The issue attempt history includes archived attempts by default (all);
    the Workspace and Repository lists default to current attempts. The
    explicit argument always wins.
    """
    raw = arguments.get("archival")
    if raw is not None:
        if raw not in ("current", "archived", "all"):
            raise InvalidCommandError("the archival filter must be current, archived or all")
        return str(raw)
    return "all" if scope == "issue" else "current"


def _event_type_argument(arguments: Mapping[str, object]) -> WorkflowEventType | None:
    raw = arguments.get("event_type")
    if raw is None:
        return None
    try:
        return WorkflowEventType(text_argument(arguments, "event_type"))
    except ValueError as error:
        raise InvalidCommandError(
            "the event_type filter must be one canonical WorkflowEventType value"
        ) from error


def _actor_type_argument(arguments: Mapping[str, object]) -> WorkflowEventActor | None:
    raw = arguments.get("actor_type")
    if raw is None:
        return None
    try:
        return WorkflowEventActor(text_argument(arguments, "actor_type"))
    except ValueError as error:
        raise InvalidCommandError(
            "the actor_type filter must be one canonical WorkflowEventActor value"
        ) from error


def _datetime_argument(arguments: Mapping[str, object], name: str) -> datetime | None:
    """One timezone-aware instant bound; a naive timestamp is rejected."""
    raw = arguments.get(name)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise InvalidCommandError(f"{name} must be a timezone-aware instant")
    try:
        return datetime.fromisoformat(raw)
    except ValueError as error:
        raise InvalidCommandError(f"{name} must be a timezone-aware instant") from error


def _limit_argument(arguments: Mapping[str, object], default: int, maximum: int) -> int:
    raw = arguments.get("limit")
    if raw is None:
        return default
    limit = int_argument(arguments, "limit")
    if not 1 <= limit <= maximum:
        raise InvalidCommandError(f"the limit must be an integer between 1 and {maximum}")
    return limit


def _collections_argument(arguments: Mapping[str, object]) -> list[str] | None:
    raw = arguments.get("collections")
    if raw is None:
        return None
    if not isinstance(raw, list) or not all(isinstance(value, str) for value in raw):
        raise InvalidCommandError("the collections selection must be documented collection names")
    return raw


def _cursor_argument(arguments: Mapping[str, object]) -> str | None:
    raw = arguments.get("cursor")
    if raw is None:
        return None
    return text_argument(arguments, "cursor")


# --- projections (REST wire semantics without the FastAPI DTOs) -----------------


def _github_issue_user(user: GitHubIssueUserRef | None) -> dict[str, object] | None:
    return None if user is None else {"id": user.id, "login": user.login}


def _github_issue_label(label: GitHubIssueLabel) -> dict[str, object]:
    return {
        "id": label.id,
        "name": label.name,
        "color": label.color,
        "description": label.description,
    }


def _github_issue_milestone(milestone: GitHubIssueMilestone | None) -> dict[str, object] | None:
    if milestone is None:
        return None
    return {
        "id": milestone.id,
        "number": milestone.number,
        "title": milestone.title,
        "state": milestone.state,
        "html_url": milestone.html_url,
        "description": milestone.description,
        "due_on": optional_iso(milestone.due_on),
    }


def _github_issue_relations(
    item: github_issue_reads.RepositoryIssueListItem,
) -> tuple[None, None, None, None, None]:
    """Present the retained legacy relation fields as null/unavailable (issue #609).

    GitHub owns issue hierarchy and dependencies, so no relationship mirror
    is read or presented: the retained parent/sub_issues/blocked_by fields
    stay null with null totals — never stale edges, never invented empty
    observed sets — until issue #610 removes them from the tool schemas.
    """
    return None, None, None, None, None


def _github_issue_block(
    item: github_issue_reads.RepositoryIssueListItem, *, with_body: bool
) -> dict[str, object]:
    """Map one composed item to the GitHub block (the detail adds the body).

    Both read addresses project through this one mapping, so the UUID- and
    number-addressed reads emit the identical canonical detail read model.
    """
    projection = item.projection
    parent, sub_issues, sub_total, blocked_by, blocked_total = _github_issue_relations(item)
    block: dict[str, object] = {
        "id": projection.identity.github_issue_id,
        "number": projection.issue_number,
        "title": projection.title,
        "state": projection.state.value,
        "state_reason": projection.state_reason,
        "html_url": projection.html_url,
        "created_at": optional_iso(projection.provider_created_at),
        "updated_at": optional_iso(projection.provider_updated_at),
        "closed_at": optional_iso(projection.provider_closed_at),
        "user": _github_issue_user(projection.user),
        "labels": (
            None
            if projection.labels is None
            else [_github_issue_label(label) for label in projection.labels]
        ),
        "assignees": (
            None
            if projection.assignees is None
            else [_github_issue_user(assignee) for assignee in projection.assignees]
        ),
        "milestone": _github_issue_milestone(projection.milestone),
        "parent": parent,
        "sub_issues": sub_issues,
        "sub_issues_total": sub_total,
        "blocked_by": blocked_by,
        "blocked_by_total": blocked_total,
    }
    if with_body:
        block = {"body": projection.body, **block}
    return block


def _openorc_issue_block(
    item: github_issue_reads.RepositoryIssueListItem,
    *,
    workspace_id: UUID,
    repository_id: UUID,
) -> dict[str, object]:
    """Map the ownership-separated OpenOrc block: the canonical command
    address and the offered navigation, never granted authority."""
    projection = item.projection
    return {
        "id": str(projection.id),
        "workspace_id": str(workspace_id),
        "repository_id": str(repository_id),
        "current_task": (
            None
            if item.current_task is None
            else {"id": str(item.current_task.id), "status": item.current_task.status.value}
        ),
        "actions": ["create_task"] if item.create_task_action else [],
    }


def _issue_detail(
    detail: github_issue_reads.RepositoryIssueDetail,
    *,
    workspace_id: UUID,
    repository_id: UUID,
) -> dict[str, object]:
    return {
        "github": _github_issue_block(detail.item, with_body=True),
        "openorc": _openorc_issue_block(
            detail.item, workspace_id=workspace_id, repository_id=repository_id
        ),
    }


def _task_issue_summary(projection: GitHubIssueProjection) -> dict[str, object]:
    return {
        "id": projection.identity.github_issue_id,
        "number": projection.issue_number,
        "title": projection.title,
        "state": projection.state.value,
        "html_url": projection.html_url,
    }


def _task_pull_request(pull_request: TaskPullRequest) -> dict[str, object]:
    return {
        "id": pull_request.github_pr_id,
        "number": pull_request.github_pr_number,
        "title": pull_request.title,
        "body": pull_request.body,
        "html_url": pull_request.html_url,
        "user": (
            None
            if pull_request.user_id is None or pull_request.user_login is None
            else {"id": pull_request.user_id, "login": pull_request.user_login}
        ),
        "state": pull_request.state.value,
        "draft": pull_request.draft,
        "created_at": optional_iso(pull_request.provider_created_at),
        "updated_at": optional_iso(pull_request.provider_updated_at),
        "closed_at": optional_iso(pull_request.provider_closed_at),
        "merged_at": optional_iso(pull_request.merged_at),
        "head": {"ref": pull_request.head_ref, "sha": pull_request.head_sha},
        "base": {"ref": pull_request.base_ref, "sha": pull_request.base_sha},
        "mergeable": pull_request.mergeable,
        "merge_state_status": pull_request.merge_state_status,
        "mergeable_observed_at": optional_iso(pull_request.pr_mergeability_observed_at),
        "mergeable_head_sha": pull_request.pr_mergeability_head_sha,
    }


def _task_github_facts(item: task_reads.TaskSummaryItem) -> dict[str, object]:
    return {
        "issue": None if item.github_issue is None else _task_issue_summary(item.github_issue),
        "pull_request": (
            None if item.pull_request is None else _task_pull_request(item.pull_request)
        ),
    }


def _task_cost(cost: task_reads.TaskCostFacts) -> dict[str, object]:
    return {
        "retained_cost_usd": _decimal_text(cost.retained_cost_usd),
        "authorized_task_budget_usd": _decimal_text(cost.authorized_task_budget_usd),
        "effective_cost_threshold_usd": _decimal_text(cost.effective_cost_threshold_usd),
        "is_partial": cost.is_partial,
    }


def _task_gate_summary(
    summary: task_reads.TaskGateSummary | None,
) -> dict[str, object] | None:
    if summary is None:
        return None
    gate = summary.gate
    return {
        "id": str(gate.id),
        "gate_type": gate.gate_type.value,
        "status": gate.status.value,
        "actions": list(summary.actions),
    }


def _task_block_summary(
    summary: task_reads.TaskBlockSummary | None,
) -> dict[str, object] | None:
    if summary is None:
        return None
    block = summary.block
    return {
        "id": str(block.id),
        "reason": block.reason.value,
        "created_at": iso(block.created_at),
    }


def _task_terminalization(
    facts: task_reads.TaskTerminalizationFacts | None,
) -> dict[str, object] | None:
    if facts is None:
        return None
    return {
        "outcome": facts.outcome.value,
        "origin": facts.origin,
        "established_at": iso(facts.established_at),
    }


def _block_summary_wire(block: TaskBlock) -> dict[str, object]:
    """Map one applied TaskBlock onto the block summary shape."""
    return {
        "id": str(block.id),
        "reason": block.reason.value,
        "created_at": iso(block.created_at),
    }


def _terminalization_wire(task: Task) -> dict[str, object] | None:
    """Project the returned Task's committed terminalization facts."""
    facts = task_reads.terminalization_facts(task)
    if facts is None:
        return None
    return {
        "outcome": facts.outcome.value,
        "origin": facts.origin,
        "established_at": iso(facts.established_at),
    }


def _task_summary_block(item: task_reads.TaskSummaryItem) -> dict[str, object]:
    task = item.task
    return {
        "id": str(task.id),
        "workspace_id": str(task.workspace_id),
        "repository_id": str(task.repository_id),
        "status": task.status.value,
        "state_token": str(task.state_token),
        "task_pull_request_id": (None if item.pull_request is None else str(item.pull_request.id)),
        "cost": _task_cost(item.cost),
        "current_owner_gate": _task_gate_summary(item.current_gate),
        "current_block": _task_block_summary(item.current_block),
        "actions": list(item.actions),
        "queued_at": optional_iso(task.queued_at),
        "queue_position": item.queue_position,
        "created_at": iso(task.created_at),
        "updated_at": iso(task.updated_at),
        "archived_at": optional_iso(task.archived_at),
        "terminal_cause": None if task.terminal_cause is None else task.terminal_cause.value,
        "terminalization": _task_terminalization(task_reads.terminalization_facts(task)),
    }


def _task_list_item(item: task_reads.TaskSummaryItem) -> dict[str, object]:
    return {
        "github": _task_github_facts(item),
        "openorc": _task_summary_block(item),
    }


def _task_gate_detail(summary: task_reads.TaskGateSummary) -> dict[str, object]:
    gate = summary.gate
    return {
        "id": str(gate.id),
        "gate_type": gate.gate_type.value,
        "status": gate.status.value,
        "actions": list(summary.actions),
        "plan_revision_id": optional_uuid(gate.plan_revision_id),
        "subject_head_sha": gate.subject_head_sha,
        "task_pull_request_id": optional_uuid(gate.task_pull_request_id),
        "task_block_id": optional_uuid(gate.task_block_id),
        "created_at": iso(gate.created_at),
        "decided_at": optional_iso(gate.decided_at),
    }


def _task_block_detail(
    summary: task_reads.TaskBlockSummary | None,
) -> dict[str, object] | None:
    if summary is None:
        return None
    block = summary.block
    return {
        "id": str(block.id),
        "reason": block.reason.value,
        "created_at": iso(block.created_at),
        "context": dict(block.context),
        "resolved_at": optional_iso(block.resolved_at),
    }


def _task_plan(plan: PlanRevision | None) -> dict[str, object] | None:
    if plan is None:
        return None
    return {
        "id": str(plan.id),
        "revision_number": plan.revision_number,
        "content": plan.content,
        "repository_base_sha": plan.repository_base_sha,
        "created_at": iso(plan.created_at),
    }


def _execution_result(result: Mapping[str, object] | None) -> dict[str, object] | None:
    if result is None:
        return None
    status_value = result.get("status")
    branch_value = result.get("branch")
    summary_value = result.get("summary")
    changes_value = result.get("changes")
    validation_value = result.get("validation")
    notes_value = result.get("notes")
    return {
        "status": status_value if isinstance(status_value, str) else None,
        "branch": branch_value if isinstance(branch_value, str) else None,
        "summary": summary_value if isinstance(summary_value, str) else None,
        "changes": changes_value if isinstance(changes_value, list) else None,
        "validation": validation_value if isinstance(validation_value, list) else None,
        "notes": notes_value if isinstance(notes_value, str) else None,
    }


def _task_execution(facts: task_reads.TaskExecutionFacts) -> dict[str, object]:
    execution = facts.execution
    return {
        "id": str(execution.id),
        "execution_number": execution.execution_number,
        "status": execution.status.value,
        "producer_session_id": str(execution.producer_session_id),
        "review_iteration_id": optional_uuid(execution.review_iteration_id),
        "created_at": iso(execution.created_at),
        "updated_at": iso(execution.updated_at),
        "result": _execution_result(facts.result),
    }


def _task_session(facts: task_reads.TaskSessionFacts) -> dict[str, object]:
    session = facts.session
    return {
        "id": str(session.id),
        "role": session.role.value,
        "connection_id": str(session.connection_id),
        "lifecycle_status": session.lifecycle_status.value,
        "configured_provider": facts.configured_provider,
        "configured_model": facts.configured_model,
        "reported_provider": session.reported_provider,
        "reported_model": session.reported_model,
        "reported_runtime_version": session.reported_runtime_version,
        "retained_cost_usd": _decimal_text(session.retained_cost_usd),
        "cost_observed_at": optional_iso(session.cost_observed_at),
        "initialized_at": optional_iso(session.initialized_at),
        "ended_at": optional_iso(session.ended_at),
        "created_at": iso(session.created_at),
        "updated_at": iso(session.updated_at),
    }


def _review_iteration(
    facts: task_reads.TaskReviewIterationFacts,
) -> dict[str, object]:
    iteration = facts.iteration
    return {
        "id": str(iteration.id),
        "review_loop_id": str(iteration.review_loop_id),
        "iteration_number": iteration.iteration_number,
        "plan_revision_id": optional_uuid(iteration.plan_revision_id),
        "task_pull_request_id": optional_uuid(iteration.task_pull_request_id),
        "reviewed_head_sha": iteration.reviewed_head_sha,
        "outcome": None if iteration.outcome is None else iteration.outcome.value,
        "summary": iteration.summary,
        "findings": None if iteration.findings is None else list(iteration.findings),
        "decided_at": optional_iso(iteration.decided_at),
        "created_at": iso(iteration.created_at),
    }


def _review_loop(facts: task_reads.TaskReviewLoopFacts) -> dict[str, object]:
    loop = facts.loop
    return {
        "id": str(loop.id),
        "purpose": loop.purpose.value,
        "iteration_limit": loop.iteration_limit,
        "status": loop.status.value,
        "created_at": iso(loop.created_at),
        "closed_at": optional_iso(loop.closed_at),
        "iterations": [_review_iteration(iteration) for iteration in facts.presented_iterations],
        "iteration_total": facts.iteration_total,
        "iterations_bounded": facts.iterations_bounded,
    }


def _terminalization_detail(
    facts: task_reads.TaskTerminalizationFacts | None,
) -> dict[str, object] | None:
    if facts is None:
        return None
    return {
        "outcome": facts.outcome.value,
        "origin": facts.origin,
        "established_at": iso(facts.established_at),
        "cleanup_send_claimed_at": optional_iso(facts.cleanup_send_claimed_at),
        "cleanup_send_settled_at": optional_iso(facts.cleanup_send_settled_at),
    }


def _pending_interaction(interaction: Any) -> dict[str, object]:
    """Map one pending-interaction fact: the session identity and committed
    start instant are honestly absent until established (never ``'None'``),
    and the safe subject is the service's typed object projection."""
    return {
        "operation": interaction.operation,
        "role": interaction.role,
        "task_agent_session_id": optional_uuid(interaction.task_agent_session_id),
        "subject": dict(interaction.subject),
        "started_at": optional_iso(interaction.started_at),
    }


def _runtime_request(request: Any) -> dict[str, object]:
    return {
        "id": str(request.id),
        "kind": request.kind.value,
        "external_approval_id": request.external_approval_id,
        "status": request.status.value,
        "created_at": iso(request.created_at),
        "producer_session_id": optional_uuid(request.producer_session_id),
    }


def _receipt(receipt: Any) -> dict[str, object]:
    return {
        "id": str(receipt.id),
        "operation": receipt.operation.value,
        "original_attempt_kind": receipt.original_attempt_kind.value,
        "original_attempt_id": str(receipt.original_attempt_id),
        "status": receipt.status.value,
        "outcome": dict(receipt.outcome),
        "claimed_at": optional_iso(receipt.claimed_at),
        "admission_attempted_at": optional_iso(receipt.admission_attempted_at),
        "admitted_at": optional_iso(receipt.admitted_at),
        "settled_at": optional_iso(receipt.settled_at),
        "contradicted_at": optional_iso(receipt.contradicted_at),
    }


def _outstanding_intent(intent: Any) -> dict[str, object]:
    return {
        "id": str(intent.id),
        "kind": intent.kind,
        "status": intent.status,
        "created_at": iso(intent.created_at),
        "updated_at": iso(intent.updated_at),
    }


def _task_detail_block(detail: task_reads.TaskDetail) -> dict[str, object]:
    summary = detail.summary
    task = summary.task
    return {
        **_task_summary_block(summary),
        "current_owner_gate": (
            None if summary.current_gate is None else _task_gate_detail(summary.current_gate)
        ),
        "current_block": _task_block_detail(summary.current_block),
        "canonical_feature_branch": task.canonical_feature_branch,
        "current_plan": _task_plan(detail.current_plan),
        "sessions": [_task_session(facts) for facts in detail.sessions],
        "executions": [_task_execution(facts) for facts in detail.executions],
        "executions_total": detail.executions_total,
        "planning_bootstrap_stage": detail.planning_bootstrap_stage,
        "review_loops": [_review_loop(facts) for facts in detail.review_loops],
        "pending_runtime_interactions": [
            _pending_interaction(interaction) for interaction in detail.pending_runtime_interactions
        ],
        "pending_runtime_requests": [
            _runtime_request(request) for request in detail.pending_runtime_requests
        ],
        "pending_runtime_requests_total": detail.pending_runtime_requests_total,
        "outstanding_receipts": [_receipt(receipt) for receipt in detail.outstanding_receipts],
        "outstanding_receipts_total": detail.outstanding_receipts_total,
        "outstanding_intents": [
            _outstanding_intent(intent) for intent in detail.outstanding_intents
        ],
        "outstanding_intents_total": detail.outstanding_intents_total,
        # The detail's terminalization carries the cleanup-send evidence the
        # summary shape omits.
        "terminalization": _terminalization_detail(task_reads.terminalization_facts(task)),
    }


def _decision_snapshot(task: Task) -> dict[str, object]:
    """Map one authoritative post-write Task snapshot onto the decision wire.

    Verbatim over the service-returned snapshot — the exact facts the
    guarded write committed, including the Task's actual returned status and
    archived_at (a committed terminalization can coexist with a still-pending
    archival). No current-state re-derivation happens here.
    """
    return {
        "task_id": str(task.id),
        "workspace_id": str(task.workspace_id),
        "repository_id": str(task.repository_id),
        "github_issue_id": task.github_issue_id,
        "github_issue_number": task.github_issue_number,
        "status": task.status.value,
        "state_token": str(task.state_token),
        "created_at": iso(task.created_at),
        "updated_at": iso(task.updated_at),
        "archived_at": optional_iso(task.archived_at),
    }


def _command_snapshot(task: Task) -> dict[str, object]:
    """Map one authoritative post-write Task snapshot onto the command wire."""
    return {
        "task_id": str(task.id),
        "workspace_id": str(task.workspace_id),
        "repository_id": str(task.repository_id),
        "github_issue_id": task.github_issue_id,
        "github_issue_number": task.github_issue_number,
        "status": task.status.value,
        "state_token": str(task.state_token),
        "created_at": iso(task.created_at),
        "updated_at": iso(task.updated_at),
    }


def _start_snapshot(task: Task) -> dict[str, object]:
    return {
        **_command_snapshot(task),
        "queued_at": optional_iso(task.queued_at),
        "source_requirements_fingerprint": task.source_requirements_fingerprint,
        "authorized_task_budget_usd": _decimal_text(task.authorized_task_budget_usd),
    }


def _gate_resolution(gate: OwnerGate) -> dict[str, object]:
    """Map one service-returned OwnerGate onto its subject-facts wire shape.

    Verbatim identity/type/status/decided_at plus the exact bound subject
    form. Deliberately no action menu: menus are the get_task read's
    current-context projection, never a command re-derivation.
    """
    return {
        "id": str(gate.id),
        "gate_type": gate.gate_type.value,
        "status": gate.status.value,
        "decided_at": optional_iso(gate.decided_at),
        "plan_revision_id": optional_uuid(gate.plan_revision_id),
        "subject_head_sha": gate.subject_head_sha,
        "task_pull_request_id": optional_uuid(gate.task_pull_request_id),
    }


def _history_collection(collection: task_history.HistoryCollection) -> dict[str, object]:
    """Map one bounded history collection onto its typed item shapes.

    Historical domain records, not reconstructed audit events: a historical
    OwnerGate carries its decision record only — never an actionable menu.
    """
    items: list[object] = []
    for item in collection.items:
        if isinstance(item, PlanRevision):
            items.append(
                {
                    "id": str(item.id),
                    "revision_number": item.revision_number,
                    "content": item.content,
                    "repository_base_sha": item.repository_base_sha,
                    "created_at": iso(item.created_at),
                }
            )
        elif isinstance(item, ReviewLoop):
            items.append(
                {
                    "id": str(item.id),
                    "purpose": item.purpose.value,
                    "iteration_limit": item.iteration_limit,
                    "status": item.status.value,
                    "created_at": iso(item.created_at),
                    "closed_at": optional_iso(item.closed_at),
                }
            )
        elif isinstance(item, ReviewIteration):
            items.append(
                {
                    "id": str(item.id),
                    "review_loop_id": str(item.review_loop_id),
                    "iteration_number": item.iteration_number,
                    "plan_revision_id": optional_uuid(item.plan_revision_id),
                    "task_pull_request_id": optional_uuid(item.task_pull_request_id),
                    "reviewed_head_sha": item.reviewed_head_sha,
                    "outcome": None if item.outcome is None else item.outcome.value,
                    "summary": item.summary,
                    "findings": None if item.findings is None else list(item.findings),
                    "decided_at": optional_iso(item.decided_at),
                    "created_at": iso(item.created_at),
                }
            )
        elif isinstance(item, OwnerGate):
            items.append(
                {
                    "id": str(item.id),
                    "gate_type": item.gate_type.value,
                    "status": item.status.value,
                    "plan_revision_id": optional_uuid(item.plan_revision_id),
                    "subject_head_sha": item.subject_head_sha,
                    "task_pull_request_id": optional_uuid(item.task_pull_request_id),
                    "task_block_id": optional_uuid(item.task_block_id),
                    "decided_at": optional_iso(item.decided_at),
                    "created_at": iso(item.created_at),
                }
            )
        elif isinstance(item, Execution):
            items.append(
                {
                    "id": str(item.id),
                    "execution_number": item.execution_number,
                    "status": item.status.value,
                    "producer_session_id": str(item.producer_session_id),
                    "review_iteration_id": optional_uuid(item.review_iteration_id),
                    "created_at": iso(item.created_at),
                    "updated_at": iso(item.updated_at),
                    "result": (
                        None
                        if not isinstance(item.implementation_result, dict)
                        else _execution_result(item.implementation_result)
                    ),
                }
            )
        elif isinstance(item, TaskBlock):
            items.append(
                {
                    "id": str(item.id),
                    "reason": item.reason.value,
                    "context": dict(item.context),
                    "resolved_at": optional_iso(item.resolved_at),
                    "created_at": iso(item.created_at),
                }
            )
        elif isinstance(item, RuntimeRequest):
            items.append(
                {
                    "id": str(item.id),
                    "kind": item.kind.value,
                    "external_approval_id": item.external_approval_id,
                    "status": item.status.value,
                    "resolution": None if item.resolution is None else item.resolution.value,
                    "closed_at": optional_iso(item.closed_at),
                    "created_at": iso(item.created_at),
                    "producer_session_id": optional_uuid(item.producer_session_id),
                }
            )
        elif isinstance(item, (TaskInterruptIntent, TaskResumeIntent, TaskPullRequestCloseIntent)):
            items.append(
                {
                    "id": str(item.id),
                    "status": item.status.value,
                    "outcome": dict(item.outcome),
                    "created_at": iso(item.created_at),
                    "updated_at": iso(item.updated_at),
                }
            )
        elif isinstance(item, TaskDetachedTurnReceipt):
            items.append(_receipt(item))
        elif isinstance(item, TaskRuntimeSendClaim):
            items.append(
                {
                    "id": str(item.id),
                    "kind": item.kind.value,
                    "status": item.status.value,
                    "outcome": dict(item.outcome),
                    "claimed_at": optional_iso(item.claimed_at),
                    "settled_at": optional_iso(item.settled_at),
                }
            )
        else:  # pragma: no cover - the vocabulary is closed
            raise TypeError("unmapped history collection item")
    return {
        "name": collection.name,
        "items": items,
        "next_cursor": collection.next_cursor,
        "total": collection.total,
    }


def _workflow_event(event: event_reads.PublicWorkflowEvent) -> dict[str, object]:
    """Map one projected public event to its exact wire shape."""
    return {
        "id": str(event.id),
        "workspace_id": str(event.workspace_id),
        "task_id": optional_uuid(event.task_id),
        "event_type": event.event_type,
        "actor_type": event.actor_type,
        "actor_id": event.actor_id,
        "subject_type": event.subject_type,
        "subject_id": optional_uuid(event.subject_id),
        "context": dict(event.context),
        "created_at": iso(event.created_at),
    }


# --- transient runtime-read projections -----------------------------------------


def _unknown_fact() -> dict[str, object]:
    return {
        "availability": TelemetryAvailability.UNKNOWN.value,
        "freshness": TelemetryFreshness.UNKNOWN.value,
        "value": None,
    }


def _text_fact(fact: TelemetryFact[str]) -> dict[str, object]:
    value = fact.value
    if fact.availability is TelemetryAvailability.OBSERVED and not isinstance(value, str):
        # Defensive projection: an observed fact without its declared value
        # shape is honestly unknown, never guessed.
        return _unknown_fact()
    return {
        "availability": fact.availability.value,
        "freshness": fact.freshness.value,
        "value": value,
    }


def _count_fact(fact: TelemetryFact[int]) -> dict[str, object]:
    value = fact.value
    if fact.availability is TelemetryAvailability.OBSERVED and (
        not isinstance(value, int) or isinstance(value, bool)
    ):
        return _unknown_fact()
    return {
        "availability": fact.availability.value,
        "freshness": fact.freshness.value,
        "value": value,
    }


def _finite_number(value: object) -> int | float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not isfinite(value):
        return None
    return value


def _usage(usage: object) -> dict[str, object]:
    if not isinstance(usage, TelemetryUsage):
        return {
            "input_tokens": None,
            "output_tokens": None,
            "cache_read_tokens": None,
            "cache_write_tokens": None,
            "cost_usd": None,
        }
    return {
        "input_tokens": _finite_number(usage.input_tokens),
        "output_tokens": _finite_number(usage.output_tokens),
        "cache_read_tokens": _finite_number(usage.cache_read_tokens),
        "cache_write_tokens": _finite_number(usage.cache_write_tokens),
        "cost_usd": _finite_number(usage.cost_usd),
    }


def _usage_fact(fact: TelemetryFact[TelemetryUsage]) -> dict[str, object]:
    if fact.availability is TelemetryAvailability.OBSERVED and fact.value is None:
        return _unknown_fact()
    return {
        "availability": fact.availability.value,
        "freshness": fact.freshness.value,
        "value": _usage(fact.value),
    }


def _session_telemetry(entry: TaskSessionTelemetry) -> dict[str, object]:
    snapshot = entry.snapshot
    if snapshot is None or not isinstance(snapshot, RuntimeTelemetrySnapshot):
        return {
            "task_agent_session_id": str(entry.task_agent_session_id),
            "role": entry.role.value,
            "lifecycle_status": entry.lifecycle_status.value,
            "connectivity": _unknown_fact(),
            "health": _unknown_fact(),
            "work": _unknown_fact(),
            "root_usage": _unknown_fact(),
            "aggregate_usage": _unknown_fact(),
            "reported_provider": _unknown_fact(),
            "reported_model": _unknown_fact(),
            "context_window_tokens": _unknown_fact(),
            "context_used_tokens": _unknown_fact(),
        }
    return {
        "task_agent_session_id": str(entry.task_agent_session_id),
        "role": entry.role.value,
        "lifecycle_status": entry.lifecycle_status.value,
        "connectivity": _text_fact(snapshot.connectivity),
        "health": _text_fact(snapshot.health),
        "work": _text_fact(snapshot.work),
        "root_usage": _usage_fact(snapshot.root_usage),
        "aggregate_usage": _usage_fact(snapshot.aggregate_usage),
        "reported_provider": _text_fact(snapshot.reported_provider),
        "reported_model": _text_fact(snapshot.reported_model),
        "context_window_tokens": _count_fact(snapshot.context_window_tokens),
        "context_used_tokens": _count_fact(snapshot.context_used_tokens),
    }


# --- tool handlers (one per catalog entry, delegating to shared services) -------


async def _list_issues(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    repository_id = uuid_argument(arguments, "repository_id")
    state = arguments.get("state")
    if state is not None and state not in ("open", "closed", "all"):
        raise InvalidCommandError("state must be one of open, closed, all")
    items, next_cursor = await asyncio.to_thread(
        github_issue_reads.list_repository_issues_for_owner,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        repository_id=repository_id,
        state="open" if state is None else str(state),
        cursor=_cursor_argument(arguments),
    )
    # The exact authorized page of the addressed Repository, verbatim: the
    # owning service owns the bounded pagination and its opaque cursor.
    return {
        "items": [
            {
                "github": _github_issue_block(item, with_body=False),
                "openorc": _openorc_issue_block(
                    item, workspace_id=workspace_id, repository_id=repository_id
                ),
            }
            for item in items
        ],
        "next_cursor": next_cursor,
    }


async def _get_issue(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """Dispatch exclusively on the explicit lookup selector — never inferred.

    Both selectors resolve the identical canonical detail read model; the
    number is only an alternate read address and the internal projection
    UUID stays the canonical command identity.
    """
    workspace_id = uuid_argument(arguments, "workspace_id")
    repository_id = uuid_argument(arguments, "repository_id")
    if arguments.get("lookup_by") == "issue_id":
        detail = await asyncio.to_thread(
            github_issue_reads.get_repository_issue_for_owner,
            call.pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_id=uuid_argument(arguments, "issue_id"),
        )
    else:
        detail = await asyncio.to_thread(
            github_issue_reads.get_repository_issue_for_owner_by_number,
            call.pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=int_argument(arguments, "issue_number"),
        )
    return _issue_detail(detail, workspace_id=workspace_id, repository_id=repository_id)


async def _list_tasks(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """Dispatch exclusively on the explicit scope — never widened."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    statuses = _statuses_argument(arguments)
    scope = arguments.get("scope")

    def page() -> tuple[list[task_reads.TaskSummaryItem], str | None]:
        if scope == "workspace":
            return task_reads.list_workspace_tasks_for_owner(
                call.pool,
                profile_id=call.profile_id,
                workspace_id=workspace_id,
                statuses=statuses,
                archival=_archival_argument(arguments, "workspace"),
                cursor=_cursor_argument(arguments),
            )
        if scope == "repository":
            return task_reads.list_repository_tasks_for_owner(
                call.pool,
                profile_id=call.profile_id,
                workspace_id=workspace_id,
                repository_id=uuid_argument(arguments, "repository_id"),
                statuses=statuses,
                archival=_archival_argument(arguments, "repository"),
                cursor=_cursor_argument(arguments),
            )
        if scope == "issue":
            return task_reads.list_issue_tasks_for_owner(
                call.pool,
                profile_id=call.profile_id,
                workspace_id=workspace_id,
                repository_id=uuid_argument(arguments, "repository_id"),
                issue_id=uuid_argument(arguments, "issue_id"),
                statuses=statuses,
                archival=_archival_argument(arguments, "issue"),
                cursor=_cursor_argument(arguments),
            )
        raise InvalidCommandError("the scope must be workspace, repository or issue")

    items, next_cursor = await asyncio.to_thread(page)
    return {"items": [_task_list_item(item) for item in items], "next_cursor": next_cursor}


async def _get_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    detail = await asyncio.to_thread(
        task_reads.get_task_for_owner,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
    )
    return {
        "github": _task_github_facts(detail.summary),
        "openorc": _task_detail_block(detail),
    }


async def _get_task_history(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    history = await asyncio.to_thread(
        task_history.list_task_history_for_owner,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        collections=_collections_argument(arguments),
        cursor=_cursor_argument(arguments),
        limit=_limit_argument(arguments, task_history.HISTORY_COLLECTION_PAGE_LIMIT, 200),
    )
    return {
        "task_id": str(history.task_id),
        "collections": [_history_collection(collection) for collection in history.collections],
    }


async def _list_workflow_events(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """The complete existing audit vocabulary through the service's safe
    public projection — the historical query, never a notification feed and
    never an MCP-specific filter."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    event_type = _event_type_argument(arguments)
    actor_type = _actor_type_argument(arguments)
    from_created_at = _datetime_argument(arguments, "from")
    to_created_at = _datetime_argument(arguments, "to")
    cursor = _cursor_argument(arguments)
    limit = _limit_argument(
        arguments, event_reads.EVENT_PAGE_LIMIT, event_reads.EVENT_PAGE_LIMIT_MAX
    )
    if arguments.get("scope") == "task":
        events, next_cursor = await asyncio.to_thread(
            event_reads.list_task_events_for_owner,
            call.pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            task_id=uuid_argument(arguments, "task_id"),
            event_type=event_type,
            actor_type=actor_type,
            from_created_at=from_created_at,
            to_created_at=to_created_at,
            cursor=cursor,
            limit=limit,
        )
    else:
        events, next_cursor = await asyncio.to_thread(
            event_reads.list_workspace_events_for_owner,
            call.pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            event_type=event_type,
            actor_type=actor_type,
            from_created_at=from_created_at,
            to_created_at=to_created_at,
            cursor=cursor,
            limit=limit,
        )
    return {"items": [_workflow_event(event) for event in events], "next_cursor": next_cursor}


async def _get_task_reviewer_conversation(
    call: Any, arguments: dict[str, object]
) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")

    def project() -> Any:
        pool = call.pool
        factory = build_cline_reviewer_conversation_factory(
            pool, workspace_id=workspace_id, task_id=task_id
        )
        return project_task_reviewer_conversation(
            pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            reviewer_runtime_factory=factory,
        )

    projection = await asyncio.to_thread(project)
    return {
        "task_id": str(projection.task_id),
        "reviewer_session_id": str(projection.reviewer_session_id),
        "messages": [
            {"index": message.index, "kind": message.kind, "text": message.text}
            for message in projection.messages
        ],
    }


async def _get_task_telemetry(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")

    def project() -> Any:
        pool = call.pool
        factory = build_cline_telemetry_factory(pool, workspace_id=workspace_id, task_id=task_id)
        return project_task_telemetry_snapshot(
            pool,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            telemetry_runtime_factory=factory,
        )

    projection = await asyncio.to_thread(project)
    return {
        "task_id": str(projection.task_id),
        "sessions": [_session_telemetry(entry) for entry in projection.sessions],
    }


async def _get_owner_gate_discussion_status(
    call: Any, arguments: dict[str, object]
) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    status = await asyncio.to_thread(
        task_owner_reviewer_discussion.get_owner_gate_discussion_status,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
    )
    if status is None:
        raise NotFoundError("the addressed owner gate has no discussion exchange in this workspace")
    return {
        "receipt_id": str(status.receipt_id),
        "status": status.status.value,
        "claimed_at": iso(status.claimed_at),
        "admission_attempted_at": optional_iso(status.admission_attempted_at),
        "admitted_at": optional_iso(status.admitted_at),
        "settled_at": optional_iso(status.settled_at),
        "outcome_label": status.outcome_label,
    }


def _dependency_acknowledgement_argument(
    arguments: dict[str, object],
) -> TaskDependencyAcknowledgement | None:
    """The optional typed dependency acknowledgement, validated fail closed."""
    raw = arguments.get("dependencies_acknowledgement")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise InvalidCommandError("dependencies_acknowledgement must be an object")
    kind = raw.get("kind")
    if kind not in ("outstanding", "unknown"):
        raise InvalidCommandError(
            "the dependency acknowledgement kind must be 'outstanding' or 'unknown'"
        )
    count = raw.get("outstanding_count")
    if kind == "outstanding":
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise InvalidCommandError(
                "an outstanding dependency acknowledgement must carry the "
                "positive outstanding count"
            )
        return TaskDependencyAcknowledgement(
            kind=DependencyWarningKind.OUTSTANDING, outstanding_count=count
        )
    if count is not None:
        raise InvalidCommandError("an unknown dependency acknowledgement must not carry a count")
    return TaskDependencyAcknowledgement(kind=DependencyWarningKind.UNKNOWN)


async def _create_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """Intake the exact existing issue when the backend eligibility holds.

    The offered create_task action is navigation, never authorization: the
    service freshly re-proves the exact authority and the hard eligibility,
    and a concurrent duplicate converges onto the existing current Task.
    Issue #609: a positive outstanding dependency count or an explicitly
    unknown dependency status — without a matching acknowledgement — is the
    structured ``confirmation_required`` advisory decision (no Task, no
    durable state); the Operator informs the Owner or acts under explicit
    delegated authority and re-invokes with the matching acknowledgement,
    never auto-confirming a warning from OAuth consent alone.
    """
    workspace_id = uuid_argument(arguments, "workspace_id")
    repository_id = uuid_argument(arguments, "repository_id")
    issue_id = uuid_argument(arguments, "issue_id")
    settings: Settings = call.settings
    intake = await asyncio.to_thread(
        task_intake.intake_repository_task_for_issue_projection_for_owner,
        call.pool,
        resolve_github_app_client(settings),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        repository_id=repository_id,
        issue_id=issue_id,
        dependencies_acknowledgement=_dependency_acknowledgement_argument(arguments),
    )
    if isinstance(intake, TaskIntakeConfirmationRequired):
        warning = intake.warning
        return {
            "outcome": "confirmation_required",
            "warning": warning.kind.value,
            "outstanding_count": warning.outstanding_count,
            "issue_html_url": warning.issue_html_url,
        }
    return {
        "outcome": "task_created",
        "task": _command_snapshot(intake.task),
        "created": intake.created,
    }


async def _start_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    settings: Settings = call.settings
    outcome = await asyncio.to_thread(
        task_start.start_task_for_owner,
        call.pool,
        resolve_github_app_client(settings),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
        # The F11 queue wake submits through this serving process's own
        # operation seam, exactly like the REST router; the committed queue
        # entry never depends on the wake outcome.
        queue_wake=F1TaskQueueWakeSubmission(_submitter(call.request)),
    )
    return {
        "task": _start_snapshot(outcome.task),
        "queue_wake_outcome": (
            None if outcome.queue_wake_outcome is None else outcome.queue_wake_outcome.value
        ),
    }


async def _abort_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    pool = call.pool
    outcome = await asyncio.to_thread(
        task_abort.abort_task_activity_for_owner,
        pool,
        OwnerAbortInterruptDispatcher(pool),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
    )
    return {
        "kind": outcome.kind.value,
        "task": _decision_snapshot(outcome.task),
        "task_block": (
            None if outcome.task_block is None else _block_summary_wire(outcome.task_block)
        ),
        "interrupt_outcomes": [
            {
                "task_interrupt_intent_id": str(interrupt.task_interrupt_intent_id),
                "workflow_role": interrupt.workflow_role.value,
                "status": interrupt.status.value,
                "detail": interrupt.detail,
            }
            for interrupt in outcome.interrupt_outcomes
        ],
    }


async def _cancel_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    settings: Settings = call.settings
    outcome = await asyncio.to_thread(
        task_cancellation.cancel_task,
        call.pool,
        resolve_github_app_client(settings),
        resolve_profile_user_token_resolver(settings),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
        # The F10 terminal-finalization seam submits through this serving
        # process's own operation seam, exactly like the REST router.
        terminal_finalization_submission=F1TerminalFinalizationSubmission(_submitter(call.request)),
    )
    return {
        "kind": outcome.kind.value,
        "task": _decision_snapshot(outcome.task),
        "terminalization": _terminalization_wire(outcome.task),
        "owner_gate": (
            None if outcome.owner_gate is None else _gate_resolution(outcome.owner_gate)
        ),
        "closed_loops": [
            {
                "id": str(loop.id),
                "purpose": loop.purpose.value,
                "status": loop.status.value,
                "closed_at": optional_iso(loop.closed_at),
            }
            for loop in outcome.closed_loops
        ],
        "pull_request": (
            None if outcome.pull_request is None else _task_pull_request(outcome.pull_request)
        ),
        "close_intent": (
            None
            if outcome.close_intent is None
            else {
                "id": str(outcome.close_intent.id),
                "github_pr_id": outcome.close_intent.github_pr_id,
                "github_pr_number": outcome.close_intent.github_pr_number,
                "status": outcome.close_intent.status.value,
            }
        ),
    }


async def _abandon_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """The controlled abandonment of the exact stranded planning Task (#575).

    The serving process's own detached-turn observation host is the bounded
    run-activity inspection seam; an unwired or unstarted host is the typed
    unavailable-inspection refusal, never a fabricated no-activity verdict.
    """
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    observer = getattr(call.request.app.state, "detached_turn_observer", None)
    outcome = await asyncio.to_thread(
        task_owner_abandon.abandon_task,
        call.pool,
        observer,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
        acknowledge_uncertain_delivery=bool(arguments["acknowledge_uncertain_delivery"]),
        queue_wake=F1TaskQueueWakeSubmission(_submitter(call.request)),
    )
    return {
        "kind": outcome.kind.value,
        "task": _decision_snapshot(outcome.task),
        "terminalization": _terminalization_wire(outcome.task),
        "owner_gate": (
            None if outcome.owner_gate is None else _gate_resolution(outcome.owner_gate)
        ),
        "closed_loops": [
            {
                "id": str(loop.id),
                "purpose": loop.purpose.value,
                "status": loop.status.value,
                "closed_at": optional_iso(loop.closed_at),
            }
            for loop in outcome.closed_loops
        ],
    }


async def _resume_task(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """The guarded authorization and its required post-commit continuation
    submission run inside ONE off-event-loop callable, exactly like the
    synchronous REST handler: a client request cancellation while awaiting
    must never leave the committed authorization without its continuation."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    expected_state_token = uuid_argument(arguments, "state_token")
    profile_id = call.profile_id
    pool = call.pool
    dependencies = _continuation_dependencies(call.settings, call.request)

    def authorize_and_submit() -> dict[str, object]:
        outcome = task_owner_resume.resume_task_after_abort(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=owner_gate_id,
            expected_state_token=expected_state_token,
        )
        submission = submit_task_session_resume_after_authorization(
            outcome,
            dependencies=dependencies,
        )
        return {
            "task": _decision_snapshot(outcome.task),
            "owner_gate": _gate_resolution(outcome.resolved_owner_gate),
            "task_block": _block_summary_wire(outcome.resolved_task_block),
            "continuation_outcome": submission.outcome.value,
        }

    return await asyncio.to_thread(authorize_and_submit)


async def _continue_task_after_cost_limit(
    call: Any, arguments: dict[str, object]
) -> dict[str, object]:
    """The guarded authorization and its required post-commit continuation
    submission run inside ONE off-event-loop callable (see resume_task)."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    expected_state_token = uuid_argument(arguments, "state_token")
    profile_id = call.profile_id
    pool = call.pool
    dependencies = _continuation_dependencies(call.settings, call.request)

    def authorize_and_submit() -> dict[str, object]:
        outcome = task_owner_cost_continue.continue_task_after_cost_limit(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=owner_gate_id,
            expected_state_token=expected_state_token,
        )
        submission = submit_task_session_resume_after_authorization(
            outcome,
            dependencies=dependencies,
        )
        return {
            "task": _decision_snapshot(outcome.task),
            "owner_gate": _gate_resolution(outcome.resolved_owner_gate),
            "task_block": _block_summary_wire(outcome.resolved_task_block),
            "effective_cost_threshold_usd": format(outcome.effective_cost_threshold_usd, "f"),
            "continuation_outcome": submission.outcome.value,
        }

    return await asyncio.to_thread(authorize_and_submit)


async def _authorize_implementation(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """The committed approval and its already-owned E5→E6 F1 continuation
    submission run inside ONE off-event-loop callable (see resume_task): the
    delivery evidence is separately typed and never reverses the approval."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    expected_state_token = uuid_argument(arguments, "state_token")
    profile_id = call.profile_id
    pool = call.pool
    dependencies = _continuation_dependencies(call.settings, call.request)

    def approve_and_submit() -> dict[str, object]:
        authorization = task_implementation_authorization.approve_implementation_authorization(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=owner_gate_id,
            expected_state_token=expected_state_token,
        )
        submission = submit_authorized_implementation_after_approval(
            authorization,
            profile_id=profile_id,
            dependencies=dependencies,
        )
        return {
            "task": _decision_snapshot(authorization.task),
            "owner_gate": _gate_resolution(authorization.owner_gate),
            "continuation_outcome": submission.outcome.value,
        }

    return await asyncio.to_thread(approve_and_submit)


async def _authorize_pr_publication(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    """The committed approval and its already-owned E7→E8 F1 continuation
    submission run inside ONE off-event-loop callable (see resume_task)."""
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    expected_state_token = uuid_argument(arguments, "state_token")
    profile_id = call.profile_id
    pool = call.pool
    dependencies = _continuation_dependencies(call.settings, call.request)

    def approve_and_submit() -> dict[str, object]:
        authorization = task_pr_authorization.approve_pr_authorization(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task_id,
            owner_gate_id=owner_gate_id,
            expected_state_token=expected_state_token,
        )
        submission = submit_pr_composition_after_approval(
            authorization,
            profile_id=profile_id,
            dependencies=dependencies,
        )
        return {
            "task": _decision_snapshot(authorization.task),
            "owner_gate": _gate_resolution(authorization.owner_gate),
            "continuation_outcome": submission.outcome.value,
        }

    return await asyncio.to_thread(approve_and_submit)


async def _approve_and_merge_pr(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    settings: Settings = call.settings
    submitter = _submitter(call.request)
    outcome = await asyncio.to_thread(
        task_merge_lifecycle.request_task_merge,
        call.pool,
        resolve_github_app_client(settings),
        resolve_profile_user_token_resolver(settings),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
        terminal_finalization_submission=F1TerminalFinalizationSubmission(submitter),
        retry_submission=F1AuthorizedRetrySubmission(lambda: submitter),
    )
    return {
        "kind": outcome.kind.value,
        "task": _decision_snapshot(outcome.task),
        "pull_request": (
            None if outcome.pull_request is None else _task_pull_request(outcome.pull_request)
        ),
        "terminalization": _terminalization_wire(outcome.task),
        "retry_gate": (
            None if outcome.retry_gate is None else _gate_resolution(outcome.retry_gate)
        ),
        "task_block": (
            None if outcome.task_block is None else _block_summary_wire(outcome.task_block)
        ),
        "merge_commit_sha": outcome.merge_commit_sha,
        "retry_attempt": (
            None
            if outcome.retry_attempt is None
            else {
                "id": str(outcome.retry_attempt.id),
                "ordinal": outcome.retry_attempt.ordinal,
                "due": iso(outcome.retry_attempt.not_before),
                "error_code": outcome.retry_attempt.error_code.value,
            }
        ),
        "merge_rejection": (
            None
            if outcome.merge_rejection is None
            else {
                "reason": outcome.merge_rejection.reason.value,
                "merge_state_support": outcome.merge_rejection.merge_state_support,
            }
        ),
    }


async def _ignore_github_source_change(
    call: Any, arguments: dict[str, object]
) -> dict[str, object]:
    workspace_id = uuid_argument(arguments, "workspace_id")
    task_id = uuid_argument(arguments, "task_id")
    owner_gate_id = uuid_argument(arguments, "owner_gate_id")
    settings: Settings = call.settings
    outcome = await asyncio.to_thread(
        task_source_change_ignore.ignore_github_source_change,
        call.pool,
        resolve_github_app_client(settings),
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        expected_state_token=uuid_argument(arguments, "state_token"),
    )
    presented: ImplementationGateOpened | PrAuthorizationGateOpened = outcome.presented
    if isinstance(presented, PrAuthorizationGateOpened):
        presented_wire: dict[str, object] = {
            "owner_gate": _gate_resolution(presented.owner_gate),
            "plan_revision_id": None,
            "canonical_branch": presented.canonical_branch,
            "verified_head_sha": presented.verified_head_sha,
        }
    else:
        presented_wire = {
            "owner_gate": _gate_resolution(presented.owner_gate),
            "plan_revision_id": str(presented.plan_revision.id),
            "canonical_branch": None,
            "verified_head_sha": None,
        }
    # No continuation is submitted here: the re-presented approval gate is
    # the committed handoff the Owner addresses next.
    return {
        "task": _decision_snapshot(outcome.task),
        "owner_gate": _gate_resolution(outcome.resolved_owner_gate),
        "task_block": _block_summary_wire(outcome.resolved_task_block),
        "boundary": outcome.boundary.value,
        "acknowledged_fingerprint": outcome.acknowledged_fingerprint,
        "presented": presented_wire,
    }


def _send_discussion_sync(
    pool: DatabasePool,
    submitter: Any,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    task_id: UUID,
    owner_gate_id: UUID,
    message: str,
) -> dict[str, object]:
    """The split Owner-facing discussion seam, composed exactly like the
    REST router: synchronous authorization preflight, the gate-bound
    prepared receipt, the operation submission through this serving
    process's own seam, and the one-shot prepared-receipt release on a
    positively proven refusal."""
    prepared = task_owner_reviewer_discussion.prepare_owner_reviewer_discussion(
        pool,
        profile_id=profile_id,
        workspace_id=workspace_id,
        task_id=task_id,
        owner_gate_id=owner_gate_id,
        message=message,
    )
    invocation = OperationInvocation(
        kind=OperationKind.TASK_OWNER_REVIEWER_DISCUSSION,
        payload=TaskOwnerReviewerDiscussionPayload(
            task=TaskScope(
                workspace_id=str(workspace_id),
                task_id=str(task_id),
                role=WorkflowRoleRef.REVIEWER,
            ),
            profile_id=str(profile_id),
            owner_gate_id=str(owner_gate_id),
            receipt_id=str(prepared.receipt.id),
            message=message,
        ),
    )
    result = submitter.submit(invocation)
    if result.outcome is SubmissionOutcome.ACCEPTED_FOR_DELIVERY:
        # Transport acceptance only — never execution, delivery, or a reply.
        return {
            "receipt_id": str(prepared.receipt.id),
            "owner_gate_id": str(owner_gate_id),
            "reviewer_session_id": str(prepared.reviewer_session.id),
            "task_id": str(task_id),
            "status": prepared.receipt.status.value,
            "claimed_at": optional_iso(prepared.receipt.claimed_at),
        }
    if result.outcome is SubmissionOutcome.KNOWN_REFUSED:
        # A positively refused submission means no worker will ever run: the
        # prepared receipt is released through the one-shot refusal
        # transition, and the response is the honest failure.
        task_owner_reviewer_discussion.release_prepared_discussion_receipt(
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
    # the receipt stays conservatively claimed, OpenOrc never blindly
    # re-submits, and the status projection remains the Owner-visible truth.
    raise ExternalOperationUncertainError(
        "the outcome of the discussion admission submission is unknown; the "
        "prepared receipt stays conservatively claimed and the status "
        "projection reports whether the admission was delivered"
    )


async def _send_owner_gate_discussion_message(
    call: Any, arguments: dict[str, object]
) -> dict[str, object]:
    return await asyncio.to_thread(
        _send_discussion_sync,
        call.pool,
        _submitter(call.request),
        profile_id=call.profile_id,
        workspace_id=uuid_argument(arguments, "workspace_id"),
        task_id=uuid_argument(arguments, "task_id"),
        owner_gate_id=uuid_argument(arguments, "owner_gate_id"),
        message=text_argument(arguments, "message"),
    )


# --- the exact catalog dispatch table -------------------------------------------

_HANDLERS: dict[str, ToolHandler] = {
    "list_issues": _list_issues,
    "get_issue": _get_issue,
    "list_tasks": _list_tasks,
    "get_task": _get_task,
    "get_task_history": _get_task_history,
    "list_workflow_events": _list_workflow_events,
    "get_task_reviewer_conversation": _get_task_reviewer_conversation,
    "get_task_telemetry": _get_task_telemetry,
    "get_owner_gate_discussion_status": _get_owner_gate_discussion_status,
    "send_owner_gate_discussion_message": _send_owner_gate_discussion_message,
    "create_task": _create_task,
    "start_task": _start_task,
    "abort_task": _abort_task,
    "cancel_task": _cancel_task,
    "abandon_task": _abandon_task,
    "resume_task": _resume_task,
    "continue_task_after_cost_limit": _continue_task_after_cost_limit,
    "authorize_implementation": _authorize_implementation,
    "authorize_pr_publication": _authorize_pr_publication,
    "approve_and_merge_pr": _approve_and_merge_pr,
    "ignore_github_source_change": _ignore_github_source_change,
}


def build_workflow_governance_tools(settings: Settings) -> ToolLeaf:
    """Build the C4 leaf's contribution for one serving-process composition.

    ``settings`` is deployment configuration (never caller-supplied
    material); the pool resolves through the leaf's module-level seam per
    call, and every submission seam resolves from the verified request's
    serving process per call.
    """
    return ToolLeaf(
        catalog=WORKFLOW_CATALOG_TOOLS,
        on_call_tool=leaf_call_handler(WORKFLOW_CATALOG_TOOLS, _HANDLERS, settings, _pool),
    )
