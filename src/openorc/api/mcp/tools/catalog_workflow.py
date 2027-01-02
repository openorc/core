"""The approved C4 tool catalog for the Core MCP server (issue #543).

The exact 20-tool AX catalog assigned to the Governed engineering workflow
leaf, expressed as native SDK ``Tool`` advertisements: every entry carries
its exact scoped identifier, a human-readable title, a self-contained
description (prerequisites and follow-ups named by exact registered tool
names), a typed ``inputSchema``/``outputSchema``, and explicit standard
annotations reflecting the tool's actual effects. No production
placeholders, no synthetic capabilities, and no general executor: the leaf
extends the composed catalog with this module without redefining the C2/C3
ones, and there is no tool outside the approved assignment.

The input/output schemas are the contract the MCP layer validates and
projects against — the semantics stay the shared services'. Projections
mirror the established REST wire shapes (the ownership-separated issue and
Task read models, the state-token command bodies, and the separately-typed
delivery evidence) without importing the FastAPI DTOs. Offered actions and
gate menus guide navigation only — they never grant authority; the exact
current ``state_token`` from ``get_task`` is the required concurrency
credential of every consequential command.

``list_workflow_events`` exposes the complete existing WorkflowEvent audit
vocabulary through the owning service's established safe public projection —
it is the historical query, not the C5 MCP Events notification catalog, and
it introduces no MCP-specific filtering.
"""

from __future__ import annotations

from collections.abc import Mapping

from mcp_types import Tool

from openorc.api.mcp.tools.transport import (
    DATE_TIME_FIELD,
    INT_FIELD,
    TEXT_FIELD,
    UUID_FIELD,
    object_schema,
    tool_annotations,
)
from openorc.domain.tasks import TaskStatus
from openorc.services.event_reads import EVENT_PAGE_LIMIT_MAX
from openorc.services.github_issue_reads import MAX_GITHUB_ISSUE_NUMBER
from openorc.services.task_history import HISTORY_COLLECTIONS

__all__ = ["WORKFLOW_CATALOG_TOOLS"]

# --- shared field helpers -------------------------------------------------------

_NULLABLE_TEXT: dict[str, object] = {"type": ["string", "null"]}
_NULLABLE_INT: dict[str, object] = {"type": ["integer", "null"]}
_NULLABLE_UUID: dict[str, object] = {"type": ["string", "null"], "format": "uuid"}
_NULLABLE_DATE_TIME: dict[str, object] = {"type": ["string", "null"], "format": "date-time"}
_ID_ARRAY: dict[str, object] = {"type": "array", "items": TEXT_FIELD}


def _nullable_array(item_schema: Mapping[str, object]) -> dict[str, object]:
    return {"type": ["array", "null"], "items": dict(item_schema)}


def _nullable_object(schema: dict[str, object]) -> dict[str, object]:
    return {"anyOf": [schema, {"type": "null"}]}


def _page_envelope(item_schema: dict[str, object]) -> dict[str, object]:
    """One bounded paginated read's result envelope.

    The existing scoped services own the bounded keyset pagination: the page
    is the complete authorized page, and ``next_cursor`` is the service's
    opaque continuation (absent exactly when the collection ended).
    """
    return {
        "type": "object",
        "properties": {
            "items": {"type": "array", "items": item_schema},
            "next_cursor": _NULLABLE_TEXT,
        },
        "required": ["items", "next_cursor"],
    }


# --- GitHub issue record schemas ------------------------------------------------

# The bounded native-field presentation subset the REST read surface projects
# (issue #375 shapes): stable numeric identity, display handle, and the
# documented nullable presentation fields — never avatar URLs, profile
# navigation, or e-mail data.
_GITHUB_ISSUE_USER_SCHEMA: dict[str, object] = object_schema(
    {"id": INT_FIELD, "login": TEXT_FIELD}, ["id", "login"]
)
_LABEL_SCHEMA: dict[str, object] = object_schema(
    {"id": INT_FIELD, "name": TEXT_FIELD, "color": _NULLABLE_TEXT, "description": _NULLABLE_TEXT},
    ["id", "name", "color", "description"],
)
_MILESTONE_SCHEMA: dict[str, object] = object_schema(
    {
        "id": INT_FIELD,
        "number": INT_FIELD,
        "title": TEXT_FIELD,
        "state": TEXT_FIELD,
        "html_url": TEXT_FIELD,
        "description": _NULLABLE_TEXT,
        "due_on": _NULLABLE_DATE_TIME,
    },
    ["id", "number", "title", "state", "html_url", "description", "due_on"],
)
# One legacy relation endpoint shape. Issue #609: the retained legacy
# parent/sub_issues/blocked_by fields are transitional compatibility and
# present as null/unavailable until issue #610 removes them; the field
# schemas stay nullable for that transition.
_RELATION_REF_SCHEMA: dict[str, object] = object_schema(
    {
        "github_repository_id": INT_FIELD,
        "github_issue_id": INT_FIELD,
        "number": _NULLABLE_INT,
        "title": _NULLABLE_TEXT,
        "state": _NULLABLE_TEXT,
        "html_url": _NULLABLE_TEXT,
    },
    ["github_repository_id", "github_issue_id", "number", "title", "state", "html_url"],
)


def _github_issue_block_schema(*, with_body: bool) -> dict[str, object]:
    """One GitHub block; the detail block adds the full nullable body."""
    properties: dict[str, object] = {
        "id": INT_FIELD,
        "number": INT_FIELD,
        "title": TEXT_FIELD,
        "state": TEXT_FIELD,
        "state_reason": _NULLABLE_TEXT,
        "html_url": _NULLABLE_TEXT,
        "created_at": _NULLABLE_DATE_TIME,
        "updated_at": _NULLABLE_DATE_TIME,
        "closed_at": _NULLABLE_DATE_TIME,
        "user": {"anyOf": [_GITHUB_ISSUE_USER_SCHEMA, {"type": "null"}]},
        "labels": _nullable_array(_LABEL_SCHEMA),
        "assignees": _nullable_array(_GITHUB_ISSUE_USER_SCHEMA),
        "milestone": {"anyOf": [_MILESTONE_SCHEMA, {"type": "null"}]},
    }
    if with_body:
        properties = {"body": _NULLABLE_TEXT, **properties}
    required = [
        "id",
        "number",
        "title",
        "state",
        "state_reason",
        "html_url",
        "created_at",
        "updated_at",
        "closed_at",
        "user",
        "labels",
        "assignees",
        "milestone",
    ]
    if with_body:
        required = ["body", *required]
    return object_schema(properties, required)


_GITHUB_ISSUE_LIST_BLOCK_SCHEMA = _github_issue_block_schema(with_body=False)
_GITHUB_ISSUE_DETAIL_BLOCK_SCHEMA = _github_issue_block_schema(with_body=True)

# The ownership-separated OpenOrc block: the stable GitHub identity
# (repository + issue number) is the address, and the offered ``create_task``
# action is backend-generated navigation, never granted authority.
_OPENORC_ISSUE_BLOCK_SCHEMA: dict[str, object] = object_schema(
    {
        "workspace_id": UUID_FIELD,
        "repository_id": UUID_FIELD,
        "current_task": _nullable_object(
            object_schema({"id": UUID_FIELD, "status": TEXT_FIELD}, ["id", "status"])
        ),
        "actions": _ID_ARRAY,
    },
    ["workspace_id", "repository_id", "current_task", "actions"],
)
_ISSUE_LIST_ITEM_SCHEMA: dict[str, object] = object_schema(
    {
        "github": _GITHUB_ISSUE_LIST_BLOCK_SCHEMA,
        "openorc": _OPENORC_ISSUE_BLOCK_SCHEMA,
    },
    ["github", "openorc"],
)
_ISSUE_DETAIL_SCHEMA: dict[str, object] = object_schema(
    {
        "github": _GITHUB_ISSUE_DETAIL_BLOCK_SCHEMA,
        "openorc": _OPENORC_ISSUE_BLOCK_SCHEMA,
    },
    ["github", "openorc"],
)


# --- Task record schemas ---------------------------------------------------------

# Exact USD amounts are canonical decimal text (never a binary float); null
# means unknown or policy-disabled — never zero.
_COST_SCHEMA: dict[str, object] = object_schema(
    {
        "retained_cost_usd": _NULLABLE_TEXT,
        "authorized_task_budget_usd": _NULLABLE_TEXT,
        "effective_cost_threshold_usd": _NULLABLE_TEXT,
        "is_partial": {"type": "boolean"},
    },
    [
        "retained_cost_usd",
        "authorized_task_budget_usd",
        "effective_cost_threshold_usd",
        "is_partial",
    ],
)
_GATE_SUMMARY_SCHEMA: dict[str, object] = object_schema(
    {"id": UUID_FIELD, "gate_type": TEXT_FIELD, "status": TEXT_FIELD, "actions": _ID_ARRAY},
    ["id", "gate_type", "status", "actions"],
)
_BLOCK_SUMMARY_SCHEMA: dict[str, object] = object_schema(
    {"id": UUID_FIELD, "reason": TEXT_FIELD, "created_at": DATE_TIME_FIELD},
    ["id", "reason", "created_at"],
)
_TERMINALIZATION_SCHEMA: dict[str, object] = object_schema(
    {"outcome": TEXT_FIELD, "origin": TEXT_FIELD, "established_at": DATE_TIME_FIELD},
    ["outcome", "origin", "established_at"],
)
# The detail shape adds the optional bounded cleanup-send evidence the
# summary shape omits.
_TERMINALIZATION_DETAIL_SCHEMA: dict[str, object] = object_schema(
    {
        "outcome": TEXT_FIELD,
        "origin": TEXT_FIELD,
        "established_at": DATE_TIME_FIELD,
        "cleanup_send_claimed_at": _NULLABLE_DATE_TIME,
        "cleanup_send_settled_at": _NULLABLE_DATE_TIME,
    },
    [
        "outcome",
        "origin",
        "established_at",
        "cleanup_send_claimed_at",
        "cleanup_send_settled_at",
    ],
)
# The exact canonical PR's reconciled GitHub facts (the #376 read shape).
_PR_SCHEMA: dict[str, object] = object_schema(
    {
        "id": INT_FIELD,
        "number": INT_FIELD,
        # The reconciled PR's title and draft are honestly unobserved until
        # the authoritative reconciliation projects them.
        "title": _NULLABLE_TEXT,
        "body": _NULLABLE_TEXT,
        "html_url": _NULLABLE_TEXT,
        "user": _nullable_object(_GITHUB_ISSUE_USER_SCHEMA),
        "state": TEXT_FIELD,
        "draft": {"type": ["boolean", "null"]},
        "created_at": _NULLABLE_DATE_TIME,
        "updated_at": _NULLABLE_DATE_TIME,
        "closed_at": _NULLABLE_DATE_TIME,
        "merged_at": _NULLABLE_DATE_TIME,
        "head": object_schema({"ref": TEXT_FIELD, "sha": _NULLABLE_TEXT}, ["ref", "sha"]),
        "base": object_schema({"ref": TEXT_FIELD, "sha": _NULLABLE_TEXT}, ["ref", "sha"]),
        "mergeable": {"type": ["boolean", "null"]},
        "merge_state_status": _NULLABLE_TEXT,
        "mergeable_observed_at": _NULLABLE_DATE_TIME,
        "mergeable_head_sha": _NULLABLE_TEXT,
    },
    [
        "id",
        "number",
        "title",
        "body",
        "html_url",
        "user",
        "state",
        "draft",
        "created_at",
        "updated_at",
        "closed_at",
        "merged_at",
        "head",
        "base",
        "mergeable",
        "merge_state_status",
        "mergeable_observed_at",
        "mergeable_head_sha",
    ],
)
_GITHUB_TASK_FACTS_SCHEMA: dict[str, object] = object_schema(
    {
        "issue": _nullable_object(
            object_schema(
                {
                    "id": INT_FIELD,
                    "number": INT_FIELD,
                    "title": TEXT_FIELD,
                    "state": TEXT_FIELD,
                    "html_url": _NULLABLE_TEXT,
                },
                ["id", "number", "title", "state", "html_url"],
            )
        ),
        "pull_request": _nullable_object(_PR_SCHEMA),
    },
    ["issue", "pull_request"],
)
# The authoritative post-write Task snapshot: the exact facts the guarded
# write committed, never a re-derived current state.
_DECISION_SNAPSHOT_SCHEMA: dict[str, object] = object_schema(
    {
        "task_id": UUID_FIELD,
        "workspace_id": UUID_FIELD,
        "repository_id": UUID_FIELD,
        "github_issue_id": INT_FIELD,
        "github_issue_number": INT_FIELD,
        "status": TEXT_FIELD,
        "state_token": UUID_FIELD,
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
        "archived_at": _NULLABLE_DATE_TIME,
    },
    [
        "task_id",
        "workspace_id",
        "repository_id",
        "github_issue_id",
        "github_issue_number",
        "status",
        "state_token",
        "created_at",
        "updated_at",
        "archived_at",
    ],
)
_COMMAND_SNAPSHOT_PROPERTIES: dict[str, object] = {
    "task_id": UUID_FIELD,
    "workspace_id": UUID_FIELD,
    "repository_id": UUID_FIELD,
    "github_issue_id": INT_FIELD,
    "github_issue_number": INT_FIELD,
    "status": TEXT_FIELD,
    "state_token": UUID_FIELD,
    "created_at": DATE_TIME_FIELD,
    "updated_at": DATE_TIME_FIELD,
}
_COMMAND_SNAPSHOT_REQUIRED: list[str] = [
    "task_id",
    "workspace_id",
    "repository_id",
    "github_issue_id",
    "github_issue_number",
    "status",
    "state_token",
    "created_at",
    "updated_at",
]
_COMMAND_SNAPSHOT_SCHEMA: dict[str, object] = object_schema(
    _COMMAND_SNAPSHOT_PROPERTIES, _COMMAND_SNAPSHOT_REQUIRED
)
_START_SNAPSHOT_SCHEMA: dict[str, object] = object_schema(
    {
        **_COMMAND_SNAPSHOT_PROPERTIES,
        "queued_at": _NULLABLE_DATE_TIME,
        "source_requirements_fingerprint": _NULLABLE_TEXT,
        "authorized_task_budget_usd": _NULLABLE_TEXT,
    },
    [
        *_COMMAND_SNAPSHOT_REQUIRED,
        "queued_at",
        "source_requirements_fingerprint",
        "authorized_task_budget_usd",
    ],
)
# One committed gate resolution: exact subject facts only — deliberately no
# action menu, which stays the Task read's current-context projection.
_GATE_RESOLUTION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "gate_type": TEXT_FIELD,
        "status": TEXT_FIELD,
        "decided_at": _NULLABLE_DATE_TIME,
        "plan_revision_id": _NULLABLE_UUID,
        "subject_head_sha": _NULLABLE_TEXT,
        "task_pull_request_id": _NULLABLE_UUID,
    },
    [
        "id",
        "gate_type",
        "status",
        "decided_at",
        "plan_revision_id",
        "subject_head_sha",
        "task_pull_request_id",
    ],
)
_GATE_DETAIL_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "gate_type": TEXT_FIELD,
        "status": TEXT_FIELD,
        "actions": _ID_ARRAY,
        "plan_revision_id": _NULLABLE_UUID,
        "subject_head_sha": _NULLABLE_TEXT,
        "task_pull_request_id": _NULLABLE_UUID,
        "task_block_id": _NULLABLE_UUID,
        "created_at": DATE_TIME_FIELD,
        "decided_at": _NULLABLE_DATE_TIME,
    },
    [
        "id",
        "gate_type",
        "status",
        "actions",
        "plan_revision_id",
        "subject_head_sha",
        "task_pull_request_id",
        "task_block_id",
        "created_at",
        "decided_at",
    ],
)
_BLOCK_DETAIL_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "reason": TEXT_FIELD,
        "created_at": DATE_TIME_FIELD,
        "context": {"type": "object"},
        "resolved_at": _NULLABLE_DATE_TIME,
    },
    ["id", "reason", "created_at", "context", "resolved_at"],
)
_PLAN_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "revision_number": INT_FIELD,
        "content": TEXT_FIELD,
        "repository_base_sha": _NULLABLE_TEXT,
        "created_at": DATE_TIME_FIELD,
    },
    ["id", "revision_number", "content", "repository_base_sha", "created_at"],
)
_SESSION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "role": TEXT_FIELD,
        "connection_id": UUID_FIELD,
        "lifecycle_status": TEXT_FIELD,
        "configured_provider": _NULLABLE_TEXT,
        "configured_model": _NULLABLE_TEXT,
        "reported_provider": _NULLABLE_TEXT,
        "reported_model": _NULLABLE_TEXT,
        "reported_runtime_version": _NULLABLE_TEXT,
        "retained_cost_usd": _NULLABLE_TEXT,
        "cost_observed_at": _NULLABLE_DATE_TIME,
        "initialized_at": _NULLABLE_DATE_TIME,
        "ended_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
    },
    [
        "id",
        "role",
        "connection_id",
        "lifecycle_status",
        "configured_provider",
        "configured_model",
        "reported_provider",
        "reported_model",
        "reported_runtime_version",
        "retained_cost_usd",
        "cost_observed_at",
        "initialized_at",
        "ended_at",
        "created_at",
        "updated_at",
    ],
)

_EXECUTION_RESULT_SCHEMA: dict[str, object] = object_schema(
    {
        "status": _NULLABLE_TEXT,
        "branch": _NULLABLE_TEXT,
        "summary": _NULLABLE_TEXT,
        "changes": _nullable_array(TEXT_FIELD),
        "validation": _nullable_array(TEXT_FIELD),
        "notes": _NULLABLE_TEXT,
    },
    ["status", "branch", "summary", "changes", "validation", "notes"],
)
_EXECUTION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "execution_number": INT_FIELD,
        "status": TEXT_FIELD,
        "producer_session_id": UUID_FIELD,
        "review_iteration_id": _NULLABLE_UUID,
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
        "result": _nullable_object(_EXECUTION_RESULT_SCHEMA),
    },
    [
        "id",
        "execution_number",
        "status",
        "producer_session_id",
        "review_iteration_id",
        "created_at",
        "updated_at",
        "result",
    ],
)
# The Reviewer's canonical typed findings: typed finding objects, honestly
# null when the iteration carries none.
_FINDINGS_FIELD: dict[str, object] = {
    "type": ["array", "null"],
    "items": {"type": "object"},
}
_REVIEW_ITERATION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "review_loop_id": UUID_FIELD,
        "iteration_number": INT_FIELD,
        "plan_revision_id": _NULLABLE_UUID,
        "task_pull_request_id": _NULLABLE_UUID,
        "reviewed_head_sha": _NULLABLE_TEXT,
        "outcome": _NULLABLE_TEXT,
        "summary": _NULLABLE_TEXT,
        "findings": _FINDINGS_FIELD,
        "decided_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
    },
    [
        "id",
        "review_loop_id",
        "iteration_number",
        "plan_revision_id",
        "task_pull_request_id",
        "reviewed_head_sha",
        "outcome",
        "summary",
        "findings",
        "decided_at",
        "created_at",
    ],
)
_REVIEW_LOOP_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "purpose": TEXT_FIELD,
        "iteration_limit": INT_FIELD,
        "status": TEXT_FIELD,
        "created_at": DATE_TIME_FIELD,
        "closed_at": _NULLABLE_DATE_TIME,
        "iterations": {"type": "array", "items": _REVIEW_ITERATION_SCHEMA},
        "iteration_total": INT_FIELD,
        "iterations_bounded": {"type": "boolean"},
    },
    [
        "id",
        "purpose",
        "iteration_limit",
        "status",
        "created_at",
        "closed_at",
        "iterations",
        "iteration_total",
        "iterations_bounded",
    ],
)
# The compact current-work entry (issue #605): the closed operation and
# role vocabulary values plus the nullable exact review context — no
# subjects, prompts, findings, or history.
_CURRENT_WORK_SCHEMA: dict[str, object] = object_schema(
    {
        "operation": TEXT_FIELD,
        "role": TEXT_FIELD,
        "review_purpose": _NULLABLE_TEXT,
        "review_iteration_number": _NULLABLE_INT,
    },
    ["operation", "role", "review_purpose", "review_iteration_number"],
)
_PENDING_INTERACTION_SCHEMA: dict[str, object] = object_schema(
    {
        "operation": TEXT_FIELD,
        "role": TEXT_FIELD,
        "task_agent_session_id": _NULLABLE_UUID,
        "subject": {"type": "object"},
        "started_at": _NULLABLE_DATE_TIME,
    },
    ["operation", "role", "task_agent_session_id", "subject", "started_at"],
)
_RUNTIME_REQUEST_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "kind": TEXT_FIELD,
        "external_approval_id": _NULLABLE_TEXT,
        "status": TEXT_FIELD,
        "created_at": DATE_TIME_FIELD,
        "producer_session_id": _NULLABLE_UUID,
    },
    ["id", "kind", "external_approval_id", "status", "created_at", "producer_session_id"],
)
_RECEIPT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "operation": TEXT_FIELD,
        "original_attempt_kind": TEXT_FIELD,
        "original_attempt_id": UUID_FIELD,
        "status": TEXT_FIELD,
        "outcome": {"type": "object"},
        "claimed_at": _NULLABLE_DATE_TIME,
        "admission_attempted_at": _NULLABLE_DATE_TIME,
        "admitted_at": _NULLABLE_DATE_TIME,
        "settled_at": _NULLABLE_DATE_TIME,
        "contradicted_at": _NULLABLE_DATE_TIME,
    },
    [
        "id",
        "operation",
        "original_attempt_kind",
        "original_attempt_id",
        "status",
        "outcome",
        "claimed_at",
        "admission_attempted_at",
        "admitted_at",
        "settled_at",
        "contradicted_at",
    ],
)
_INTENT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "kind": TEXT_FIELD,
        "status": TEXT_FIELD,
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
    },
    ["id", "kind", "status", "created_at", "updated_at"],
)

# --- history, events, conversation, telemetry, discussion, command schemas ------

# Historical domain records, not reconstructed audit events: every collection
# The Task summary block: the ownership-separated durable read model with the
# backend-generated actions. Offered actions guide navigation; they never
# grant authority.
_TASK_SUMMARY_PROPERTIES: dict[str, object] = {
    "id": UUID_FIELD,
    "workspace_id": UUID_FIELD,
    "repository_id": UUID_FIELD,
    "status": TEXT_FIELD,
    "state_token": UUID_FIELD,
    "task_pull_request_id": _NULLABLE_UUID,
    "cost": _COST_SCHEMA,
    "current_owner_gate": _nullable_object(_GATE_SUMMARY_SCHEMA),
    "current_block": _nullable_object(_BLOCK_SUMMARY_SCHEMA),
    "current_work": {"type": "array", "items": _CURRENT_WORK_SCHEMA},
    "actions": _ID_ARRAY,
    "queued_at": _NULLABLE_DATE_TIME,
    "queue_position": _NULLABLE_INT,
    "created_at": DATE_TIME_FIELD,
    "updated_at": DATE_TIME_FIELD,
    "archived_at": _NULLABLE_DATE_TIME,
    "terminal_cause": _NULLABLE_TEXT,
    "terminalization": _nullable_object(_TERMINALIZATION_SCHEMA),
}
_TASK_SUMMARY_REQUIRED: list[str] = [
    "id",
    "workspace_id",
    "repository_id",
    "status",
    "state_token",
    "task_pull_request_id",
    "cost",
    "current_owner_gate",
    "current_block",
    "current_work",
    "actions",
    "queued_at",
    "queue_position",
    "created_at",
    "updated_at",
    "archived_at",
    "terminal_cause",
    "terminalization",
]
_TASK_SUMMARY_SCHEMA: dict[str, object] = object_schema(
    _TASK_SUMMARY_PROPERTIES, _TASK_SUMMARY_REQUIRED
)
_TASK_LIST_ITEM_SCHEMA: dict[str, object] = object_schema(
    {"github": _GITHUB_TASK_FACTS_SCHEMA, "openorc": _TASK_SUMMARY_SCHEMA},
    ["github", "openorc"],
)
# The canonical Task detail: the summary extended with the exact current plan,
# gate and block subjects, the session/execution/review composition, the
# outstanding runtime interactions, receipts and intents, and the
# backend-generated actions with the exact current state_token.
_TASK_DETAIL_SCHEMA: dict[str, object] = object_schema(
    {
        **_TASK_SUMMARY_PROPERTIES,
        # The detail's terminalization carries the cleanup-send evidence the
        # summary shape omits.
        "terminalization": _nullable_object(_TERMINALIZATION_DETAIL_SCHEMA),
        "current_owner_gate": _nullable_object(_GATE_DETAIL_SCHEMA),
        "current_block": _nullable_object(_BLOCK_DETAIL_SCHEMA),
        "canonical_feature_branch": _NULLABLE_TEXT,
        "current_plan": _nullable_object(_PLAN_SCHEMA),
        "sessions": {"type": "array", "items": _SESSION_SCHEMA},
        "executions": {"type": "array", "items": _EXECUTION_SCHEMA},
        "executions_total": INT_FIELD,
        "planning_bootstrap_stage": _NULLABLE_TEXT,
        "review_loops": {"type": "array", "items": _REVIEW_LOOP_SCHEMA},
        "pending_runtime_interactions": {"type": "array", "items": _PENDING_INTERACTION_SCHEMA},
        "pending_runtime_requests": {"type": "array", "items": _RUNTIME_REQUEST_SCHEMA},
        "pending_runtime_requests_total": INT_FIELD,
        "outstanding_receipts": {"type": "array", "items": _RECEIPT_SCHEMA},
        "outstanding_receipts_total": INT_FIELD,
        "outstanding_intents": {"type": "array", "items": _INTENT_SCHEMA},
        "outstanding_intents_total": INT_FIELD,
    },
    [
        *_TASK_SUMMARY_REQUIRED,
        "canonical_feature_branch",
        "current_plan",
        "sessions",
        "executions",
        "executions_total",
        "planning_bootstrap_stage",
        "review_loops",
        "pending_runtime_interactions",
        "pending_runtime_requests",
        "pending_runtime_requests_total",
        "outstanding_receipts",
        "outstanding_receipts_total",
        "outstanding_intents",
        "outstanding_intents_total",
    ],
)
_TASK_DETAIL_ENVELOPE_SCHEMA: dict[str, object] = object_schema(
    {"github": _GITHUB_TASK_FACTS_SCHEMA, "openorc": _TASK_DETAIL_SCHEMA},
    ["github", "openorc"],
)

# item carries its exact durable record shape, and a historical OwnerGate
# carries its decision record only — never an actionable menu.
_HISTORY_PLAN_REVISION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "revision_number": INT_FIELD,
        "content": TEXT_FIELD,
        "repository_base_sha": _NULLABLE_TEXT,
        "created_at": DATE_TIME_FIELD,
    },
    ["id", "revision_number", "content", "repository_base_sha", "created_at"],
)
_HISTORY_REVIEW_LOOP_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "purpose": TEXT_FIELD,
        "iteration_limit": INT_FIELD,
        "status": TEXT_FIELD,
        "created_at": DATE_TIME_FIELD,
        "closed_at": _NULLABLE_DATE_TIME,
    },
    ["id", "purpose", "iteration_limit", "status", "created_at", "closed_at"],
)
_HISTORY_REVIEW_ITERATION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "review_loop_id": UUID_FIELD,
        "iteration_number": INT_FIELD,
        "plan_revision_id": _NULLABLE_UUID,
        "task_pull_request_id": _NULLABLE_UUID,
        "reviewed_head_sha": _NULLABLE_TEXT,
        "outcome": _NULLABLE_TEXT,
        "summary": _NULLABLE_TEXT,
        "findings": _FINDINGS_FIELD,
        "decided_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
    },
    [
        "id",
        "review_loop_id",
        "iteration_number",
        "plan_revision_id",
        "task_pull_request_id",
        "reviewed_head_sha",
        "outcome",
        "summary",
        "findings",
        "decided_at",
        "created_at",
    ],
)
_HISTORY_OWNER_GATE_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "gate_type": TEXT_FIELD,
        "status": TEXT_FIELD,
        "plan_revision_id": _NULLABLE_UUID,
        "subject_head_sha": _NULLABLE_TEXT,
        "task_pull_request_id": _NULLABLE_UUID,
        "task_block_id": _NULLABLE_UUID,
        "decided_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
    },
    [
        "id",
        "gate_type",
        "status",
        "plan_revision_id",
        "subject_head_sha",
        "task_pull_request_id",
        "task_block_id",
        "decided_at",
        "created_at",
    ],
)
_HISTORY_EXECUTION_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "execution_number": INT_FIELD,
        "status": TEXT_FIELD,
        "producer_session_id": UUID_FIELD,
        "review_iteration_id": _NULLABLE_UUID,
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
        "result": _nullable_object(_EXECUTION_RESULT_SCHEMA),
    },
    [
        "id",
        "execution_number",
        "status",
        "producer_session_id",
        "review_iteration_id",
        "created_at",
        "updated_at",
        "result",
    ],
)
_HISTORY_TASK_BLOCK_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "reason": TEXT_FIELD,
        "context": {"type": "object"},
        "resolved_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
    },
    ["id", "reason", "context", "resolved_at", "created_at"],
)

_HISTORY_RUNTIME_REQUEST_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "kind": TEXT_FIELD,
        "external_approval_id": _NULLABLE_TEXT,
        "status": TEXT_FIELD,
        "resolution": _NULLABLE_TEXT,
        "closed_at": _NULLABLE_DATE_TIME,
        "created_at": DATE_TIME_FIELD,
        "producer_session_id": _NULLABLE_UUID,
    },
    [
        "id",
        "kind",
        "external_approval_id",
        "status",
        "resolution",
        "closed_at",
        "created_at",
        "producer_session_id",
    ],
)
_HISTORY_INTENT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "status": TEXT_FIELD,
        "outcome": {"type": "object"},
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
    },
    ["id", "status", "outcome", "created_at", "updated_at"],
)
_HISTORY_RECEIPT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "operation": TEXT_FIELD,
        "original_attempt_kind": TEXT_FIELD,
        "original_attempt_id": UUID_FIELD,
        "status": TEXT_FIELD,
        "outcome": {"type": "object"},
        "claimed_at": _NULLABLE_DATE_TIME,
        "admission_attempted_at": _NULLABLE_DATE_TIME,
        "admitted_at": _NULLABLE_DATE_TIME,
        "settled_at": _NULLABLE_DATE_TIME,
        "contradicted_at": _NULLABLE_DATE_TIME,
    },
    [
        "id",
        "operation",
        "original_attempt_kind",
        "original_attempt_id",
        "status",
        "outcome",
        "claimed_at",
        "admission_attempted_at",
        "admitted_at",
        "settled_at",
        "contradicted_at",
    ],
)
_HISTORY_SEND_CLAIM_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "kind": TEXT_FIELD,
        "status": TEXT_FIELD,
        "outcome": {"type": "object"},
        "claimed_at": _NULLABLE_DATE_TIME,
        "settled_at": _NULLABLE_DATE_TIME,
    },
    ["id", "kind", "status", "outcome", "claimed_at", "settled_at"],
)
_HISTORY_ITEM_SCHEMA: dict[str, object] = {
    "anyOf": [
        _HISTORY_PLAN_REVISION_SCHEMA,
        _HISTORY_REVIEW_LOOP_SCHEMA,
        _HISTORY_REVIEW_ITERATION_SCHEMA,
        _HISTORY_OWNER_GATE_SCHEMA,
        _HISTORY_EXECUTION_SCHEMA,
        _HISTORY_TASK_BLOCK_SCHEMA,
        _HISTORY_RUNTIME_REQUEST_SCHEMA,
        _HISTORY_INTENT_SCHEMA,
        _HISTORY_RECEIPT_SCHEMA,
        _HISTORY_SEND_CLAIM_SCHEMA,
    ]
}
_HISTORY_COLLECTION_SCHEMA: dict[str, object] = object_schema(
    {
        "name": TEXT_FIELD,
        "items": {"type": "array", "items": _HISTORY_ITEM_SCHEMA},
        "next_cursor": _NULLABLE_TEXT,
        "total": _NULLABLE_INT,
    },
    ["name", "items", "next_cursor", "total"],
)
# The complete existing WorkflowEvent audit vocabulary through the service's
# safe public projection — the historical query, not a notification feed.
_EVENT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "workspace_id": UUID_FIELD,
        "task_id": _NULLABLE_UUID,
        "event_type": TEXT_FIELD,
        "actor_type": TEXT_FIELD,
        "actor_id": _NULLABLE_TEXT,
        "subject_type": _NULLABLE_TEXT,
        "subject_id": _NULLABLE_UUID,
        "context": {"type": "object"},
        "created_at": DATE_TIME_FIELD,
    },
    [
        "id",
        "workspace_id",
        "task_id",
        "event_type",
        "actor_type",
        "actor_id",
        "subject_type",
        "subject_id",
        "context",
        "created_at",
    ],
)

# The transient authorized Reviewer conversation read: runtime-native
# message facts only, nothing recorded durably.
_CONVERSATION_SCHEMA: dict[str, object] = object_schema(
    {
        "task_id": UUID_FIELD,
        "reviewer_session_id": UUID_FIELD,
        "messages": {
            "type": "array",
            "items": object_schema(
                {"index": INT_FIELD, "kind": TEXT_FIELD, "text": _NULLABLE_TEXT},
                ["index", "kind", "text"],
            ),
        },
    },
    ["task_id", "reviewer_session_id", "messages"],
)
# Telemetry facts honestly distinguish observed from unknown: an
# unavailable session reports every fact unknown, never guessed.
_TEXT_FACT_SCHEMA: dict[str, object] = object_schema(
    {"availability": TEXT_FIELD, "freshness": TEXT_FIELD, "value": _NULLABLE_TEXT},
    ["availability", "freshness", "value"],
)
_COUNT_FACT_SCHEMA: dict[str, object] = object_schema(
    {"availability": TEXT_FIELD, "freshness": TEXT_FIELD, "value": _NULLABLE_INT},
    ["availability", "freshness", "value"],
)
_USAGE_SCHEMA: dict[str, object] = object_schema(
    {
        "input_tokens": {"type": ["integer", "number", "null"]},
        "output_tokens": {"type": ["integer", "number", "null"]},
        "cache_read_tokens": {"type": ["integer", "number", "null"]},
        "cache_write_tokens": {"type": ["integer", "number", "null"]},
        "cost_usd": {"type": ["integer", "number", "null"]},
    },
    [
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
        "cost_usd",
    ],
)
_USAGE_FACT_SCHEMA: dict[str, object] = object_schema(
    {
        "availability": TEXT_FIELD,
        "freshness": TEXT_FIELD,
        "value": _nullable_object(_USAGE_SCHEMA),
    },
    ["availability", "freshness", "value"],
)
_SESSION_TELEMETRY_SCHEMA: dict[str, object] = object_schema(
    {
        "task_agent_session_id": UUID_FIELD,
        "role": TEXT_FIELD,
        "lifecycle_status": TEXT_FIELD,
        "connectivity": _TEXT_FACT_SCHEMA,
        "health": _TEXT_FACT_SCHEMA,
        "work": _TEXT_FACT_SCHEMA,
        "root_usage": _USAGE_FACT_SCHEMA,
        "aggregate_usage": _USAGE_FACT_SCHEMA,
        "reported_provider": _TEXT_FACT_SCHEMA,
        "reported_model": _TEXT_FACT_SCHEMA,
        "context_window_tokens": _COUNT_FACT_SCHEMA,
        "context_used_tokens": _COUNT_FACT_SCHEMA,
    },
    [
        "task_agent_session_id",
        "role",
        "lifecycle_status",
        "connectivity",
        "health",
        "work",
        "root_usage",
        "aggregate_usage",
        "reported_provider",
        "reported_model",
        "context_window_tokens",
        "context_used_tokens",
    ],
)
_TELEMETRY_SNAPSHOT_SCHEMA: dict[str, object] = object_schema(
    {
        "task_id": UUID_FIELD,
        "sessions": {"type": "array", "items": _SESSION_TELEMETRY_SCHEMA},
    },
    ["task_id", "sessions"],
)
# The discussion admission: transport acceptance only, never delivery or a
# model reply; the receipt lifecycle is the separately-read durable truth.
_DISCUSSION_ADMISSION_SCHEMA: dict[str, object] = object_schema(
    {
        "receipt_id": UUID_FIELD,
        "owner_gate_id": UUID_FIELD,
        "reviewer_session_id": UUID_FIELD,
        "task_id": UUID_FIELD,
        "status": TEXT_FIELD,
        "claimed_at": _NULLABLE_DATE_TIME,
    },
    ["receipt_id", "owner_gate_id", "reviewer_session_id", "task_id", "status", "claimed_at"],
)
_DISCUSSION_STATUS_SCHEMA: dict[str, object] = object_schema(
    {
        "receipt_id": UUID_FIELD,
        "status": TEXT_FIELD,
        "claimed_at": DATE_TIME_FIELD,
        "admission_attempted_at": _NULLABLE_DATE_TIME,
        "admitted_at": _NULLABLE_DATE_TIME,
        "settled_at": _NULLABLE_DATE_TIME,
        "outcome_label": _NULLABLE_TEXT,
    },
    [
        "receipt_id",
        "status",
        "claimed_at",
        "admission_attempted_at",
        "admitted_at",
        "settled_at",
        "outcome_label",
    ],
)

_ABORT_INTERRUPT_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "task_interrupt_intent_id": UUID_FIELD,
        "workflow_role": TEXT_FIELD,
        "status": TEXT_FIELD,
        "detail": _NULLABLE_TEXT,
    },
    ["task_interrupt_intent_id", "workflow_role", "status", "detail"],
)
_ABORT_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "kind": TEXT_FIELD,
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "task_block": _nullable_object(_BLOCK_SUMMARY_SCHEMA),
        "interrupt_outcomes": {"type": "array", "items": _ABORT_INTERRUPT_OUTCOME_SCHEMA},
    },
    ["kind", "task", "task_block", "interrupt_outcomes"],
)
_CLOSED_REVIEW_LOOP_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "purpose": TEXT_FIELD,
        "status": TEXT_FIELD,
        "closed_at": _NULLABLE_DATE_TIME,
    },
    ["id", "purpose", "status", "closed_at"],
)
_CLOSE_INTENT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "github_pr_id": INT_FIELD,
        "github_pr_number": INT_FIELD,
        "status": TEXT_FIELD,
    },
    ["id", "github_pr_id", "github_pr_number", "status"],
)
_CANCEL_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "kind": TEXT_FIELD,
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "terminalization": _nullable_object(_TERMINALIZATION_SCHEMA),
        "owner_gate": _nullable_object(_GATE_RESOLUTION_SCHEMA),
        "closed_loops": {"type": "array", "items": _CLOSED_REVIEW_LOOP_SCHEMA},
        "pull_request": _nullable_object(_PR_SCHEMA),
        "close_intent": _nullable_object(_CLOSE_INTENT_SCHEMA),
    },
    [
        "kind",
        "task",
        "terminalization",
        "owner_gate",
        "closed_loops",
        "pull_request",
        "close_intent",
    ],
)
_ABANDON_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "kind": TEXT_FIELD,
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "terminalization": _nullable_object(_TERMINALIZATION_SCHEMA),
        "owner_gate": _nullable_object(_GATE_RESOLUTION_SCHEMA),
        "closed_loops": {"type": "array", "items": _CLOSED_REVIEW_LOOP_SCHEMA},
    },
    ["kind", "task", "terminalization", "owner_gate", "closed_loops"],
)
_MERGE_RETRY_ATTEMPT_SCHEMA: dict[str, object] = object_schema(
    {
        "id": UUID_FIELD,
        "ordinal": INT_FIELD,
        "due": DATE_TIME_FIELD,
        "error_code": TEXT_FIELD,
    },
    ["id", "ordinal", "due", "error_code"],
)
# The bounded refusal evidence of a definitive GitHub merge rejection
# (issue #617): the bounded classification plus the one recognized supporting
# PR merge-state fact, never provider content.
_MERGE_REJECTION_SCHEMA: dict[str, object] = object_schema(
    {"reason": TEXT_FIELD, "merge_state_support": _NULLABLE_TEXT},
    ["reason", "merge_state_support"],
)
# The truthful classified merge outcome: every kind is a committed durable
# disposition, never blanket acceptance or unconditional success.
_MERGE_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "kind": TEXT_FIELD,
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "pull_request": _nullable_object(_PR_SCHEMA),
        "terminalization": _nullable_object(_TERMINALIZATION_SCHEMA),
        "retry_gate": _nullable_object(_GATE_RESOLUTION_SCHEMA),
        "task_block": _nullable_object(_BLOCK_SUMMARY_SCHEMA),
        "merge_commit_sha": _NULLABLE_TEXT,
        "retry_attempt": _nullable_object(_MERGE_RETRY_ATTEMPT_SCHEMA),
        "merge_rejection": _nullable_object(_MERGE_REJECTION_SCHEMA),
    },
    [
        "kind",
        "task",
        "pull_request",
        "terminalization",
        "retry_gate",
        "task_block",
        "merge_commit_sha",
        "retry_attempt",
        "merge_rejection",
    ],
)

_IGNORE_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "owner_gate": _GATE_RESOLUTION_SCHEMA,
        "task_block": _BLOCK_SUMMARY_SCHEMA,
        "boundary": TEXT_FIELD,
        "acknowledged_fingerprint": TEXT_FIELD,
        "presented": object_schema(
            {
                "owner_gate": _GATE_RESOLUTION_SCHEMA,
                "plan_revision_id": _NULLABLE_UUID,
                "canonical_branch": _NULLABLE_TEXT,
                "verified_head_sha": _NULLABLE_TEXT,
            },
            ["owner_gate", "plan_revision_id", "canonical_branch", "verified_head_sha"],
        ),
    },
    [
        "task",
        "owner_gate",
        "task_block",
        "boundary",
        "acknowledged_fingerprint",
        "presented",
    ],
)
_CONTINUATION_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "owner_gate": _GATE_RESOLUTION_SCHEMA,
        "task_block": _BLOCK_SUMMARY_SCHEMA,
        "continuation_outcome": TEXT_FIELD,
    },
    ["task", "owner_gate", "task_block", "continuation_outcome"],
)
_COST_CONTINUE_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "owner_gate": _GATE_RESOLUTION_SCHEMA,
        "task_block": _BLOCK_SUMMARY_SCHEMA,
        "effective_cost_threshold_usd": TEXT_FIELD,
        "continuation_outcome": TEXT_FIELD,
    },
    [
        "task",
        "owner_gate",
        "task_block",
        "effective_cost_threshold_usd",
        "continuation_outcome",
    ],
)
_CREATE_TASK_SUCCESS_SCHEMA: dict[str, object] = object_schema(
    {
        "outcome": {"type": "string", "const": "task_created"},
        "task": _COMMAND_SNAPSHOT_SCHEMA,
        "created": {"type": "boolean"},
    },
    ["outcome", "task", "created"],
)
_CREATE_TASK_CONFIRMATION_SCHEMA: dict[str, object] = object_schema(
    {
        "outcome": {"type": "string", "const": "confirmation_required"},
        "warning": {
            "type": "string",
            "enum": ["outstanding", "unknown"],
            "description": (
                "'outstanding' carries the positively observed count of open "
                "blockers; 'unknown' means the dependency status could not be "
                "observed and is explicitly unknown"
            ),
        },
        "outstanding_count": _NULLABLE_INT,
        "issue_html_url": _NULLABLE_TEXT,
    },
    ["outcome", "warning", "outstanding_count", "issue_html_url"],
)
# The typed discriminated intake outcome: the success branch carries the
# Task; the confirmation branch carries NO Task — an advisory warning only.
# The object type stays on the envelope (the SDK wire requires it); the
# oneOf discriminates the two branches.
_CREATE_TASK_RESULT_SCHEMA: dict[str, object] = {
    "type": "object",
    "oneOf": [_CREATE_TASK_SUCCESS_SCHEMA, _CREATE_TASK_CONFIRMATION_SCHEMA],
}
_START_TASK_RESULT_SCHEMA: dict[str, object] = object_schema(
    {"task": _START_SNAPSHOT_SCHEMA, "queue_wake_outcome": _NULLABLE_TEXT},
    ["task", "queue_wake_outcome"],
)
_APPROVAL_OUTCOME_SCHEMA: dict[str, object] = object_schema(
    {
        "task": _DECISION_SNAPSHOT_SCHEMA,
        "owner_gate": _GATE_RESOLUTION_SCHEMA,
        "continuation_outcome": TEXT_FIELD,
    },
    ["task", "owner_gate", "continuation_outcome"],
)


# --- the approved catalog (exact identifiers) -----------------------------------

# Strict strictness: the persisted positive-bigint GitHub issue-number domain
# and the event page bound are re-used from their owning services — never
# restated from memory.
_ISSUE_NUMBER_FIELD: dict[str, object] = {
    "type": "integer",
    "minimum": 1,
    "maximum": MAX_GITHUB_ISSUE_NUMBER,
    "description": "the repository-local GitHub issue number (a read address)",
}
_GET_ISSUE_INPUT_SCHEMA: dict[str, object] = object_schema(
    {
        "workspace_id": UUID_FIELD,
        "repository_id": UUID_FIELD,
        "issue_number": _ISSUE_NUMBER_FIELD,
    },
    ["workspace_id", "repository_id", "issue_number"],
)

_SCOPE_FIELD: dict[str, object] = {
    "type": "string",
    "enum": ["workspace", "repository", "issue"],
    "description": (
        "the explicit list scope: 'workspace' lists the Workspace's Tasks, "
        "'repository' requires the exact repository_id, and 'issue' requires "
        "both the repository_id and the exact stable github_issue_id"
    ),
}
_ARCHIVAL_FIELD: dict[str, object] = {
    "type": "string",
    "enum": ["current", "archived", "all"],
}
_ORDER_FIELD: dict[str, object] = {
    "type": "string",
    "enum": ["archived_at_desc"],
    "description": (
        "the opt-in page order: archived_at_desc lists archived attempts "
        "newest-archived-first by their archival instant and is valid only "
        "with archival=archived"
    ),
}
_STATUS_FILTER_FIELD: dict[str, object] = {
    "type": "array",
    "items": {"type": "string", "enum": [status.value for status in TaskStatus]},
    "description": "the canonical TaskStatus values to include (default: every status)",
}
_LIMIT_FIELD: dict[str, object] = {
    "type": "integer",
    "minimum": 1,
    "maximum": EVENT_PAGE_LIMIT_MAX,
}
WORKFLOW_CATALOG_TOOLS: tuple[Tool, ...] = (
    Tool(
        name="list_issues",
        title="List Issues",
        description=(
            "List one Workspace Repository's authorized GitHub issues with a "
            "bounded on-demand GitHub read (Workspace and Repository IDs from "
            "list_repositories or get_repository): ONE bounded provider page "
            "is read with GitHub's native issue-state filter and the provider's "
            "returned order is preserved; the page is advanced by the opaque "
            "next_cursor when more items exist, and the state filter defaults "
            "to open. Items carry the ownership-separated issue facts without "
            "issue bodies. Follow with get_issue for an exact issue, then "
            "create_task when it is offered."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "repository_id": UUID_FIELD,
                "state": {
                    "type": "string",
                    "enum": ["open", "closed", "all"],
                    "description": (
                        "GitHub's native issue-state filter applied to the "
                        "bounded provider page (default open)"
                    ),
                },
                "cursor": {
                    "type": "string",
                    "description": "the previous page's opaque next_cursor",
                },
            },
            ["workspace_id", "repository_id"],
            additional_properties=True,
        ),
        output_schema=_page_envelope(_ISSUE_LIST_ITEM_SCHEMA),
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_issue",
        title="Get Issue",
        description=(
            "Read one exact issue's canonical detail with a bounded "
            "on-demand GitHub read — the full nullable requirements body, "
            "its current Task, and the offered create_task action — "
            "addressed by workspace_id and repository_id (from "
            "list_repositories) plus the exact repository-local GitHub "
            "issue_number (e.g. 543 for openorc/core#543); GitHub's "
            "targeted issue-number read is fresh, never a listing scan. "
            "There is no alternate or fallback address and no lookup is "
            "inferred; when the issue cannot be read the read fails with "
            "the service's typed error and no alternate lookup."
        ),
        input_schema=_GET_ISSUE_INPUT_SCHEMA,
        output_schema=_ISSUE_DETAIL_SCHEMA,
        # The targeted read is side-effect free and repeatable.
        annotations=tool_annotations(read_only=True, idempotent=True),
    ),
    Tool(
        name="list_tasks",
        title="List Tasks",
        description=(
            "List Tasks at the explicitly typed scope: 'workspace' (its ID "
            "from list_workspaces), 'repository' (additionally the exact "
            "repository_id), or 'issue' (requires both repository_id and the "
            "stable github_issue_id) — "
            "there is no implicit widening. Each Task is one attempt. The "
            "archival defaults differ by scope and are never overridden "
            "silently: the issue attempt history includes archived attempts "
            "by default (all), while the Workspace and Repository lists "
            "default to current (non-archived) attempts — pass archival "
            "explicitly to change either. The default page order is the "
            "ascending creation order; the opt-in order=archived_at_desc — "
            "valid only with archival=archived — lists archived attempts "
            "newest-archived-first by their archival instant, with its own "
            "opaque cursor that is never interchangeable with the "
            "creation-order cursor. The bounded page is "
            "deterministically ordered and advanced by the opaque "
            "next_cursor; the status filter defaults to every canonical "
            "status. Items carry the summary with the backend-generated "
            "actions; follow with get_task for an exact Task."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "scope": _SCOPE_FIELD,
                "repository_id": UUID_FIELD,
                "github_issue_id": INT_FIELD,
                "status": _STATUS_FILTER_FIELD,
                "archival": _ARCHIVAL_FIELD,
                "order": _ORDER_FIELD,
                "cursor": {
                    "type": "string",
                    "description": "the previous page's opaque next_cursor",
                },
            },
            ["workspace_id", "scope"],
            additional_properties=True,
            conditionals=[
                {
                    "if": {"properties": {"scope": {"const": "workspace"}}, "required": ["scope"]},
                    "then": {
                        "allOf": [
                            {"not": {"required": ["repository_id"]}},
                            {"not": {"required": ["github_issue_id"]}},
                        ]
                    },
                },
                {
                    "if": {
                        "properties": {"scope": {"const": "repository"}},
                        "required": ["scope"],
                    },
                    "then": {
                        "required": ["repository_id"],
                        "not": {"required": ["github_issue_id"]},
                    },
                },
                {
                    "if": {"properties": {"scope": {"const": "issue"}}, "required": ["scope"]},
                    "then": {"required": ["repository_id", "github_issue_id"]},
                },
            ],
        ),
        output_schema=_page_envelope(_TASK_LIST_ITEM_SCHEMA),
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_task",
        title="Get Task",
        description=(
            "Read one exact Task's canonical detail (its internal UUID from "
            "list_tasks or get_issue's current Task, within the addressed "
            "Workspace): the current plan, current block, exact current gate "
            "and its backend-generated actions, the exact subjects, the "
            "current state_token, the session/execution/review composition, "
            "the outstanding runtime interactions, receipts and intents, and "
            "the durable queue context. The offered actions are backend "
            "tokens that map to the precise command tools — they never grant "
            "authority and the service re-proves every command. Task-level "
            "tokens: 'start' → start_task, 'abort' → abort_task, "
            "'cancel_task' → cancel_task, 'abandon' → abandon_task; the "
            "'purge' token is deliberately "
            "not exposed through MCP. Gate-scoped tokens, keyed by the "
            "current gate's gate_type: 'approve' on an "
            "implementation_authorization gate → authorize_implementation, "
            "on a pr_authorization gate → authorize_pr_publication, and on "
            "a merge_decision gate → approve_and_merge_pr; 'discuss' → "
            "send_owner_gate_discussion_message; 'ignore' → "
            "ignore_github_source_change; 'continue' → "
            "continue_task_after_cost_limit; 'resume' → resume_task; and "
            "'cancel_task' → the shared cancel_task (no gate identifier "
            "needed). Every command except create_task intake and the "
            "discussion send requires this exact current state_token. "
            "Re-query get_task after any command instead of reconstructing "
            "state from its result, and never infer eligibility from status "
            "alone."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD, "task_id": UUID_FIELD},
            ["workspace_id", "task_id"],
            additional_properties=True,
        ),
        output_schema=_TASK_DETAIL_ENVELOPE_SCHEMA,
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_task_history",
        title="Get Task History",
        description=(
            "Read one exact Task's separate bounded workflow history (its "
            "internal UUID from get_task, within the addressed Workspace): "
            "historical domain records — plan revisions, review loops and "
            "iterations, OwnerGates, executions with committed results, "
            "blocks, runtime requests, intents, receipts and send claims — "
            "each selected collection bounded independently and advanced by "
            "its own opaque per-collection next_cursor (a cursor pages "
            "exactly its collection). These are historical records, not "
            "reconstructed audit events: historical gates carry their "
            "decision record only and are never actionable. For durable "
            "WorkflowEvent audit facts use list_workflow_events; for the "
            "current state use get_task."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "collections": {
                    "type": "array",
                    "items": {"type": "string", "enum": list(HISTORY_COLLECTIONS)},
                    "description": "History collections to retrieve (default: all)",
                },
                "cursor": {
                    "type": "string",
                    "description": (
                        "a collection's opaque next_cursor (pages that collection only)"
                    ),
                },
                "limit": _LIMIT_FIELD,
            },
            ["workspace_id", "task_id"],
            additional_properties=True,
        ),
        output_schema=object_schema(
            {
                "task_id": UUID_FIELD,
                "collections": {"type": "array", "items": _HISTORY_COLLECTION_SCHEMA},
            },
            ["task_id", "collections"],
        ),
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="list_workflow_events",
        title="List Workflow Events",
        description=(
            "Read the durable WorkflowEvent audit history at the explicit "
            "scope: 'workspace' (its ID from list_workspaces) or 'task' "
            "(additionally the exact task_id, current or archived). The "
            "complete existing event vocabulary is exposed through the "
            "service's safe public projection — safe identifiers and "
            "occurrence facts only, never plan bodies, messages, secrets, "
            "raw provider payload or state-token authority. Bounded, "
            "newest-first, advanced by the opaque next_cursor, with the "
            "event_type and actor_type canonical filters and inclusive-from "
            "/ exclusive-to time bounds. This is a historical read over "
            "committed facts, not live delivery and not an instruction to "
            "act: owner_gate_created is not proof a gate is still actionable "
            "— re-query get_task for the exact current gate, actions and "
            "state_token before any Owner decision."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "scope": {
                    "type": "string",
                    "enum": ["workspace", "task"],
                    "description": (
                        "the explicit audit scope: 'task' additionally requires the exact task_id"
                    ),
                },
                "task_id": UUID_FIELD,
                "event_type": {
                    "type": "string",
                    "description": "one canonical WorkflowEventType value",
                },
                "actor_type": {
                    "type": "string",
                    "description": "one canonical WorkflowEventActor value",
                },
                "from": {
                    "type": "string",
                    "format": "date-time",
                    "description": "inclusive lower time bound (timezone-aware)",
                },
                "to": {
                    "type": "string",
                    "format": "date-time",
                    "description": "exclusive upper time bound (timezone-aware)",
                },
                "limit": _LIMIT_FIELD,
                "cursor": {
                    "type": "string",
                    "description": (
                        "the previous page's opaque next_cursor (pages this "
                        "exact scope and filter set)"
                    ),
                },
            },
            ["workspace_id", "scope"],
            additional_properties=True,
            conditionals=[
                {
                    "if": {"properties": {"scope": {"const": "workspace"}}, "required": ["scope"]},
                    "then": {"not": {"required": ["task_id"]}},
                },
                {
                    "if": {"properties": {"scope": {"const": "task"}}, "required": ["scope"]},
                    "then": {"required": ["task_id"]},
                },
            ],
        ),
        output_schema=_page_envelope(_EVENT_SCHEMA),
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_task_reviewer_conversation",
        title="Get Task Reviewer Conversation",
        description=(
            "Read the exact authorized ready Reviewer session's conversation "
            "for one Task (its internal UUID from get_task, within the "
            "addressed Workspace) through the transient runtime-native read: "
            "the exact existing admitted READY Reviewer session is the only "
            "session ever read, the projection takes no effect and records "
            "nothing durably, and there is no persisted transcript. If no "
            "ready Reviewer session exists the uniform not-available outcome "
            "applies — re-query get_task for the current state."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD, "task_id": UUID_FIELD},
            ["workspace_id", "task_id"],
            additional_properties=True,
        ),
        output_schema=_CONVERSATION_SCHEMA,
        annotations=tool_annotations(read_only=True, open_world=True),
    ),
    Tool(
        name="get_task_telemetry",
        title="Get Task Telemetry",
        description=(
            "Read one Task's existing role sessions' current runtime "
            "telemetry (its internal UUID from get_task, within the "
            "addressed Workspace): one authorized, bounded, read-and-discard "
            "snapshot consultation per existing session — no presentation "
            "interest is registered, no second observer exists, and nothing "
            "is recorded durably. A session that cannot be read reports "
            "every fact honestly unknown, never guessed. Retained costs and "
            "configured provider/model stay on get_task; the runtime-"
            "reported usage and provenance facts here are separate live "
            "observations, never workflow authority."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD, "task_id": UUID_FIELD},
            ["workspace_id", "task_id"],
            additional_properties=True,
        ),
        output_schema=_TELEMETRY_SNAPSHOT_SCHEMA,
        annotations=tool_annotations(read_only=True, open_world=True),
    ),
    Tool(
        name="send_owner_gate_discussion_message",
        title="Send Owner Gate Discussion Message",
        description=(
            "Authorize and queue one Owner-to-Reviewer discussion message on "
            "the exact gate-bound discussion of the exact current OwnerGate "
            "(workspace_id, task_id and owner_gate_id from get_task's "
            "current gate, whose actions include the discussion offering). "
            "The synchronous preflight proves every immediately detectable "
            "failure before any submission; acceptance is 202-equivalent "
            "transport admission only — never execution, never delivery, "
            "never a model reply. The returned receipt is the durable "
            "admission's identity: query get_owner_gate_discussion_status "
            "for its actual lifecycle, and get_task_reviewer_conversation "
            "for the Reviewer's side. A positively refused submission "
            "releases the prepared receipt and the Reviewer session's "
            "discussion slot; an uncertain outcome keeps the receipt "
            "conservatively claimed — consult the status projection instead "
            "of blindly re-sending."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "message": {
                    "type": "string",
                    "description": "the verbatim Owner message",
                },
            },
            ["workspace_id", "task_id", "owner_gate_id", "message"],
            additional_properties=True,
        ),
        output_schema=_DISCUSSION_ADMISSION_SCHEMA,
        annotations=tool_annotations(destructive=True),
    ),
    Tool(
        name="get_owner_gate_discussion_status",
        title="Get Owner Gate Discussion Status",
        description=(
            "Read one gate-bound discussion exchange's durable lifecycle for "
            "its Owner (workspace_id, task_id and owner_gate_id from "
            "get_task): the receipt's status, its admission and settlement "
            "instants, and the safe outcome label when settled. The receipt "
            "lifecycle — not the send result — is the Owner-visible truth "
            "after send_owner_gate_discussion_message; re-query "
            "get_task_reviewer_conversation or get_task as appropriate. A "
            "gate with no discussion exchange is the uniform not-available "
            "outcome."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id"],
            additional_properties=True,
        ),
        output_schema=_DISCUSSION_STATUS_SCHEMA,
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="create_task",
        title="Create Task",
        description=(
            "Intake the exact existing GitHub issue (its repository-local "
            "issue_number plus the stable numeric github_issue_id for "
            "identity validation, from get_issue or list_issues, within "
            "the addressed Workspace Repository) as a new Task when the "
            "backend hard eligibility holds: open "
            "issue, usable installation route, no current Task for the "
            "stable identity, operational account. Dependencies are "
            "advisory: when GitHub reports a positive count of open blockers "
            "(warning 'outstanding' with outstanding_count) or the "
            "dependency status is explicitly unknown (warning 'unknown'), "
            "the tool returns outcome 'confirmation_required' with the "
            "issue's native link and NO Task — inform the Owner or act "
            "under explicit delegated authority, then re-invoke with the "
            "matching dependencies_acknowledgement ({kind: 'outstanding', "
            "outstanding_count: N} or {kind: 'unknown'}); never auto-confirm "
            "a warning from OAuth consent alone. A re-invocation re-proves "
            "everything freshly: a changed warning returns the new warning, "
            "a now-clear issue creates without one. An offered create_task "
            "action is navigation, never authorization, and a concurrent "
            "duplicate converges onto the existing current Task with "
            "created=false, preserving exactly one current Task per issue. "
            "A successful intake creates a ready_to_plan Task and never "
            "enqueues or plans; follow with get_task, then start_task with "
            "the returned state_token when the Owner decides to start."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "repository_id": UUID_FIELD,
                "issue_number": _ISSUE_NUMBER_FIELD,
                "github_issue_id": {
                    "type": "integer",
                    "minimum": 1,
                    "description": (
                        "the caller's expected stable GitHub issue ID of the "
                        "addressed issue number (issue #610): the command proves "
                        "the fresh provider issue matches BOTH the address and "
                        "this stable identity before admission"
                    ),
                },
                "dependencies_acknowledgement": {
                    "type": "object",
                    "properties": {
                        "kind": {
                            "type": "string",
                            "enum": ["outstanding", "unknown"],
                            "description": (
                                "'outstanding' acknowledges the reported count "
                                "of open blockers and requires "
                                "outstanding_count; 'unknown' acknowledges the "
                                "explicitly unknown dependency status and must "
                                "not carry a count"
                            ),
                        },
                        "outstanding_count": {
                            "type": "integer",
                            "minimum": 1,
                            "description": (
                                "the exact positive outstanding count the "
                                "previous confirmation_required warning reported"
                            ),
                        },
                    },
                    "required": ["kind"],
                    "additionalProperties": False,
                    "allOf": [
                        {
                            "if": {"properties": {"kind": {"const": "outstanding"}}},
                            "then": {"required": ["outstanding_count"]},
                        },
                        {
                            "if": {"properties": {"kind": {"const": "unknown"}}},
                            "then": {"not": {"required": ["outstanding_count"]}},
                        },
                    ],
                },
            },
            ["workspace_id", "repository_id", "issue_number", "github_issue_id"],
            additional_properties=True,
        ),
        output_schema=_CREATE_TASK_RESULT_SCHEMA,
        annotations=tool_annotations(open_world=True),
    ),
    Tool(
        name="start_task",
        title="Start Task",
        description=(
            "Start the exact current Task through the queue-first Owner "
            "Start: workspace_id and task_id from get_task, plus its exact "
            "current state_token — a stale or missing token is refused and "
            "applies nothing. The command freshly re-proves the exact "
            "authority and full GitHub eligibility, then commits the "
            "queued entry with the frozen requirements fingerprint and the "
            "then-current budget in one guarded write. Acceptance means "
            "enqueue, never FIFO admission, READY sessions, or completed "
            "planning; queue_wake_outcome is the separately-typed post-"
            "commit wake delivery evidence and a refused, uncertain or "
            "unwired wake never reverses the committed queue entry. "
            "Re-query get_task for current state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_START_TASK_RESULT_SCHEMA,
        annotations=tool_annotations(open_world=True),
    ),
    Tool(
        name="abort_task",
        title="Abort Task",
        description=(
            "Interrupt the exact authorized active Task's workflow activity: "
            "workspace_id and task_id from get_task plus its exact current "
            "state_token. The atomic OWNER_ABORT blocking composition — the "
            "owner_action_required block, its pending gate, and the one-shot "
            "exact-session Interrupt intents — commits before any runtime "
            "I/O, and the interruption targets are derived from the Task's "
            "durable admitted-operation evidence, never a caller-selected "
            "role list. The response projects each exact target's separately-"
            "typed dispatch facts: an acknowledged Interrupt is never "
            "settlement. This is not cancel_task and not an arbitrary "
            "runtime interrupt; an already-blocked Task aborts to the typed "
            "conflict. Subsequent state comes from get_task."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_ABORT_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="resume_task",
        title="Resume Task",
        description=(
            "Reauthorize the exact blocked Task's work on its original "
            "session through the exact current pending OWNER_ABORT gate (or "
            "the BLOCK_RESOLUTION gate whose block positively evidences an "
            "unexpectedly interrupted turn): workspace_id, task_id and "
            "owner_gate_id from get_task plus its exact current state_token. "
            "Invoke resume_task only when get_task offers 'resume' for the "
            "current gate: the backend offers it only where the durable "
            "facts positively establish the interrupted-turn continuation of "
            "the original authorized autonomous operation — this is "
            "interrupted-turn continuation, not generic recovery, not a "
            "retry, and not a 'try again' prompt for a failed or refused "
            "turn. The service independently proves the interrupted session "
            "identities, the positive interruption evidence, and no "
            "independently outstanding or uncertain runtime work — a blocked "
            "Task whose block cannot prove a safe interrupted operation is "
            "refused with no state change, and an offered action is neither "
            "an authorization grant nor a guarantee of continuation. The "
            "committed authorization arranges the one-shot original-session "
            "continuation; continuation_outcome is delivery evidence only "
            "and never implies a model result. Re-query get_task for current "
            "state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_CONTINUATION_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True),
    ),
    Tool(
        name="cancel_task",
        title="Cancel Task",
        description=(
            "Cancel the exact Task from a current safely inactive state — "
            "the shared command serving both the Task-level offering and the "
            "current gate's menu, with no gate identifier: workspace_id and "
            "task_id from get_task plus its exact current state_token. The "
            "canonical PR facts are established before any irreversible "
            "mutation and the guarded terminalization commits atomically "
            "(the exact current gate resolved with truthful OWNER "
            "provenance, the OPEN ReviewLoops closed, the one-shot PR-close "
            "obligation recorded when applicable); a PR already confirmed "
            "merged routes to the shared completion instead of an Owner "
            "CANCELLED claim. A committed terminalization can truthfully "
            "coexist with a still-null archived_at (mandatory archival is "
            "the terminal finalizer's follow-up). Cancel never purges and "
            "never deletes GitHub artifacts; Cancel is not Interrupt — "
            "subsequent state comes from get_task."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_CANCEL_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="abandon_task",
        title="Abandon Task",
        description=(
            "Permanently abandon the exact stranded planning Task (issue "
            "#575 shape): workspace_id and task_id from get_task plus its "
            "exact current state_token and the explicit "
            "acknowledge_uncertain_delivery Owner decision. Eligible only "
            "for the pre-implementation planning-revision shape whose "
            "current BLOCK_RESOLUTION gate is bound to the "
            "runtime_delivery_uncertain block with conservatively "
            "unclassified effect evidence, exactly one claimed "
            "planning_revise_dispatch send claim, its one correlated claimed "
            "receipt with no acknowledged admission and no staged "
            "completion, zero authorized retries, and no ordinary exit. The "
            "release condition is the bounded run-activity inspection of "
            "both exact bound sessions through the status-only Hub run.list "
            "seam: an active or queued run, a failed consultation, or an "
            "inconclusive verdict refuses without mutation. The "
            "acknowledgement accepts the residual native execution and "
            "token-consumption risk WITHOUT proving non-delivery and "
            "authorizes permanent abandonment only: the guarded CANCELLED "
            "terminalization commits atomically (the exact current gate "
            "resolved with truthful OWNER provenance, the open ReviewLoops "
            "closed) and the archive-only final finalization follows — no "
            "checkout cleanup. The stranded claim, receipt, uncertainty, and "
            "costs are never re-statused and stay auditable; a fresh Task "
            "can start on the same issue after the archival. Subsequent "
            "state comes from get_task."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "state_token": UUID_FIELD,
                "acknowledge_uncertain_delivery": {"type": "boolean"},
            },
            [
                "workspace_id",
                "task_id",
                "state_token",
                "acknowledge_uncertain_delivery",
            ],
            additional_properties=True,
        ),
        output_schema=_ABANDON_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="authorize_implementation",
        title="Authorize Implementation",
        description=(
            "Approve the exact current pending implementation-authorization "
            "gate (workspace_id, task_id and owner_gate_id from get_task's "
            "current gate, bound to the review-cleared plan revision) under "
            "its exact current state_token. One synchronous committed "
            "decision: the gate resolves APPROVED with truthful OWNER "
            "provenance, the planning loop closes, and the Task moves to "
            "implementing under a rotated token — or the stale/conflicting "
            "command is refused and applies nothing. This authorizes "
            "implementation; it never approves completed code. "
            "continuation_outcome is the separately-typed follow-on delivery "
            "evidence (accepted_for_delivery, known_refused, uncertain) — a "
            "refused or uncertain continuation never fails or reverses the "
            "committed approval. Re-query get_task for current state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_APPROVAL_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True),
    ),
    Tool(
        name="authorize_pr_publication",
        title="Authorize PR Publication",
        description=(
            "Approve publication of the exact gate's committed head through "
            "the exact current pending PR-authorization gate (workspace_id, "
            "task_id and owner_gate_id from get_task) under its exact "
            "current state_token, against the verified canonical branch and "
            "GitHub-observed head SHA the gate binds. One synchronous "
            "committed decision under a rotated token while the Task stays "
            "waiting_for_owner — this approval is neither a transition nor "
            "PR creation, and it authorizes publication continuation, never "
            "proving a PR exists. continuation_outcome is the separately-"
            "typed PR-composition delivery evidence; a refused or uncertain "
            "continuation never fails or reverses the committed approval. "
            "Re-query get_task for current state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_APPROVAL_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True),
    ),
    Tool(
        name="approve_and_merge_pr",
        title="Approve and Merge PR",
        description=(
            "Approve the exact current merge decision gate and command the "
            "exact-head merge: workspace_id, task_id and owner_gate_id from "
            "get_task, the Reviewer-accepted canonical PR head, and the "
            "exact current state_token. The Owner-accountable command "
            "reconciles the canonical PR authoritatively, proves the source "
            "issue open, and runs the exact-head merge under the "
            "authenticated Owner's own GitHub user-write authority — a real "
            "GitHub effect. The result maps the service's classified "
            "outcome kinds verbatim and is never unconditional success: "
            "'completed' confirms the GitHub-confirmed merge (with the "
            "committed terminalization facts; archival is the terminal "
            "finalizer's follow-up), 'retry_gate_installed' installs a NEW "
            "pending gate, 'retry_authorized' documents the durably "
            "authorized bounded retry, and the blocked kinds document the "
            "applied blocking condition. merge_rejection preserves the "
            "bounded reason of a definitive GitHub merge rejection — "
            "including when a fresh retry gate is installed: 'not_mergeable' "
            "is GitHub's documented broad refusal, 'unknown' directs the "
            "Owner to the actual PR, and merge_state_support 'behind' — "
            "supporting evidence only, never the refusal's cause — means the "
            "fresh exact-head PR observation reports the branch behind its "
            "base, so the Owner/Operator updates the branch (merge or rebase "
            "as appropriate) and finishes the merge directly in GitHub. A "
            "proven pre-delivery failure or an uncertain merge send carries "
            "no refusal evidence; uncertainty about the follow-up "
            "reconciliation read does not erase a known refusal — a refused "
            "merge whose reconciliation read failed returns "
            "'blocked_uncertain' with the classification and no merge-state "
            "support. An uncertain outcome blocks. Re-query get_task for "
            "current state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_MERGE_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="ignore_github_source_change",
        title="Ignore GitHub Source Change",
        description=(
            "Acknowledge the exact observed GitHub issue change on the exact "
            "current pending GITHUB_ISSUE_CHANGE gate (workspace_id, task_id "
            "and owner_gate_id from get_task) under its exact current "
            "state_token: the gate and its sole unresolved block resolve "
            "APPROVED with truthful OWNER provenance, the Task's single "
            "source fingerprint is overwritten with the exact observed value "
            "the block carries (freshly re-proven against the authoritative "
            "GitHub issue), and the interrupted approval boundary "
            "re-presents its existing approval gate in the same atomic "
            "commit. This acknowledges the exact observed change — never a "
            "blanket future permission — and the re-presented gate is the "
            "committed handoff the Owner addresses next through "
            "authorize_implementation or authorize_pr_publication. A refusal "
            "applies nothing: the Task stays blocked at the pending gate. "
            "Re-query get_task for the re-presented gate and state_token."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_IGNORE_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="continue_task_after_cost_limit",
        title="Continue Task After Cost Limit",
        description=(
            "Refresh the spending allowance and reauthorize the work on the "
            "exact current pending COST_LIMIT gate (workspace_id, task_id "
            "and owner_gate_id from get_task) under its exact current "
            "state_token: the gate and its sole unresolved block resolve, "
            "the guarded pre-block status restores under a rotated token "
            "carrying the refreshed effective cumulative spending threshold "
            "(latest retained known spend plus the frozen original budget), "
            "and the committed authorization arranges the one-shot "
            "original-session continuation. This refreshes the authorized "
            "spending threshold — never an unlimited budget, never a new "
            "dispatch. continuation_outcome is delivery evidence only and "
            "never implies a model result; the settled gate and block are "
            "never reopened. Re-query get_task for current state."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "task_id": UUID_FIELD,
                "owner_gate_id": UUID_FIELD,
                "state_token": UUID_FIELD,
            },
            ["workspace_id", "task_id", "owner_gate_id", "state_token"],
            additional_properties=True,
        ),
        output_schema=_COST_CONTINUE_OUTCOME_SCHEMA,
        annotations=tool_annotations(destructive=True),
    ),
)

# The exact assigned catalog: exactly the 21 approved identifiers, no extras.
# Issue #575 adds the Owner's controlled abandonment to the approved workflow
# vocabulary as a deliberate extension.
assert len(WORKFLOW_CATALOG_TOOLS) == 21, "the approved C4 catalog is exactly 21 tools"
