"""The approved C2 tool catalog for the Core MCP server (issue #541).

The exact 20-tool AX catalog assigned to the Workspace & GitHub leaf,
expressed as native SDK ``Tool`` advertisements: every entry carries its
exact scoped identifier, a human-readable title, a self-contained
description (prerequisites and follow-ups named by exact registered tool
names), a typed ``inputSchema``/``outputSchema``, and explicit standard
annotations reflecting the tool's actual effects. No production
placeholders, no synthetic capabilities, and no general executor: later AX
leaves (issues #542/#543) extend the catalog with their own leaf modules
without redefining this one.

The input/output schemas are the contract the MCP layer validates and
projects against — the semantics stay the shared services'. Projections
mirror the established REST wire shapes (identity/timestamp fields, the
claim/observation trust boundary, the canonical decimal text for exact USD
amounts) without importing the FastAPI DTOs.
"""

from __future__ import annotations

from mcp_types import Tool, ToolAnnotations

__all__ = ["MCP_SERVER_INSTRUCTIONS", "CATALOG_TOOLS"]

# The concise standard server instructions field: product/resource navigation
# only. Every tool remains understandable without it — descriptions are
# self-contained, and these instructions never introduce a rule the tools do
# not already enforce.
MCP_SERVER_INSTRUCTIONS = (
    "OpenOrc is a Cline-first, runtime-neutral control plane for governed "
    "GitHub-backed engineering. Navigate Workspace → Project → Repository: "
    "start from list_workspaces, address every Workspace-scoped tool with a "
    "Workspace ID, and discover Projects, Repositories and GitHub "
    "installations through the list_* tools. Claims and routes are unverified "
    "Owner configuration — establish recorded facts with request_github_refresh "
    "and re-read the affected resources afterwards. Current Workspace settings "
    "are always read through get_workspace, never assumed from a change result."
)


def _object(
    properties: dict[str, object],
    required: list[str],
    *,
    additional_properties: bool = False,
    conditionals: list[dict[str, object]] | None = None,
) -> dict[str, object]:
    """One typed object schema (draft 2020-12).

    ``additional_properties=True`` closes the object: undeclared properties
    are rejected as invalid requests, so a misspelled identifier can never
    be silently ignored. ``conditionals`` carries draft-2020-12 ``if/then``
    refinements for tools whose required properties depend on a declared
    discriminator value.
    """
    schema: dict[str, object] = {"type": "object", "properties": properties, "required": required}
    if additional_properties:
        schema["additionalProperties"] = False
    if conditionals:
        schema["allOf"] = conditionals
    return schema


def _nullable(schema: dict[str, object]) -> dict[str, object]:
    """One object-typed field that is also legitimately null (absent block)."""
    return {**schema, "type": ["object", "null"]}


def _annotations(
    *,
    read_only: bool = False,
    destructive: bool = False,
    idempotent: bool = False,
    open_world: bool = False,
) -> ToolAnnotations:
    """One explicit standard annotation set reflecting actual effects."""
    return ToolAnnotations(
        read_only_hint=read_only,
        destructive_hint=destructive,
        idempotent_hint=idempotent,
        open_world_hint=open_world,
    )


# --- shared field schemas -----------------------------------------------------

_UUID = {"type": "string", "format": "uuid"}
_INT = {"type": "integer"}
_TEXT = {"type": "string"}
_DATE_TIME = {"type": "string", "format": "date-time"}
# Exact USD amounts are canonical decimal text (never a binary float), like
# the REST wire contract; requests may carry the text or a JSON number, and
# explicit null disables the spending policy.
_EXACT_USD = {
    "type": ["string", "number", "null"],
    "description": (
        "Exact decimal USD amount as canonical decimal text (never a binary "
        "float); null disables the spending policy."
    ),
}

# --- shared record schemas ----------------------------------------------------

# The durable Workspace read model: identity, timestamps, and first-class
# settings (exact USD budget as canonical decimal text; null disabled).
_WORKSPACE_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": _UUID,
        "owner_profile_id": _UUID,
        "name": _TEXT,
        "created_at": _DATE_TIME,
        "updated_at": _DATE_TIME,
        "review_iteration_limit": _INT,
        "guidance": _TEXT,
        "default_task_budget_usd": _EXACT_USD,
    },
    "required": [
        "id",
        "owner_profile_id",
        "name",
        "created_at",
        "updated_at",
        "review_iteration_limit",
        "guidance",
        "default_task_budget_usd",
    ],
}
_PROJECT_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": _UUID,
        "workspace_id": _UUID,
        "name": _TEXT,
        "created_at": _DATE_TIME,
        "updated_at": _DATE_TIME,
    },
    "required": ["id", "workspace_id", "name", "created_at", "updated_at"],
}
_REPOSITORY_OBSERVATION_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "owner_login": _TEXT,
        "name": _TEXT,
        "html_url": _TEXT,
        "is_private": {"type": "boolean"},
        "default_branch": {"type": ["string", "null"]},
    },
    "required": ["owner_login", "name", "html_url", "is_private", "default_branch"],
}
_REPOSITORY_ROUTE_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "installation_id": _UUID,
        "github_installation_id": _INT,
    },
    "required": ["installation_id", "github_installation_id"],
}
_REPOSITORY_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": _UUID,
        "project_id": _UUID,
        "workspace_id": _UUID,
        "github_repository_id": _INT,
        "observed": _nullable(_REPOSITORY_OBSERVATION_SCHEMA),
        "installation_route": _nullable(_REPOSITORY_ROUTE_SCHEMA),
        "created_at": _DATE_TIME,
        "updated_at": _DATE_TIME,
    },
    "required": [
        "id",
        "project_id",
        "workspace_id",
        "github_repository_id",
        "observed",
        "installation_route",
        "created_at",
        "updated_at",
    ],
}

_INSTALLATION_OBSERVATION_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "github_account_id": _INT,
        "account_login": _TEXT,
        "account_type": _TEXT,
        "suspended_at": {"type": ["string", "null"], "format": "date-time"},
    },
    "required": ["github_account_id", "account_login", "account_type", "suspended_at"],
}
_INSTALLATION_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": _UUID,
        "workspace_id": _UUID,
        "github_installation_id": _INT,
        "observed": _nullable(_INSTALLATION_OBSERVATION_SCHEMA),
        "created_at": _DATE_TIME,
        "updated_at": _DATE_TIME,
    },
    "required": [
        "id",
        "workspace_id",
        "github_installation_id",
        "observed",
        "created_at",
        "updated_at",
    ],
}
_PENDING_FLOW_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "purpose": _TEXT,
        "started_at": _DATE_TIME,
        "expires_at": _DATE_TIME,
    },
    "required": ["purpose", "started_at", "expires_at"],
}
_AUTHORIZATION_STATUS_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "status": {"type": "string", "enum": ["missing", "active", "revoked"]},
        "github_user_id": {"type": ["integer", "null"]},
        "github_login": {"type": ["string", "null"]},
        "authorized_at": {"type": ["string", "null"], "format": "date-time"},
        "refresh_expires_at": {"type": ["string", "null"], "format": "date-time"},
        "pending_flow": _nullable(_PENDING_FLOW_SCHEMA),
    },
    "required": [
        "status",
        "github_user_id",
        "github_login",
        "authorized_at",
        "refresh_expires_at",
        "pending_flow",
    ],
}
_FLOW_START_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "authorize_url": _TEXT,
        "purpose": _TEXT,
        "expires_at": _DATE_TIME,
    },
    "required": ["authorize_url", "purpose", "expires_at"],
}

_REFRESH_ADMISSION_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "refresh_id": _UUID,
        "workspace_id": _UUID,
        "repository_id": {"type": ["string", "null"], "format": "uuid"},
        "status": _TEXT,
    },
    "required": ["refresh_id", "workspace_id", "repository_id", "status"],
}
_REFRESH_SUMMARY_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "repositories_checked": {"type": ["integer", "null"]},
        "issues_discovered": {"type": ["integer", "null"]},
        "issues_updated": {"type": ["integer", "null"]},
        "issues_closed": {"type": ["integer", "null"]},
        "pull_requests_checked": {"type": ["integer", "null"]},
    },
    "required": [
        "repositories_checked",
        "issues_discovered",
        "issues_updated",
        "issues_closed",
        "pull_requests_checked",
    ],
}
_REFRESH_UNIT_ERROR_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "family": _TEXT,
        "code": _TEXT,
        "workspace_id": {"type": ["string", "null"], "format": "uuid"},
        "repository_id": {"type": ["string", "null"], "format": "uuid"},
        "github_issue_id": {"type": ["integer", "null"]},
        "delivery_guid": {"type": ["string", "null"]},
    },
    "required": [
        "family",
        "code",
        "workspace_id",
        "repository_id",
        "github_issue_id",
        "delivery_guid",
    ],
}
_REFRESH_STATUS_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "refresh_id": _UUID,
        "workspace_id": _UUID,
        "repository_id": {"type": ["string", "null"], "format": "uuid"},
        "status": _TEXT,
        "started_at": {"type": ["string", "null"], "format": "date-time"},
        "completed_at": {"type": ["string", "null"], "format": "date-time"},
        "summary": _nullable(_REFRESH_SUMMARY_SCHEMA),
        "errors": {"type": "array", "items": _REFRESH_UNIT_ERROR_SCHEMA},
    },
    "required": [
        "refresh_id",
        "workspace_id",
        "repository_id",
        "status",
        "started_at",
        "completed_at",
        "summary",
        "errors",
    ],
}
_GUIDANCE_CHANGE_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {"workspace_id": _UUID, "changed": {"type": "boolean"}},
    "required": ["workspace_id", "changed"],
}
_REVIEW_LIMIT_CHANGE_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "workspace_id": _UUID,
        "changed": {"type": "boolean"},
        "previous_review_iteration_limit": _INT,
        "new_review_iteration_limit": _INT,
    },
    "required": [
        "workspace_id",
        "changed",
        "previous_review_iteration_limit",
        "new_review_iteration_limit",
    ],
}
_BUDGET_CHANGE_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "workspace_id": _UUID,
        "changed": {"type": "boolean"},
        "previous_default_task_budget_usd": _EXACT_USD,
        "new_default_task_budget_usd": _EXACT_USD,
    },
    "required": [
        "workspace_id",
        "changed",
        "previous_default_task_budget_usd",
        "new_default_task_budget_usd",
    ],
}


def _list_of(item_schema: dict[str, object]) -> dict[str, object]:
    """The complete-collection result envelope: every authorized record, no cap.

    The ``items`` envelope keeps the legacy-negotiation structural
    restriction (``structuredContent`` is a JSON object at its root) while
    carrying the complete deterministic collection the owning service
    returns.
    """
    return {
        "type": "object",
        "properties": {"items": {"type": "array", "items": item_schema}},
        "required": ["items"],
    }


# --- the approved catalog (exact identifiers) ---------------------------------

_CATALOG_TOOLS: tuple[Tool, ...] = (
    Tool(
        name="list_workspaces",
        title="List Workspaces",
        description=(
            "List every Workspace owned by the authenticated Profile — the "
            "starting point of the navigation: no caller-supplied Profile is "
            "taken, identity comes from the verified session. Use a "
            "Workspace ID from this result with every other Workspace-scoped "
            "tool (get_workspace, list_projects, list_repositories, "
            "list_github_installations, request_github_refresh). The result "
            "is the complete collection; it is never truncated."
        ),
        input_schema=_object({}, []),
        output_schema=_list_of(_WORKSPACE_SCHEMA),
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="get_workspace",
        title="Get Workspace",
        description=(
            "Inspect one Workspace and its current settings (guidance prose, "
            "review-loop iteration limit, default Task USD budget) using its "
            "ID from list_workspaces. This is the canonical settings read: "
            "after any set_workspace_* change, re-query this tool for the "
            "current values instead of assuming from the change result."
        ),
        input_schema=_object({"workspace_id": _UUID}, ["workspace_id"]),
        output_schema=_WORKSPACE_SCHEMA,
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="create_workspace",
        title="Create Workspace",
        description=(
            "Create one Workspace owned by the authenticated Profile using a "
            "non-blank name of at most 200 characters, and return its read "
            "model. The owner is always the authenticated Profile. Repeating "
            "the call with the same name creates another Workspace — it is "
            "not an idempotent upsert. Follow with list_projects or "
            "create_project to build out the Workspace."
        ),
        input_schema=_object({"name": _TEXT}, ["name"]),
        output_schema=_WORKSPACE_SCHEMA,
        annotations=_annotations(destructive=False),
    ),
    Tool(
        name="set_workspace_guidance",
        title="Set Workspace Guidance",
        description=(
            "Replace the Workspace guidance prose; a blank value clears it. "
            "Inspect the current value through get_workspace first. Returns "
            "only whether the committed value changed — re-query "
            "get_workspace for the current prose. The authorized change "
            "commits the workspace_configuration_changed workflow event "
            "(safe identifiers only, no guidance contents)."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "guidance": _TEXT},
            ["workspace_id", "guidance"],
        ),
        output_schema=_GUIDANCE_CHANGE_SCHEMA,
        annotations=_annotations(destructive=True, idempotent=True),
    ),
    Tool(
        name="set_workspace_review_iteration_limit",
        title="Set Workspace Review Iteration Limit",
        description=(
            "Set the review-loop iteration limit (a positive integer) for "
            "future review loops only — existing loops keep their own stored "
            "limit. Inspect the current value through get_workspace first; "
            "the committed change is announced by the "
            "workspace_configuration_changed workflow event and the current "
            "value is always read through get_workspace."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "review_iteration_limit": _INT},
            ["workspace_id", "review_iteration_limit"],
        ),
        output_schema=_REVIEW_LIMIT_CHANGE_SCHEMA,
        annotations=_annotations(destructive=True, idempotent=True),
    ),
    Tool(
        name="set_workspace_default_task_budget",
        title="Set Workspace Default Task Budget",
        description=(
            "Set the default Task budget in USD for future Tasks (an exact "
            "decimal amount; explicit null disables the spending policy — "
            "never zero). Already-started Tasks keep the authorization they "
            "were started with. Inspect get_workspace first; the committed "
            "change is announced by the workspace_configuration_changed "
            "workflow event and the current value is read through "
            "get_workspace."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "default_task_budget_usd": _EXACT_USD},
            ["workspace_id", "default_task_budget_usd"],
        ),
        output_schema=_BUDGET_CHANGE_SCHEMA,
        annotations=_annotations(destructive=True, idempotent=True),
    ),
    Tool(
        name="list_projects",
        title="List Projects",
        description=(
            "List the Projects of one Workspace (its ID from list_workspaces) "
            "in the service's deterministic order — the complete collection, "
            "never truncated. Use a Project ID with claim_repository; create "
            "more with create_project."
        ),
        input_schema=_object({"workspace_id": _UUID}, ["workspace_id"]),
        output_schema=_list_of(_PROJECT_SCHEMA),
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="create_project",
        title="Create Project",
        description=(
            "Create one Project with a non-blank Owner-authored name (at most "
            "200 characters) in an addressed Workspace. No external GitHub "
            "project effect exists. Follow with claim_repository to map a "
            "GitHub repository into the new Project."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "name": _TEXT},
            ["workspace_id", "name"],
        ),
        output_schema=_PROJECT_SCHEMA,
        annotations=_annotations(destructive=False),
    ),
    Tool(
        name="list_repositories",
        title="List Repositories",
        description=(
            "List the Workspace's Repository mapping records (Workspace ID "
            "from list_workspaces) — the complete collection, never "
            "truncated. Each record carries its claim/observation state "
            "verbatim: a null observed block is an unverified claim, and the "
            "configured installation route is a configuration fact — never "
            "live GitHub freshness and never access or permission. Follow "
            "with get_repository, and refresh recorded facts with "
            "request_github_refresh."
        ),
        input_schema=_object({"workspace_id": _UUID}, ["workspace_id"]),
        output_schema=_list_of(_REPOSITORY_SCHEMA),
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="get_repository",
        title="Get Repository",
        description=(
            "Inspect one exact Workspace Repository mapping using its ID from "
            "list_repositories: the stable external GitHub repository ID, its "
            "observed block (only trusted GitHub reconciliation populates it), "
            "and its configured installation route. Not live GitHub freshness "
            "— request_github_refresh (with get_github_refresh_status) "
            "updates recorded facts; bind_repository_installation changes the "
            "route."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "repository_id": _UUID},
            ["workspace_id", "repository_id"],
        ),
        output_schema=_REPOSITORY_SCHEMA,
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="claim_repository",
        title="Claim Repository",
        description=(
            "Record one known stable external GitHub repository ID into an "
            "exact Workspace Project (Project ID from list_projects; the "
            "external ID is supplied by the Owner when not already known). "
            "This is unverified Owner configuration — not external repository "
            "creation and not verified access — and a duplicate identity "
            "within the Workspace is a conflict. Follow with get_repository, "
            "then bind_repository_installation and request_github_refresh as "
            "appropriate."
        ),
        input_schema=_object(
            {
                "workspace_id": _UUID,
                "project_id": _UUID,
                "github_repository_id": _INT,
            },
            ["workspace_id", "project_id", "github_repository_id"],
        ),
        output_schema=_REPOSITORY_SCHEMA,
        annotations=_annotations(destructive=False),
    ),
    Tool(
        name="bind_repository_installation",
        title="Bind Repository Installation",
        description=(
            "Bind or replace the exact Repository's configured installation "
            "route using an installation record from list_github_installations "
            "(the record's id). Configuration is not access proof, and the "
            "addressed installation must belong to the same Workspace. "
            "Re-query get_repository after binding, and refresh recorded "
            "facts with request_github_refresh."
        ),
        input_schema=_object(
            {
                "workspace_id": _UUID,
                "repository_id": _UUID,
                "installation_id": _UUID,
            },
            ["workspace_id", "repository_id", "installation_id"],
        ),
        output_schema=_REPOSITORY_SCHEMA,
        annotations=_annotations(destructive=True),
    ),
    Tool(
        name="list_github_installations",
        title="List GitHub Installations",
        description=(
            "List the Workspace's recorded installation claims and their "
            "trusted observed facts (Workspace ID from list_workspaces) — the "
            "complete collection, never truncated. A null observed block is "
            "an unverified claim; recorded status is durable evidence, never "
            "live GitHub freshness, and never access or permission. Use "
            "record ids with bind_repository_installation, re-query "
            "get_github_installation, and refresh facts with "
            "request_github_refresh."
        ),
        input_schema=_object({"workspace_id": _UUID}, ["workspace_id"]),
        output_schema=_list_of(_INSTALLATION_SCHEMA),
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="get_github_installation",
        title="Get GitHub Installation",
        description=(
            "Inspect one exact Workspace installation mapping using its ID "
            "from list_github_installations: the stable external installation "
            "ID and its observed account block (only trusted GitHub "
            "reconciliation populates it). A foreign or absent installation "
            "is a uniform not-available outcome."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "installation_id": _UUID},
            ["workspace_id", "installation_id"],
        ),
        output_schema=_INSTALLATION_SCHEMA,
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="claim_github_installation",
        title="Claim GitHub Installation",
        description=(
            "Record one known stable external GitHub installation ID in the "
            "Workspace — not an App installation and not access proof; "
            "duplicate claims follow the existing idempotency contract and "
            "return the durable record unchanged. Re-query "
            "list_github_installations or get_github_installation afterwards, "
            "and request_github_refresh to let trusted reconciliation "
            "establish the observed facts."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "github_installation_id": _INT},
            ["workspace_id", "github_installation_id"],
        ),
        output_schema=_INSTALLATION_SCHEMA,
        annotations=_annotations(idempotent=True),
    ),
    Tool(
        name="get_github_authorization_status",
        title="Get GitHub Authorization Status",
        description=(
            "Read the authenticated Profile's safe durable GitHub user-write "
            "authorization state: missing/active/revoked, the proven GitHub "
            "user identity, the authorization and refresh-expiry instants, "
            "and any pending flow's purpose and window. Not fresh GitHub "
            "state, not MCP OAuth consent, and never a credential. For the "
            "Owner's browser flow: start_github_authorization or "
            "start_github_reauthorization, then re-query this tool."
        ),
        input_schema=_object({}, []),
        output_schema=_AUTHORIZATION_STATUS_SCHEMA,
        annotations=_annotations(read_only=True),
    ),
    Tool(
        name="start_github_authorization",
        title="Start GitHub Authorization",
        description=(
            "Initiate the existing initial GitHub user-authorization flow "
            "when eligible and return its supported Owner browser URL; the "
            "Owner completes the native authorization externally. Starting "
            "over an already-active authorization is a conflict — "
            "start_github_reauthorization is the supported action there. "
            "Re-query get_github_authorization_status afterwards; on "
            "uncertainty consult the status instead of repeating the start."
        ),
        input_schema=_object({}, []),
        output_schema=_FLOW_START_SCHEMA,
        annotations=_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="start_github_reauthorization",
        title="Start GitHub Reauthorization",
        description=(
            "Initiate the existing reauthorization flow when eligible, over "
            "the Profile's recorded authorization (active or revoked — "
            "re-establishment is the recovery path). Supersession, "
            "revocation fencing, and browser completion remain service-owned. "
            "Starting with no authorization row at all is a conflict — "
            "start_github_authorization is the supported action there. "
            "Re-query get_github_authorization_status afterwards."
        ),
        input_schema=_object({}, []),
        output_schema=_FLOW_START_SCHEMA,
        annotations=_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="request_github_refresh",
        title="Request GitHub Refresh",
        description=(
            "Request one explicit scoped GitHub refresh under the declared "
            "scope discriminator: scope 'workspace' with only the Workspace "
            "ID, or scope 'repository' additionally requiring the exact "
            "repository_id (from list_repositories) — there is no implicit "
            "widening, and any undeclared property is rejected. Acceptance "
            "is not execution or completion: pass the returned refresh ID to "
            "get_github_refresh_status, and re-read the affected resources "
            "after completion. An overlapping active refresh in the same "
            "scope is a conflict."
        ),
        input_schema=_object(
            {
                "scope": {
                    "type": "string",
                    "enum": ["workspace", "repository"],
                    "description": (
                        "'workspace' refreshes the whole Workspace; "
                        "'repository' additionally requires the exact "
                        "repository_id — the scope is never widened."
                    ),
                },
                "workspace_id": _UUID,
                "repository_id": _UUID,
            },
            ["scope", "workspace_id"],
            additional_properties=True,
            conditionals=[
                {
                    "if": {"properties": {"scope": {"const": "repository"}}, "required": ["scope"]},
                    "then": {"required": ["repository_id"]},
                },
                {
                    "if": {"properties": {"scope": {"const": "workspace"}}, "required": ["scope"]},
                    "then": {"not": {"required": ["repository_id"]}},
                },
            ],
        ),
        output_schema=_REFRESH_ADMISSION_SCHEMA,
        annotations=_annotations(destructive=True, open_world=True),
    ),
    Tool(
        name="get_github_refresh_status",
        title="Get GitHub Refresh Status",
        description=(
            "Read one Workspace-scoped refresh's truthful lifecycle using the "
            "refresh ID from request_github_refresh: status, timestamps, "
            "completion summary counts, and the bounded sanitized per-unit "
            "errors. Reads never mutate; re-read the affected resources "
            "after completion rather than repeating the request."
        ),
        input_schema=_object(
            {"workspace_id": _UUID, "refresh_id": _UUID},
            ["workspace_id", "refresh_id"],
        ),
        output_schema=_REFRESH_STATUS_SCHEMA,
        annotations=_annotations(read_only=True),
    ),
)

# The exact assigned catalog: exactly the 20 approved identifiers, no extras.
CATALOG_TOOLS: tuple[Tool, ...] = _CATALOG_TOOLS
assert len(CATALOG_TOOLS) == 20, "the approved C2 catalog is exactly 20 tools"
