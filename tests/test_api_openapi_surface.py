"""Tests for the public /api/v1 OpenAPI transport contract (issue #369).

The published contract inventory: the exact versioned public paths and their
non-public infrastructure counterparts, the private observer-registration
handshake staying out of the published schema, the declared Supabase
session-JWT bearer security scheme with per-operation security requirements,
stable operation IDs, public tag grouping, and representative documented
error responses. Route behavior keeps its own owning tests; this module owns
the transport-contract surface only.
"""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from openorc import __version__
from openorc.api.app import create_app

_ROLE_BINDING_PATH = "/api/v1/workspaces/{workspace_id}/role-bindings/{role}"
_PROFILE_WORKSPACES_PATH = "/api/v1/profile/workspaces"
_WORKSPACE_PATH = "/api/v1/workspaces/{workspace_id}"
_REVIEW_LIMIT_PATH = "/api/v1/workspaces/{workspace_id}/configuration/review-iteration-limit"
_GUIDANCE_PATH = "/api/v1/workspaces/{workspace_id}/configuration/guidance"
_BUDGET_PATH = "/api/v1/workspaces/{workspace_id}/configuration/default-task-budget"
_CONNECTIONS_PATH = "/api/v1/workspaces/{workspace_id}/connections"
_CONNECTION_PATH = "/api/v1/workspaces/{workspace_id}/connections/{connection_id}"
_CONNECTION_CREDENTIALS_PATH = (
    "/api/v1/workspaces/{workspace_id}/connections/{connection_id}/credentials"
)
_CONNECTION_PROVIDERS_PATH = (
    "/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers"
)
_CONNECTION_PROVIDER_MODELS_PATH = _CONNECTION_PROVIDERS_PATH + "/{provider_id}/models"
_INSTALLATIONS_PATH = "/api/v1/workspaces/{workspace_id}/github/installations"
_INSTALLATION_PATH = "/api/v1/workspaces/{workspace_id}/github/installations/{installation_id}"
_PROJECTS_PATH = "/api/v1/workspaces/{workspace_id}/projects"
_REPOSITORIES_PATH = "/api/v1/workspaces/{workspace_id}/repositories"
_REPOSITORY_PATH = "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}"
_ROUTE_PATH = "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/installation-route"
_DISCUSSION_POST_PATH = (
    "/api/v1/workspaces/{workspace_id}/tasks/{task_id}"
    "/owner-gates/{owner_gate_id}/discussion-message"
)
_DISCUSSION_STATUS_PATH = (
    "/api/v1/workspaces/{workspace_id}/tasks/{task_id}"
    "/owner-gates/{owner_gate_id}/discussion-status"
)
_CONVERSATION_PATH = "/api/v1/workspaces/{workspace_id}/tasks/{task_id}/reviewer-conversation"
_TELEMETRY_PATH = "/api/v1/workspaces/{workspace_id}/tasks/{task_id}/telemetry"
_USER_AUTH_STATUS_PATH = "/api/v1/profile/github-user-authorization"
_USER_AUTH_FLOWS_PATH = "/api/v1/profile/github-user-authorization/flows"
_USER_AUTH_REAUTH_PATH = "/api/v1/profile/github-user-authorization/reauthorization"
_ACCOUNT_DELETION_PATH = "/api/v1/profile/account"
_TASK_PATH = "/api/v1/workspaces/{workspace_id}/tasks/{task_id}"
_TASKS_PATH = "/api/v1/workspaces/{workspace_id}/tasks"
_TASK_HISTORY_PATH = _TASK_PATH + "/history"
_TASK_START_PATH = _TASK_PATH + "/start"
_TASK_ABORT_PATH = _TASK_PATH + "/abort"
_TASK_CANCEL_PATH = _TASK_PATH + "/cancel"
_TASK_ABANDON_PATH = _TASK_PATH + "/abandon"
_GATE_PATH = _TASK_PATH + "/owner-gates/{owner_gate_id}"
_APPROVE_IMPL_PATH = _GATE_PATH + "/approve-implementation-authorization"
_APPROVE_PR_PATH = _GATE_PATH + "/approve-pr-authorization"
_APPROVE_MERGE_PATH = _GATE_PATH + "/approve-merge-decision"
_IGNORE_SOURCE_CHANGE_PATH = _GATE_PATH + "/ignore-source-change"
_CONTINUE_COST_LIMIT_PATH = _GATE_PATH + "/continue-cost-limit"
_RESUME_ABORT_PATH = _GATE_PATH + "/resume-abort"
_WORKSPACE_EVENTS_PATH = "/api/v1/workspaces/{workspace_id}/events"
_TASK_EVENTS_PATH = "/api/v1/workspaces/{workspace_id}/tasks/{task_id}/events"
_WORKSPACE_STREAM_PATH = "/api/v1/workspaces/{workspace_id}/stream"
_REPOSITORY_TASKS_PATH = "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/tasks"
_ISSUE_TASKS_PATH = (
    "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}"
    "/issues/by-id/{github_issue_id}/tasks"
)
_ISSUE_CREATE_TASK_PATH = (
    "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}"
    "/issues/by-number/{issue_number}/tasks"
)
_PROJECT_PATH = "/api/v1/workspaces/{workspace_id}/projects/{project_id}"
_ISSUES_PATH = "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues"
_ISSUE_BY_NUMBER_PATH = _ISSUES_PATH + "/by-number/{issue_number}"
_WORKSPACE_REFRESH_PATH = "/api/v1/workspaces/{workspace_id}/refresh"
_REPOSITORY_REFRESH_PATH = "/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/refresh"
_REFRESH_STATUS_PATH = _WORKSPACE_REFRESH_PATH + "/{refresh_id}"

_PUBLIC_V1_OPERATIONS: dict[tuple[str, str], str] = {
    (_PROFILE_WORKSPACES_PATH, "get"): "list_profile_workspaces",
    (_PROFILE_WORKSPACES_PATH, "post"): "create_profile_workspace",
    (_WORKSPACE_PATH, "get"): "get_workspace",
    (_REVIEW_LIMIT_PATH, "put"): "set_workspace_review_iteration_limit",
    (_GUIDANCE_PATH, "put"): "set_workspace_guidance",
    (_BUDGET_PATH, "put"): "set_workspace_default_task_budget",
    (_CONNECTIONS_PATH, "get"): "list_workspace_connections",
    (_CONNECTIONS_PATH, "post"): "create_workspace_connection",
    (_CONNECTION_PATH, "get"): "read_workspace_connection",
    (_CONNECTION_PATH, "put"): "replace_workspace_connection",
    (_CONNECTION_CREDENTIALS_PATH, "post"): "configure_connection_credential",
    (_CONNECTION_CREDENTIALS_PATH, "put"): "rotate_connection_credential",
    (_CONNECTION_PROVIDERS_PATH, "get"): "list_workspace_connection_providers",
    (_CONNECTION_PROVIDER_MODELS_PATH, "get"): "list_workspace_connection_provider_models",
    (_INSTALLATIONS_PATH, "get"): "list_workspace_installation_claims",
    (_INSTALLATIONS_PATH, "post"): "record_workspace_installation_claim",
    (_INSTALLATION_PATH, "get"): "read_workspace_installation_claim",
    (_PROJECTS_PATH, "get"): "list_workspace_projects",
    (_PROJECTS_PATH, "post"): "create_workspace_project",
    (_REPOSITORIES_PATH, "get"): "list_workspace_repositories",
    (_REPOSITORIES_PATH, "post"): "claim_workspace_repository",
    (_REPOSITORY_PATH, "get"): "read_workspace_repository",
    (_ROUTE_PATH, "put"): "bind_repository_installation_route",
    (_ROUTE_PATH, "delete"): "unbind_repository_installation_route",
    (_ROLE_BINDING_PATH, "get"): "get_workspace_role_binding",
    (_ROLE_BINDING_PATH, "put"): "replace_workspace_role_binding",
    (_DISCUSSION_POST_PATH, "post"): "send_owner_gate_discussion_message",
    (_DISCUSSION_STATUS_PATH, "get"): "get_owner_gate_discussion_status",
    (_CONVERSATION_PATH, "get"): "get_task_reviewer_conversation",
    (_TELEMETRY_PATH, "get"): "get_task_telemetry_snapshot",
    (_USER_AUTH_STATUS_PATH, "get"): "read_profile_github_user_authorization",
    (_USER_AUTH_FLOWS_PATH, "post"): "start_github_user_authorization_flow",
    (_USER_AUTH_REAUTH_PATH, "post"): "start_github_user_reauthorization_flow",
    (_USER_AUTH_STATUS_PATH, "delete"): "revoke_profile_github_user_authorization",
    (_WORKSPACE_PATH, "delete"): "delete_workspace",
    (_CONNECTION_PATH, "delete"): "delete_workspace_connection",
    (_CONNECTION_CREDENTIALS_PATH, "delete"): "disconnect_connection_credential",
    (_PROJECT_PATH, "delete"): "delete_workspace_project",
    (_REPOSITORY_PATH, "delete"): "delete_workspace_repository",
    (_TASKS_PATH, "get"): "list_workspace_tasks",
    (_REPOSITORY_TASKS_PATH, "get"): "list_repository_tasks",
    (_ISSUE_TASKS_PATH, "get"): "list_repository_issue_tasks",
    (_ISSUE_CREATE_TASK_PATH, "post"): "create_repository_issue_task",
    (_TASK_PATH, "get"): "get_task",
    (_TASK_HISTORY_PATH, "get"): "get_task_history",
    (_TASK_START_PATH, "post"): "start_task",
    (_TASK_ABORT_PATH, "post"): "abort_task",
    (_TASK_CANCEL_PATH, "post"): "cancel_task",
    (_TASK_ABANDON_PATH, "post"): "abandon_task",
    (_APPROVE_IMPL_PATH, "post"): "approve_implementation_authorization",
    (_APPROVE_PR_PATH, "post"): "approve_pr_authorization",
    (_APPROVE_MERGE_PATH, "post"): "approve_merge_decision",
    (_IGNORE_SOURCE_CHANGE_PATH, "post"): "ignore_github_source_change",
    (_CONTINUE_COST_LIMIT_PATH, "post"): "continue_task_after_cost_limit",
    (_RESUME_ABORT_PATH, "post"): "resume_task_after_abort",
    (_WORKSPACE_EVENTS_PATH, "get"): "list_workspace_events",
    (_TASK_EVENTS_PATH, "get"): "list_task_events",
    (_WORKSPACE_STREAM_PATH, "get"): "stream_workspace_updates",
    (_TASK_PATH, "delete"): "purge_archived_task",
    (_ACCOUNT_DELETION_PATH, "delete"): "delete_account",
    (_ISSUES_PATH, "get"): "list_repository_github_issues",
    (_ISSUE_BY_NUMBER_PATH, "get"): "get_repository_github_issue_by_number",
    (_WORKSPACE_REFRESH_PATH, "post"): "request_workspace_github_refresh",
    (_REPOSITORY_REFRESH_PATH, "post"): "request_repository_github_refresh",
    (_REFRESH_STATUS_PATH, "get"): "get_workspace_github_refresh",
}

_OPERATION_TAGS: dict[tuple[str, str], str] = {
    (_PROFILE_WORKSPACES_PATH, "get"): "workspaces",
    (_PROFILE_WORKSPACES_PATH, "post"): "workspaces",
    (_WORKSPACE_PATH, "get"): "workspaces",
    (_REVIEW_LIMIT_PATH, "put"): "workspaces",
    (_GUIDANCE_PATH, "put"): "workspaces",
    (_BUDGET_PATH, "put"): "workspaces",
    (_CONNECTIONS_PATH, "get"): "connections",
    (_CONNECTIONS_PATH, "post"): "connections",
    (_CONNECTION_PATH, "get"): "connections",
    (_CONNECTION_PATH, "put"): "connections",
    (_CONNECTION_CREDENTIALS_PATH, "post"): "connections",
    (_CONNECTION_CREDENTIALS_PATH, "put"): "connections",
    (_CONNECTION_PROVIDERS_PATH, "get"): "connections",
    (_CONNECTION_PROVIDER_MODELS_PATH, "get"): "connections",
    (_INSTALLATIONS_PATH, "get"): "github-installations",
    (_INSTALLATIONS_PATH, "post"): "github-installations",
    (_INSTALLATION_PATH, "get"): "github-installations",
    (_PROJECTS_PATH, "get"): "projects",
    (_PROJECTS_PATH, "post"): "projects",
    (_REPOSITORIES_PATH, "get"): "repositories",
    (_REPOSITORIES_PATH, "post"): "repositories",
    (_REPOSITORY_PATH, "get"): "repositories",
    (_ROUTE_PATH, "put"): "repositories",
    (_ROUTE_PATH, "delete"): "repositories",
    (_ROLE_BINDING_PATH, "get"): "role-bindings",
    (_ROLE_BINDING_PATH, "put"): "role-bindings",
    (_DISCUSSION_POST_PATH, "post"): "tasks",
    (_DISCUSSION_STATUS_PATH, "get"): "tasks",
    (_CONVERSATION_PATH, "get"): "tasks",
    (_TELEMETRY_PATH, "get"): "tasks",
    (_USER_AUTH_STATUS_PATH, "get"): "github-user-authorization",
    (_USER_AUTH_FLOWS_PATH, "post"): "github-user-authorization",
    (_USER_AUTH_REAUTH_PATH, "post"): "github-user-authorization",
    (_USER_AUTH_STATUS_PATH, "delete"): "github-user-authorization",
    (_WORKSPACE_PATH, "delete"): "workspaces",
    (_CONNECTION_PATH, "delete"): "connections",
    (_CONNECTION_CREDENTIALS_PATH, "delete"): "connections",
    (_PROJECT_PATH, "delete"): "projects",
    (_REPOSITORY_PATH, "delete"): "repositories",
    (_TASKS_PATH, "get"): "tasks",
    (_REPOSITORY_TASKS_PATH, "get"): "tasks",
    (_ISSUE_TASKS_PATH, "get"): "tasks",
    (_ISSUE_CREATE_TASK_PATH, "post"): "tasks",
    (_TASK_PATH, "get"): "tasks",
    (_TASK_HISTORY_PATH, "get"): "tasks",
    (_TASK_START_PATH, "post"): "tasks",
    (_TASK_ABORT_PATH, "post"): "tasks",
    (_TASK_CANCEL_PATH, "post"): "tasks",
    (_TASK_ABANDON_PATH, "post"): "tasks",
    (_APPROVE_IMPL_PATH, "post"): "tasks",
    (_APPROVE_PR_PATH, "post"): "tasks",
    (_APPROVE_MERGE_PATH, "post"): "tasks",
    (_IGNORE_SOURCE_CHANGE_PATH, "post"): "tasks",
    (_CONTINUE_COST_LIMIT_PATH, "post"): "tasks",
    (_RESUME_ABORT_PATH, "post"): "tasks",
    (_WORKSPACE_EVENTS_PATH, "get"): "tasks",
    (_TASK_EVENTS_PATH, "get"): "tasks",
    (_WORKSPACE_STREAM_PATH, "get"): "workspace-stream",
    (_TASK_PATH, "delete"): "tasks",
    (_ACCOUNT_DELETION_PATH, "delete"): "account",
    (_ISSUES_PATH, "get"): "github-issues",
    (_ISSUE_BY_NUMBER_PATH, "get"): "github-issues",
    (_WORKSPACE_REFRESH_PATH, "post"): "github-refresh",
    (_REPOSITORY_REFRESH_PATH, "post"): "github-refresh",
    (_REFRESH_STATUS_PATH, "get"): "github-refresh",
}

_DOCUMENTED_ERROR_STATUSES: dict[tuple[str, str], set[str]] = {
    (_PROFILE_WORKSPACES_PATH, "get"): {"401", "503"},
    (_PROFILE_WORKSPACES_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_WORKSPACE_PATH, "get"): {"401", "404", "503"},
    (_REVIEW_LIMIT_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_GUIDANCE_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_BUDGET_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_CONNECTIONS_PATH, "get"): {"401", "404", "409", "503"},
    (_CONNECTIONS_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_CONNECTION_PATH, "get"): {"401", "404", "409", "503"},
    (_CONNECTION_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_CONNECTION_CREDENTIALS_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_CONNECTION_CREDENTIALS_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_CONNECTION_PROVIDERS_PATH, "get"): {"401", "404", "409", "503"},
    (_CONNECTION_PROVIDER_MODELS_PATH, "get"): {"401", "404", "409", "503"},
    (_INSTALLATIONS_PATH, "get"): {"401", "404", "503"},
    (_INSTALLATIONS_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_INSTALLATION_PATH, "get"): {"401", "404", "503"},
    (_PROJECTS_PATH, "get"): {"401", "404", "503"},
    (_PROJECTS_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_REPOSITORIES_PATH, "get"): {"401", "404", "503"},
    (_REPOSITORIES_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_REPOSITORY_PATH, "get"): {"401", "404", "503"},
    (_ROUTE_PATH, "put"): {"401", "404", "409", "422", "503"},
    (_ROUTE_PATH, "delete"): {"401", "404", "409", "503"},
    (_ROLE_BINDING_PATH, "get"): {"401", "404", "503"},
    (_ROLE_BINDING_PATH, "put"): {"401", "404", "503"},
    (_DISCUSSION_POST_PATH, "post"): {"401", "404", "409", "503"},
    (_DISCUSSION_STATUS_PATH, "get"): {"401", "404", "503"},
    (_CONVERSATION_PATH, "get"): {"401", "404", "503"},
    (_USER_AUTH_STATUS_PATH, "get"): {"401", "503"},
    (_USER_AUTH_FLOWS_PATH, "post"): {"401", "409", "503"},
    (_USER_AUTH_REAUTH_PATH, "post"): {"401", "409", "503"},
    (_USER_AUTH_STATUS_PATH, "delete"): {"401", "404", "409", "503"},
    (_WORKSPACE_PATH, "delete"): {"401", "404", "409", "503"},
    (_CONNECTION_PATH, "delete"): {"401", "404", "409", "503"},
    (_CONNECTION_CREDENTIALS_PATH, "delete"): {"401", "404", "409", "503"},
    (_PROJECT_PATH, "delete"): {"401", "404", "409", "503"},
    (_REPOSITORY_PATH, "delete"): {"401", "404", "409", "503"},
    (_TASKS_PATH, "get"): {"401", "404", "422", "503"},
    (_REPOSITORY_TASKS_PATH, "get"): {"401", "404", "422", "503"},
    (_ISSUE_TASKS_PATH, "get"): {"401", "404", "422", "503"},
    (_ISSUE_CREATE_TASK_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_TASK_PATH, "get"): {"401", "404", "503"},
    (_TASK_HISTORY_PATH, "get"): {"401", "404", "422", "503"},
    (_TASK_START_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_TASK_ABORT_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_TASK_CANCEL_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_APPROVE_IMPL_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_APPROVE_PR_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_APPROVE_MERGE_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_IGNORE_SOURCE_CHANGE_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_CONTINUE_COST_LIMIT_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_RESUME_ABORT_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_TASK_PATH, "delete"): {"401", "404", "409", "503"},
    (_ACCOUNT_DELETION_PATH, "delete"): {"401", "409", "503"},
    (_ISSUES_PATH, "get"): {"401", "404", "422", "503"},
    (_ISSUE_BY_NUMBER_PATH, "get"): {"401", "404", "422", "503"},
    (_WORKSPACE_REFRESH_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_REPOSITORY_REFRESH_PATH, "post"): {"401", "404", "409", "422", "503"},
    (_REFRESH_STATUS_PATH, "get"): {"401", "404", "422", "503"},
    (_WORKSPACE_STREAM_PATH, "get"): {"401", "404", "503"},
}


def _openapi(settings: Any) -> dict[str, Any]:
    client = TestClient(create_app(settings))
    response = client.get("/openapi.json")
    assert response.status_code == 200
    return response.json()


def test_the_route_inventory_matches_the_public_v1_contract(settings_factory) -> None:
    schema = _openapi(settings_factory())
    paths = schema["paths"]

    # The exact versioned public operations plus the two unaffected
    # infrastructure endpoints; the private registration handshake stays
    # operational but is never advertised in the published schema.
    assert set(paths) == {path for path, _ in _PUBLIC_V1_OPERATIONS} | {
        "/healthz",
        "/api/github/webhooks",
    }
    assert "/internal/observer/registrations" not in paths
    # The GitHub user-authorization OAuth provider callback ingress (issue
    # #373) is provider/browser transport outside the versioned public
    # namespace: like the private handshake, it is never advertised in the
    # published schema.
    assert "/api/github/user-authorization/callback" not in paths


def test_the_bearer_scheme_is_declared_and_enforced_in_openapi(settings_factory) -> None:
    schema = _openapi(settings_factory())
    schemes = schema["components"]["securitySchemes"]

    assert set(schemes) == {"SupabaseSessionJwtBearer"}
    scheme = schemes["SupabaseSessionJwtBearer"]
    assert scheme["type"] == "http"
    assert scheme["scheme"] == "bearer"
    assert scheme["bearerFormat"] == "JWT"
    # Publishable/secret Supabase keys are not user JWTs.
    assert "keys are not user JWTs" in scheme["description"]

    for path, method in _PUBLIC_V1_OPERATIONS:
        operation = schema["paths"][path][method]
        assert {"SupabaseSessionJwtBearer": []} in operation["security"]

    # The infrastructure endpoints outside the versioned namespace declare no
    # bearer requirement: health is deterministic and the webhook ingress is
    # authenticated by the provider's own signature material.
    assert "security" not in schema["paths"]["/healthz"]["get"]
    assert "security" not in schema["paths"]["/api/github/webhooks"]["post"]


def test_public_operations_carry_stable_operation_ids_and_public_tags(settings_factory) -> None:
    schema = _openapi(settings_factory())
    paths = schema["paths"]

    for (path, method), operation_id in _PUBLIC_V1_OPERATIONS.items():
        operation = paths[path][method]
        assert operation["operationId"] == operation_id
        assert operation["tags"] == [_OPERATION_TAGS[(path, method)]]

    assert paths["/healthz"]["get"]["tags"] == ["health"]
    assert paths["/api/github/webhooks"]["post"]["tags"] == ["github-webhooks"]

    tag_names = {tag["name"] for tag in schema["tags"]}
    assert {
        "workspaces",
        "connections",
        "github-installations",
        "github-user-authorization",
        "projects",
        "repositories",
        "role-bindings",
        "tasks",
        "workspace-stream",
        "account",
        "health",
        "github-webhooks",
    } <= (tag_names)
    # The private handshake route is excluded from the schema, so its tag is
    # never published either; the same holds for the user-authorization
    # callback ingress (issue #373).
    assert "internal-queue-observer" not in tag_names
    assert "github-user-authorization-callback" not in tag_names


def test_the_task_list_publishes_the_optional_archived_at_desc_order(
    settings_factory,
) -> None:
    """Issue #627: the opt-in order selector is published as an optional
    query parameter with its closed single-value vocabulary and its
    archival=archived-only description on the Task-list operations."""
    schema = _openapi(settings_factory())
    operation = schema["paths"][_TASKS_PATH]["get"]
    parameters = {parameter["name"]: parameter for parameter in operation["parameters"]}

    assert parameters["order"]["in"] == "query"
    assert parameters["order"]["required"] is False
    # The optional selector's schema is the anyOf string-or-null shape with
    # the closed single-value pattern.
    assert parameters["order"]["schema"]["anyOf"][0]["pattern"] == "^(archived_at_desc)$"
    assert "archival=archived" in parameters["order"]["description"]
    assert "newest-archived-first" in parameters["order"]["description"]
    # The established query contract stays published beside it.
    assert set(parameters) >= {"status", "archival", "cursor", "order"}
    assert parameters["archival"]["schema"]["pattern"] == "^(current|archived|all)$"


def test_representative_error_responses_are_documented(settings_factory) -> None:
    schema = _openapi(settings_factory())
    paths = schema["paths"]

    for (path, method), statuses in _DOCUMENTED_ERROR_STATUSES.items():
        responses = paths[path][method]["responses"]
        for status in statuses:
            documented = responses[status]
            assert documented["description"]
            example = documented["content"]["application/json"]["example"]
            assert example["detail"]


def test_the_published_budget_schema_is_exact_decimal_text(settings_factory) -> None:
    # pydantic serializes Decimal as canonical decimal text (the
    # exactness-preserving form, never a binary float), so the published
    # schema must declare a string — not the number type a binary float would
    # imply.
    schema = _openapi(settings_factory())
    components = schema["components"]["schemas"]
    budget_properties = {
        "DefaultTaskBudgetSetting": ["default_task_budget_usd"],
        "WorkspaceRead": ["default_task_budget_usd"],
        "DefaultTaskBudgetChange": [
            "previous_default_task_budget_usd",
            "new_default_task_budget_usd",
        ],
    }
    for name, properties in budget_properties.items():
        for prop in properties:
            members = components[name]["properties"][prop]["anyOf"]
            assert {member.get("type") for member in members} == {"string", "null"}


def test_the_role_binding_runtime_config_schema_stays_typed(settings_factory) -> None:
    # Regression (issue #435 review): the role-binding GET/PUT responses keep
    # the authoritative typed runtime configuration schema — a $ref to the
    # nested Cline shape, never a degraded generic object — and the schema
    # exposes the full neutral reasoning-effort vocabulary even though unset
    # efforts serialize to omission.
    schema = _openapi(settings_factory())
    components = schema["components"]["schemas"]
    cline_schema = components["ClineRuntimeConfiguration"]
    assert set(cline_schema["required"]) == {"provider", "model"}
    members = cline_schema["properties"]["reasoning_effort"]["anyOf"]
    assert next(member for member in members if member.get("type") == "string")["enum"] == [
        "none",
        "minimal",
        "low",
        "medium",
        "high",
        "xhigh",
        "max",
    ]
    for response_model in ("RoleBindingConfigurationRead", "RoleBindingConfigurationUpdate"):
        ref = components[response_model]["properties"]["runtime_config"]["anyOf"][0]
        assert ref["$ref"].endswith("RoleRuntimeConfiguration")


def test_the_api_metadata_describes_the_versioned_contract(settings_factory) -> None:
    schema = _openapi(settings_factory())
    info = schema["info"]

    assert info["title"] == "OpenOrc API v1"
    assert "/api/v1" in info["description"]
    # API package version metadata is distinct from the URL-major v1.
    assert info["version"] == __version__
