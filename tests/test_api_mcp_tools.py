"""Deterministic tests for the C2 MCP tool transport (issue #541).

The tests drive the ACTUAL composed application (``create_app`` with the
MCP surface built from the qualified SDK) over real HTTP via the test
client, reusing the #525 harness: the Supabase Auth verifier is bound to an
in-memory JWKS serving locally generated ES256 keys, the session-authority
lookup and Profile bootstrap are recorded fakes, and the lifespan's
notification listener and startup-recovery dependencies use the established
module-level seams. The tool layer's own seams — the database pool and the
delegated application services — are recorded fakes at the transport's
import boundary, so each test proves the projection, the schema contract,
and the error mapping without live infrastructure.

Coverage is proportional to the leaf: representative catalog discovery
(exactly the 20 approved tools, native advertisement shapes), one delegated
read and one safe mutation with schema-conformant structured content, the
complete-collection semantics of a representative list tool, claim/route
flows, the explicit refresh scopes and truthful status projection, the
browser-flow start result, and the seams: protocol-error versus actionable
tool-error distinction, uniformly hidden subjects, and the process-owned
refresh submission composition.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from jsonschema import Draft202012Validator
from mcp_types import (
    CLIENT_CAPABILITIES_META_KEY,
    INVALID_PARAMS,
    PROTOCOL_VERSION_META_KEY,
)

from openorc.api.mcp.tools import workspace_github
from openorc.api.mcp.tools.catalog import CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_runtime import RUNTIME_CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_workflow import WORKFLOW_CATALOG_TOOLS
from openorc.domain.github_installations import (
    GitHubInstallation,
    GitHubInstallationIdentity,
)
from openorc.domain.github_refreshes import GitHubRefreshRecord, GitHubRefreshStatus
from openorc.domain.github_user_authorization_flows import GitHubUserAuthorizationFlowPurpose
from openorc.domain.ownership import (
    GitHubRepositoryIdentity,
    Project,
    Repository,
    Workspace,
)
from openorc.services.errors import ConflictError, NotFoundError
from openorc.services.github_refresh import GitHubRefreshProjection
from openorc.services.github_user_authorization_flows import (
    GitHubUserAuthorizationFlowStart,
    GitHubUserAuthorizationStatusRead,
)
from openorc.services.repository_onboarding import WorkspaceRepositoryStatus
from openorc.services.workspace_configuration import (
    DefaultTaskBudgetUpdate,
    WorkspaceGuidanceUpdate,
)
from tests.test_api_mcp import (
    LEGACY_PROTOCOL_VERSION,
    MODERN_PROTOCOL_VERSION,
    RESOURCE,
    _client_token,
    _legacy_initialize,
    _mcp_client,
)

PROFILE_ID = uuid4()
NOW = datetime(2026, 12, 19, tzinfo=UTC)
APPROVED_TOOL_NAMES = [
    tool.name for tool in (*CATALOG_TOOLS, *RUNTIME_CATALOG_TOOLS, *WORKFLOW_CATALOG_TOOLS)
]

# --- request helpers -----------------------------------------------------------


def _modern_meta() -> dict[str, Any]:
    return {
        "_meta": {
            PROTOCOL_VERSION_META_KEY: MODERN_PROTOCOL_VERSION,
            CLIENT_CAPABILITIES_META_KEY: {},
        }
    }


def _headers(token: str, method: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "MCP-Protocol-Version": MODERN_PROTOCOL_VERSION,
        "MCP-Method": method,
    }


def _call_tool(
    client: Any,
    token: str,
    name: str,
    arguments: dict[str, Any] | None = None,
    request_id: int = 2,
) -> Any:
    # tools/call is name-bearing on the modern wire: the Mcp-Name header
    # mirrors the body's tool name (the SDK's own inbound routing header).
    return client.post(
        "/mcp",
        json={
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "tools/call",
            "params": {**_modern_meta(), "name": name, "arguments": arguments or {}},
        },
        headers={**_headers(token, "tools/call"), "Mcp-Name": name},
    )


def _list_tools(client: Any, token: str, *, extra_params: dict[str, Any] | None = None) -> Any:
    params: dict[str, Any] = dict(_modern_meta())
    if extra_params:
        params.update(extra_params)
    return client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": params},
        headers=_headers(token, "tools/list"),
    )


def _result(response: Any) -> dict[str, Any]:
    assert response.status_code == 200
    return response.json()["result"]


def _assert_tool_conforms(result: dict[str, Any], tool_name: str) -> None:
    """The structured content conforms to the tool's advertised output schema."""
    tool = next(tool for tool in CATALOG_TOOLS if tool.name == tool_name)
    output_schema = tool.output_schema
    assert output_schema is not None
    Draft202012Validator(output_schema).validate(result["structuredContent"])


# --- representative domain records ---------------------------------------------


def _workspace(workspace_id: UUID | None = None) -> Workspace:
    return Workspace(
        id=workspace_id or uuid4(),
        owner_profile_id=PROFILE_ID,
        name="Studio",
        created_at=NOW,
        updated_at=NOW,
        review_iteration_limit=5,
        guidance="",
        default_task_budget_usd=None,
    )


def _project(workspace_id: UUID) -> Project:
    return Project(
        id=uuid4(), workspace_id=workspace_id, name="Platform", created_at=NOW, updated_at=NOW
    )


def _repository(workspace_id: UUID, project_id: UUID) -> Repository:
    return Repository(
        id=uuid4(),
        project_id=project_id,
        workspace_id=workspace_id,
        identity=GitHubRepositoryIdentity(github_repository_id=987654),
        metadata=None,
        created_at=NOW,
        updated_at=NOW,
    )


def _installation(workspace_id: UUID) -> GitHubInstallation:
    return GitHubInstallation(
        id=uuid4(),
        workspace_id=workspace_id,
        identity=GitHubInstallationIdentity(github_installation_id=12345),
        account=None,
        suspended_at=None,
        created_at=NOW,
        updated_at=NOW,
    )


def _refresh_record(workspace_id: UUID, repository_id: UUID | None = None) -> GitHubRefreshRecord:
    return GitHubRefreshRecord(
        id=uuid4(),
        workspace_id=workspace_id,
        repository_id=repository_id,
        status=GitHubRefreshStatus.ACCEPTED,
        requested_at=NOW,
        started_at=None,
        lease_expires_at=None,
        completed_at=None,
        summary=None,
        errors=(),
    )


# --- catalog discovery ---------------------------------------------------------


def test_tools_list_advertises_exactly_the_approved_catalog(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = _list_tools(client, token)
    result = _result(response)
    names = [tool["name"] for tool in result["tools"]]
    # The exact approved assignment: every tool exactly once, no extras.
    assert names == APPROVED_TOOL_NAMES
    for tool in result["tools"]:
        assert tool["title"]
        assert tool["description"]
        assert tool["inputSchema"]["type"] == "object"
        # The create_task intake outcome is the one typed discriminated
        # union (issue #609): a oneOf over the success and confirmation
        # branches, both typed objects.
        assert tool["outputSchema"].get("type") == "object" or "oneOf" in tool["outputSchema"]
        annotations = tool["annotations"]
        read_only = tool["name"] in {
            "list_workspaces",
            "get_workspace",
            "list_projects",
            "list_repositories",
            "get_repository",
            "list_github_installations",
            "get_github_installation",
            "get_github_authorization_status",
            "get_github_refresh_status",
            "list_connections",
            "get_connection",
            "get_role_binding",
            "list_issues",
            "get_issue",
            "list_tasks",
            "get_task",
            "get_task_history",
            "list_workflow_events",
            "get_task_reviewer_conversation",
            "get_task_telemetry",
            "get_owner_gate_discussion_status",
        }
        assert annotations["readOnlyHint"] is read_only
    # Conservative, truthful annotations: the replacement updates (settings,
    # route, flow supersession, refresh reconciliation) are destructive
    # updates, never additive-only; the additive claims/creations are not.
    by_name = {tool["name"]: tool for tool in result["tools"]}
    destructive = {
        "set_workspace_guidance",
        "set_workspace_review_iteration_limit",
        "set_workspace_default_task_budget",
        "bind_repository_installation",
        "start_github_authorization",
        "start_github_reauthorization",
        "request_github_refresh",
        "replace_role_binding",
        "send_owner_gate_discussion_message",
        "abort_task",
        "resume_task",
        "cancel_task",
        "abandon_task",
        "authorize_implementation",
        "authorize_pr_publication",
        "approve_and_merge_pr",
        "ignore_github_source_change",
        "continue_task_after_cost_limit",
    }
    assert all(by_name[name]["annotations"]["destructiveHint"] is True for name in destructive)
    assert by_name["create_workspace"]["annotations"]["destructiveHint"] is False
    assert by_name["claim_repository"]["annotations"]["destructiveHint"] is False
    assert by_name["claim_github_installation"]["annotations"]["destructiveHint"] is False
    assert by_name["request_github_refresh"]["annotations"]["openWorldHint"] is True
    assert by_name["start_github_authorization"]["annotations"]["openWorldHint"] is True
    # The C4 commands are conservative, one-shot consequential operations;
    # the real external GitHub/runtime boundaries are the merge, the issue
    # intake/eligibility reads, the Start re-proof, the Abort interrupt
    # dispatch, the Cancel PR-fact establishment, the Ignore re-proof, and
    # the transient conversation/telemetry runtime reads.
    for name in (
        "get_task_reviewer_conversation",
        "get_task_telemetry",
        "approve_and_merge_pr",
        "create_task",
        "start_task",
        "abort_task",
        "cancel_task",
        "abandon_task",
        "ignore_github_source_change",
    ):
        assert by_name[name]["annotations"]["openWorldHint"] is True
    assert by_name["create_task"]["annotations"]["destructiveHint"] is False
    assert by_name["start_task"]["annotations"]["destructiveHint"] is False
    assert by_name["set_workspace_guidance"]["annotations"]["idempotentHint"] is True
    # The canonical issue read is an explicitly repeatable projection.
    assert by_name["get_issue"]["annotations"]["idempotentHint"] is True
    # The full-record role-binding replacement is a same-value no-op in the
    # shared service, so it is advertised as idempotent.
    assert by_name["replace_role_binding"]["annotations"]["idempotentHint"] is True
    # Route (re)binding re-applies the durable row on every call, so it is
    # not advertised as idempotent.
    assert by_name["bind_repository_installation"]["annotations"]["idempotentHint"] is False
    assert by_name["create_workspace"]["annotations"]["idempotentHint"] is False


def test_tools_list_rejects_a_cursor_as_an_invalid_request(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = _list_tools(client, token, extra_params={"cursor": "page-2"})
    body = response.json()
    assert body["error"]["code"] == INVALID_PARAMS


def test_unknown_tool_is_a_protocol_error_not_a_tool_result(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = _call_tool(client, token, "not_a_catalog_tool")
    body = response.json()
    assert body["error"]["code"] == INVALID_PARAMS
    assert "result" not in body


def test_arguments_outside_the_input_schema_are_protocol_errors(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        missing = _call_tool(client, token, "get_workspace", arguments={})
        wrong_type = _call_tool(
            client,
            token,
            "claim_repository",
            arguments={
                "workspace_id": str(uuid4()),
                "project_id": str(uuid4()),
                "github_repository_id": "not-an-integer",
            },
        )
    assert missing.json()["error"]["code"] == INVALID_PARAMS
    assert wrong_type.json()["error"]["code"] == INVALID_PARAMS


# --- delegated reads and safe mutations ----------------------------------------


def _install_pool_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(workspace_github, "get_database_pool", lambda settings: object())


def test_delegated_read_projects_the_service_read_model(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace = _workspace()
    monkeypatch.setattr(workspace_github, "list_owned_workspaces", lambda *a, **kw: [workspace])
    with client:
        result = _result(_call_tool(client, token, "list_workspaces"))
    structured = result["structuredContent"]
    assert structured == {
        "items": [
            {
                "id": str(workspace.id),
                "owner_profile_id": str(workspace.owner_profile_id),
                "name": "Studio",
                "created_at": NOW.isoformat(),
                "updated_at": NOW.isoformat(),
                "review_iteration_limit": 5,
                "guidance": "",
                "default_task_budget_usd": None,
            }
        ]
    }
    # The text representation is the compatible JSON form of the same value.
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "list_workspaces")


def test_the_list_tools_return_the_complete_collection(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    project = _project(workspace_id)
    first = _repository(workspace_id, project.id)
    second = _repository(workspace_id, project.id)
    statuses = [
        WorkspaceRepositoryStatus(repository=repository, installation=None)
        for repository in (first, second)
    ]
    monkeypatch.setattr(
        "openorc.services.repository_onboarding.list_workspace_repositories",
        lambda *a, **kw: statuses,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "list_repositories",
                {
                    "workspace_id": str(workspace_id),
                },
            )
        )
    # Complete-collection semantics: every authorized record, none dropped.
    assert [item["id"] for item in result["structuredContent"]["items"]] == [
        str(first.id),
        str(second.id),
    ]
    assert all(item["observed"] is None for item in result["structuredContent"]["items"])
    _assert_tool_conforms(result, "list_repositories")


def test_safe_mutation_returns_the_settled_change_result(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()

    def fake_set_guidance(*args: Any, **kwargs: Any) -> WorkspaceGuidanceUpdate:
        return WorkspaceGuidanceUpdate(workspace_id=workspace_id, changed=True)

    monkeypatch.setattr("openorc.services.workspace_configuration.set_guidance", fake_set_guidance)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "set_workspace_guidance",
                {
                    "workspace_id": str(workspace_id),
                    "guidance": "Ship it.",
                },
            )
        )
    assert result["structuredContent"] == {
        "workspace_id": str(workspace_id),
        "changed": True,
    }
    assert result["isError"] is False
    _assert_tool_conforms(result, "set_workspace_guidance")


def test_exact_budget_amounts_are_carried_as_canonical_decimal_text(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    captured: dict[str, Any] = {}

    def fake_set_budget(*args: Any, **kwargs: Any) -> DefaultTaskBudgetUpdate:
        captured["usd"] = kwargs["default_task_budget_usd"]
        return DefaultTaskBudgetUpdate(
            workspace_id=workspace_id,
            changed=True,
            previous_default_task_budget_usd=None,
            new_default_task_budget_usd=captured["usd"],
        )

    monkeypatch.setattr(
        "openorc.services.workspace_configuration.set_default_task_budget", fake_set_budget
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "set_workspace_default_task_budget",
                {
                    "workspace_id": str(workspace_id),
                    "default_task_budget_usd": "12.50",
                },
            )
        )
    # Exactness: the service received an exact Decimal, and the projection
    # carries canonical decimal text (never a binary float).
    assert captured["usd"] == Decimal("12.50")
    assert result["structuredContent"]["new_default_task_budget_usd"] == "12.50"
    _assert_tool_conforms(result, "set_workspace_default_task_budget")


# --- claim/route flows and error seams ------------------------------------------


def test_claim_and_route_binding_compose_their_services_and_requery(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    project_id = uuid4()
    repository = _repository(workspace_id, project_id)
    installation = _installation(workspace_id)
    claimed: dict[str, Any] = {}
    bound: dict[str, Any] = {}
    reread: dict[str, Any] = {}

    def fake_claim(*args: Any, **kwargs: Any) -> Repository:
        claimed.update(kwargs)
        return repository

    def fake_bind(*args: Any, **kwargs: Any) -> Repository:
        bound.update(kwargs)
        return repository

    def fake_reread(*args: Any, **kwargs: Any) -> WorkspaceRepositoryStatus:
        reread.update(kwargs)
        return WorkspaceRepositoryStatus(repository=repository, installation=installation)

    monkeypatch.setattr(
        "openorc.services.repository_onboarding.claim_workspace_repository", fake_claim
    )
    monkeypatch.setattr(
        "openorc.services.github_installations.bind_repository_installation", fake_bind
    )
    monkeypatch.setattr(
        "openorc.services.repository_onboarding.read_workspace_repository", fake_reread
    )

    with client:
        claim_result = _result(
            _call_tool(
                client,
                token,
                "claim_repository",
                {
                    "workspace_id": str(workspace_id),
                    "project_id": str(project_id),
                    "github_repository_id": 987654,
                },
            )
        )
        bind_result = _result(
            _call_tool(
                client,
                token,
                "bind_repository_installation",
                {
                    "workspace_id": str(workspace_id),
                    "repository_id": str(repository.id),
                    "installation_id": str(installation.id),
                },
            )
        )

    # The claim command carries exactly the external identity and owning
    # Project; the projection is claim state (null observed block, no route).
    assert claimed["workspace_id"] == workspace_id
    assert claimed["project_id"] == project_id
    assert claimed["github_repository_id"] == 987654
    assert claim_result["structuredContent"]["observed"] is None
    assert claim_result["structuredContent"]["installation_route"] is None
    _assert_tool_conforms(claim_result, "claim_repository")
    # Binding delegates to the route service and re-queries the shared read
    # service for the current recorded status.
    assert bound["github_installation_id"] == installation.id
    assert reread["repository_id"] == repository.id
    assert bind_result["structuredContent"]["installation_route"] == {
        "installation_id": str(installation.id),
        "github_installation_id": 12345,
    }
    _assert_tool_conforms(bind_result, "bind_repository_installation")


def test_service_refusals_are_actionable_tool_errors(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def refuse(*args: Any, **kwargs: Any) -> Workspace:
        raise NotFoundError("the requested workspace is not available to this Profile")

    monkeypatch.setattr(
        "openorc.services.workspace_configuration.get_workspace_configuration", refuse
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_workspace",
                {
                    "workspace_id": str(uuid4()),
                },
            )
        )
    assert result["isError"] is True
    assert "structuredContent" not in result
    assert result["content"][0]["text"] == (
        "the requested workspace is not available to this Profile"
    )


def test_duplicate_claims_surface_the_service_conflict(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def refuse(*args: Any, **kwargs: Any) -> Repository:
        raise ConflictError("the GitHub repository identity is already claimed in this workspace")

    monkeypatch.setattr("openorc.services.repository_onboarding.claim_workspace_repository", refuse)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "claim_repository",
                {
                    "workspace_id": str(uuid4()),
                    "project_id": str(uuid4()),
                    "github_repository_id": 1,
                },
            )
        )
    assert result["isError"] is True
    assert "already claimed" in result["content"][0]["text"]


def test_uncertain_outcomes_direct_to_canonical_reads(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openorc.services.errors import ExternalOperationUncertainError

    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def uncertain(*args: Any, **kwargs: Any) -> Workspace:
        raise ExternalOperationUncertainError(
            "the outcome of the github refresh submission is unknown; the durable "
            "record remains the caller-visible truth"
        )

    monkeypatch.setattr(
        "openorc.services.workspace_configuration.get_workspace_configuration", uncertain
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_workspace",
                {
                    "workspace_id": str(uuid4()),
                },
            )
        )
    # Truthful uncertainty: an actionable error that directs to canonical
    # reads — never a fabricated success and never a blind repeat.
    assert result["isError"] is True
    assert "unknown" in result["content"][0]["text"]


# --- refresh scopes, status, and the browser flow --------------------------------


def test_refresh_requests_delegate_the_explicit_scope(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    calls: dict[str, Any] = {}

    class FakeSubmission:
        def __init__(self, submitter: Any) -> None:
            calls["submitter"] = submitter

    def fake_workspace_request(*args: Any, **kwargs: Any) -> GitHubRefreshRecord:
        calls["workspace_kwargs"] = kwargs
        calls["submission"] = args[1]
        return _refresh_record(workspace_id)

    def fake_repository_request(*args: Any, **kwargs: Any) -> GitHubRefreshRecord:
        calls["scope"] = "repository"
        calls["repository_kwargs"] = kwargs
        return _refresh_record(workspace_id, kwargs["repository_id"])

    monkeypatch.setattr(workspace_github, "F1RefreshExecutionSubmission", FakeSubmission)
    monkeypatch.setattr(
        "openorc.services.github_refresh.request_workspace_github_refresh_for_owner",
        fake_workspace_request,
    )
    monkeypatch.setattr(
        "openorc.services.github_refresh.request_repository_github_refresh_for_owner",
        fake_repository_request,
    )

    with client:
        workspace_scope = _result(
            _call_tool(
                client,
                token,
                "request_github_refresh",
                {
                    "scope": "workspace",
                    "workspace_id": str(workspace_id),
                },
            )
        )
        repository_scope = _result(
            _call_tool(
                client,
                token,
                "request_github_refresh",
                {
                    "scope": "repository",
                    "workspace_id": str(workspace_id),
                    "repository_id": str(repository_id),
                },
            )
        )

    # Workspace scope alone: the workspace command with no repository id;
    # the declared repository scope selects the repository command exactly.
    assert calls["workspace_kwargs"]["workspace_id"] == workspace_id
    assert calls["workspace_kwargs"]["profile_id"] == PROFILE_ID
    assert calls["repository_kwargs"]["repository_id"] == repository_id
    # The submission seam is the serving process's own operation submitter,
    # composed at call time — never a transport-owned substitute.
    assert calls["submitter"] is cast("Any", client.app).state.operation_submitter
    assert isinstance(calls["submission"], FakeSubmission)
    # Acceptance is not execution or completion: the projection is the
    # admitted record with its refresh ID for the status read.
    assert workspace_scope["structuredContent"]["status"] == "accepted"
    assert workspace_scope["structuredContent"]["repository_id"] is None
    _assert_tool_conforms(workspace_scope, "request_github_refresh")
    assert repository_scope["structuredContent"]["repository_id"] == str(repository_id)
    _assert_tool_conforms(repository_scope, "request_github_refresh")


def test_malformed_refresh_requests_never_widen_the_scope(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A malformed repository-scoped request can never submit a Workspace-wide
    refresh: the schema rejects a missing/misspelled identifier, an undeclared
    property, or a repository_id under the workspace scope, before any
    service effect."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    called: dict[str, int] = {"workspace": 0, "repository": 0}

    def fake_workspace_request(*args: Any, **kwargs: Any) -> GitHubRefreshRecord:
        called["workspace"] += 1
        return _refresh_record(workspace_id)

    def fake_repository_request(*args: Any, **kwargs: Any) -> GitHubRefreshRecord:
        called["repository"] += 1
        return _refresh_record(workspace_id, kwargs["repository_id"])

    monkeypatch.setattr(
        "openorc.services.github_refresh.request_workspace_github_refresh_for_owner",
        fake_workspace_request,
    )
    monkeypatch.setattr(
        "openorc.services.github_refresh.request_repository_github_refresh_for_owner",
        fake_repository_request,
    )

    with client:
        missing_identifier = _call_tool(
            client,
            token,
            "request_github_refresh",
            {
                "scope": "repository",
                "workspace_id": str(workspace_id),
            },
        )
        misspelled_identifier = _call_tool(
            client,
            token,
            "request_github_refresh",
            {
                "scope": "workspace",
                "workspace_id": str(workspace_id),
                "repositry_id": str(repository_id),
            },
        )
        widener = _call_tool(
            client,
            token,
            "request_github_refresh",
            {
                "scope": "workspace",
                "workspace_id": str(workspace_id),
                "repository_id": str(repository_id),
            },
        )
        undeclared_discriminator = _call_tool(
            client,
            token,
            "request_github_refresh",
            {
                "workspace_id": str(workspace_id),
            },
        )

    assert missing_identifier.json()["error"]["code"] == INVALID_PARAMS
    assert misspelled_identifier.json()["error"]["code"] == INVALID_PARAMS
    assert widener.json()["error"]["code"] == INVALID_PARAMS
    assert undeclared_discriminator.json()["error"]["code"] == INVALID_PARAMS
    # No service effect of any kind: no Workspace-wide submission, no
    # repository submission either.
    assert called == {"workspace": 0, "repository": 0}


def test_refresh_status_projects_the_truthful_lifecycle(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    refresh_id = uuid4()

    def fake_status(*args: Any, **kwargs: Any) -> GitHubRefreshProjection:
        assert kwargs["refresh_id"] == refresh_id
        return GitHubRefreshProjection(
            id=refresh_id,
            workspace_id=workspace_id,
            repository_id=None,
            status=GitHubRefreshStatus.COMPLETED,
            requested_at=NOW,
            started_at=NOW,
            completed_at=NOW,
            summary=None,
            errors=(),
        )

    monkeypatch.setattr(
        "openorc.services.github_refresh.get_workspace_github_refresh_for_owner", fake_status
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_github_refresh_status",
                {
                    "workspace_id": str(workspace_id),
                    "refresh_id": str(refresh_id),
                },
            )
        )
    assert result["structuredContent"] == {
        "refresh_id": str(refresh_id),
        "workspace_id": str(workspace_id),
        "repository_id": None,
        "status": "completed",
        "started_at": NOW.isoformat(),
        "completed_at": NOW.isoformat(),
        "summary": None,
        "errors": [],
    }
    _assert_tool_conforms(result, "get_github_refresh_status")


def test_browser_flow_start_returns_the_owner_url(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    authorize_url = "https://github.com/login/oauth/authorize?client_id=client-id&state=s"
    calls: dict[str, Any] = {}

    def fake_composition(settings: Any) -> Any:
        return SimpleNamespace(user_flow_client_id="client-id")

    def fake_start(*args: Any, **kwargs: Any) -> GitHubUserAuthorizationFlowStart:
        calls.update(kwargs)
        return GitHubUserAuthorizationFlowStart(
            authorize_url=authorize_url,
            purpose=GitHubUserAuthorizationFlowPurpose.AUTHORIZE,
            expires_at=NOW + timedelta(seconds=600),
        )

    monkeypatch.setattr(workspace_github, "resolve_user_flow_composition", fake_composition)
    monkeypatch.setattr(
        "openorc.services.github_user_authorization_flows.start_github_user_authorization_flow",
        fake_start,
    )
    with client:
        result = _result(_call_tool(client, token, "start_github_authorization"))
    assert calls["purpose"] is GitHubUserAuthorizationFlowPurpose.AUTHORIZE
    assert calls["user_flow_client_id"] == "client-id"
    assert result["structuredContent"] == {
        "authorize_url": authorize_url,
        "purpose": "authorize",
        "expires_at": (NOW + timedelta(seconds=600)).isoformat(),
    }
    _assert_tool_conforms(result, "start_github_authorization")


def test_authorization_status_reads_the_durable_state(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)

    def fake_status(*args: Any, **kwargs: Any) -> GitHubUserAuthorizationStatusRead:
        assert kwargs["profile_id"] == PROFILE_ID
        return GitHubUserAuthorizationStatusRead(
            status="missing",
            github_user_id=None,
            github_login=None,
            authorized_at=None,
            refresh_expires_at=None,
            pending_flow=None,
        )

    monkeypatch.setattr(
        "openorc.services.github_user_authorization_flows.read_github_user_authorization_status",
        fake_status,
    )
    with client:
        result = _result(_call_tool(client, token, "get_github_authorization_status"))
    assert result["structuredContent"] == {
        "status": "missing",
        "github_user_id": None,
        "github_login": None,
        "authorized_at": None,
        "refresh_expires_at": None,
        "pending_flow": None,
    }
    _assert_tool_conforms(result, "get_github_authorization_status")


def test_representative_legacy_client_lists_and_calls_the_catalog(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    monkeypatch.setattr(workspace_github, "list_owned_workspaces", lambda *a, **kw: [_workspace()])
    legacy = {"Authorization": f"Bearer {token}", "MCP-Protocol-Version": LEGACY_PROTOCOL_VERSION}
    with client:
        initialize = client.post("/mcp", json=_legacy_initialize(), headers=legacy)
        assert initialize.status_code == 200
        listed = client.post(
            "/mcp",
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            headers=legacy,
        )
        called = client.post(
            "/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "list_workspaces", "arguments": {}},
            },
            headers=legacy,
        )
    assert [tool["name"] for tool in listed.json()["result"]["tools"]] == APPROVED_TOOL_NAMES
    # The legacy wire carries the object-envelope structured content the
    # legacy negotiation structurally requires.
    assert called.json()["result"]["structuredContent"]["items"][0]["name"] == "Studio"
