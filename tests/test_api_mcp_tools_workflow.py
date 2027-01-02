"""Deterministic tests for the C4 governed-engineering-workflow MCP tool
transport (issue #543).

The tests drive the ACTUAL composed application (``create_app`` with the MCP
surface built from the qualified SDK) over real HTTP via the test client,
reusing the #525/#541/#542 harness: the Supabase Auth verifier is bound to an
in-memory JWKS serving locally generated ES256 keys, the session-authority
lookup and Profile bootstrap are recorded fakes, and the C4 leaf's own seams
— the database pool, the delegated application services, and the serving
process's operation submitter — are recorded fakes at the transport's import
boundary, so each test proves the projection, the schema contract, and the
error mapping without live infrastructure. Composed service results are
SimpleNamespace doubles where the transport only reads attributes; the
history and ignore-source-change projections dispatch on real domain types,
so those records are real domain objects.

Coverage is proportional to the leaf: the composed 44-tool catalog carries
the C4 tools exactly once with truthful annotations; the ``get_issue``
read addresses GitHub's targeted repository-local issue number —
no selector matrix and no internal projection UUID (issue #610, with
discovery metadata aligned by issue #623); the scoped
list reads preserve their filters, cursors and per-scope archival defaults;
``list_workflow_events`` exposes the complete existing audit vocabulary (an
event outside the ten selected C5 notification types is projected, proving
no MCP-specific filtering); and the consequential commands preserve the
complete serving-process composition — post-commit F1 continuations, the
F10/F12 merge and finalization seams, the F11 queue wake, and the
discussion prepare→submit sequence with the one-shot prepared-receipt
release on a positively proven refusal — with committed outcomes and
delivery evidence kept separate.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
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

from openorc.api.mcp.tools import workflow_governance
from openorc.api.mcp.tools.catalog import CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_runtime import RUNTIME_CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_workflow import WORKFLOW_CATALOG_TOOLS
from openorc.domain.connections import WorkflowRole
from openorc.domain.detached_turns import TaskDetachedTurnReceiptStatus
from openorc.domain.executions import Execution, ExecutionStatus
from openorc.domain.gates import OwnerGate, OwnerGateStatus, OwnerGateType
from openorc.domain.github_issues import (
    GitHubIssueIdentity,
    GitHubIssueProjection,
    GitHubIssueState,
)
from openorc.domain.planning import PlanRevision
from openorc.domain.pull_requests import TaskPullRequest, TaskPullRequestState
from openorc.domain.reviews import (
    ReviewIteration,
    ReviewLoop,
    ReviewLoopPurpose,
    ReviewLoopStatus,
    ReviewOutcome,
)
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.domain.tasks import (
    Task,
    TaskStatus,
    TaskTerminalizationOrigin,
)
from openorc.services.errors import ConflictError, NotFoundError
from openorc.services.event_reads import PublicWorkflowEvent
from openorc.services.task_history import HISTORY_COLLECTIONS
from openorc.services.task_pr_authorization import PrAuthorizationGateOpened
from openorc.workers.invocation import SubmissionOutcome
from openorc.workers.task_cleanup_operations import F1TerminalFinalizationSubmission
from openorc.workers.task_queue_operations import F1TaskQueueWakeSubmission
from tests.test_api_mcp import (
    MODERN_PROTOCOL_VERSION,
    RESOURCE,
    _client_token,
    _mcp_client,
)

PROFILE_ID = uuid4()
NOW = datetime(2026, 12, 19, tzinfo=UTC)
C4_TOOL_NAMES = [tool.name for tool in WORKFLOW_CATALOG_TOOLS]
ALL_TOOL_NAMES = [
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


def _list_tools(client: Any, token: str) -> Any:
    return client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": _modern_meta()},
        headers=_headers(token, "tools/list"),
    )


def _result(response: Any) -> dict[str, Any]:
    assert response.status_code == 200
    return response.json()["result"]


def _assert_tool_conforms(result: dict[str, Any], tool_name: str) -> None:
    """The structured content conforms to the tool's advertised output schema."""
    tool = next(tool for tool in WORKFLOW_CATALOG_TOOLS if tool.name == tool_name)
    output_schema = tool.output_schema
    assert output_schema is not None
    Draft202012Validator(output_schema).validate(result["structuredContent"])


def _install_pool_seam(monkeypatch: pytest.MonkeyPatch) -> object:
    pool = object()
    monkeypatch.setattr(workflow_governance, "get_database_pool", lambda settings: pool)
    return pool


def _install_github_client_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(workflow_governance, "resolve_github_app_client", lambda settings: object())
    monkeypatch.setattr(
        workflow_governance,
        "resolve_profile_user_token_resolver",
        lambda settings: object(),
    )


def _patch_submitter(monkeypatch: pytest.MonkeyPatch, client: Any, submitter: Any) -> None:
    """Replace the serving process's submitter for one deterministic session."""
    monkeypatch.setattr(cast(Any, client.app).state, "operation_submitter", submitter)


def _enum(value: str) -> SimpleNamespace:
    """A stand-in enum value: the transport only reads ``.value``."""
    return SimpleNamespace(value=value)


# --- representative domain records -----------------------------------------------


def _task(workspace_id: UUID, **overrides: Any) -> Task:
    status = overrides.get("status", TaskStatus.READY_TO_PLAN)
    defaults: dict[str, Any] = {
        "id": uuid4(),
        "workspace_id": workspace_id,
        "repository_id": uuid4(),
        "github_issue_id": 987654,
        "github_issue_number": 543,
        "status": status,
        "archived_at": None,
        "queued_at": NOW if status is TaskStatus.QUEUED else None,
        "canonical_feature_branch": None,
        "state_token": uuid4(),
        "current_plan_revision_id": None,
        "current_owner_gate_id": None,
        # A started Task carries its frozen fingerprint (domain invariant).
        "source_requirements_fingerprint": (
            None if status is TaskStatus.READY_TO_PLAN else "a" * 64
        ),
        "created_at": NOW,
        "updated_at": NOW,
    }
    defaults.update(overrides)
    return Task(**defaults)


def _pending_gate(workspace_id: UUID, task_id: UUID) -> OwnerGate:
    return OwnerGate(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task_id,
        gate_type=OwnerGateType.IMPLEMENTATION_AUTHORIZATION,
        status=OwnerGateStatus.PENDING,
        # The implementation-authorization gate binds exactly the
        # review-cleared PlanRevision subject (domain invariant).
        plan_revision_id=uuid4(),
        subject_head_sha=None,
        task_pull_request_id=None,
        task_block_id=None,
        decided_at=None,
        created_at=NOW,
    )


def _issue_projection(workspace_id: UUID) -> GitHubIssueProjection:
    return GitHubIssueProjection(
        id=uuid4(),
        workspace_id=workspace_id,
        repository_id=uuid4(),
        identity=GitHubIssueIdentity(github_issue_id=987654),
        issue_number=543,
        title="Phase 3.5C4 — AX: Governed engineering workflow",
        body="Full nullable requirements body.",
        state=GitHubIssueState.OPEN,
        requirements_fingerprint="a" * 64,
        provider_updated_at=NOW,
        created_at=NOW,
        updated_at=NOW,
        hierarchy_observed_at=NOW,
        dependencies_observed_at=NOW,
    )


def _issue_item(workspace_id: UUID) -> SimpleNamespace:
    """One composed RepositoryIssueListItem (issue #610: native facts only)."""
    projection = _issue_projection(workspace_id)
    return SimpleNamespace(
        github_issue_id=projection.identity.github_issue_id,
        issue_number=projection.issue_number,
        title=projection.title,
        state=projection.state.value,
        html_url=projection.html_url,
        created_at=projection.provider_created_at,
        updated_at=projection.provider_updated_at,
        closed_at=projection.provider_closed_at,
        current_task=None,
        create_task_action=True,
    )


def _summary_item(task: Task, *, actions: tuple[str, ...] = ("start",)) -> SimpleNamespace:
    """One composed TaskSummaryItem with its ownership-separated facts."""
    return SimpleNamespace(
        task=task,
        github_issue=None,
        pull_request=None,
        cost=SimpleNamespace(
            retained_cost_usd=Decimal("1.25"),
            authorized_task_budget_usd=None,
            effective_cost_threshold_usd=None,
            is_partial=False,
        ),
        current_gate=None,
        current_block=None,
        current_work=[
            SimpleNamespace(
                operation="reviewer_review",
                role="reviewer",
                review_purpose="pr_review",
                review_iteration_number=2,
            ),
            # The unknown review association reads null honestly and the
            # operation itself stays listed.
            SimpleNamespace(
                operation="pr_remediation_execution",
                role="producer",
                review_purpose=None,
                review_iteration_number=None,
            ),
        ],
        actions=actions,
        queue_position=None,
    )


class _RecordingSubmitter:
    """The serving process's operation submitter, recorded for assertions."""

    def __init__(self, outcome: SubmissionOutcome) -> None:
        self.outcome = outcome
        self.invocations: list[Any] = []

    def submit(self, invocation: Any) -> Any:
        self.invocations.append(invocation)
        return SimpleNamespace(outcome=self.outcome)


# --- catalog discovery ---------------------------------------------------------


def test_tools_list_advertises_the_c4_catalog_inside_the_composed_catalog(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        response = _list_tools(client, token)
    result = _result(response)
    names = [tool["name"] for tool in result["tools"]]
    # The composed catalog carries every approved tool exactly once.
    assert names == ALL_TOOL_NAMES
    by_name = {tool["name"]: tool for tool in result["tools"]}
    for name in C4_TOOL_NAMES:
        tool = by_name[name]
        assert tool["title"]
        assert tool["description"]
        assert tool["inputSchema"]["type"] == "object"
        # The create_task intake outcome is the one typed discriminated
        # union (issue #609): its schema is a oneOf over the success and
        # confirmation branches, both typed objects.
        assert tool["outputSchema"].get("type") == "object" or "oneOf" in tool["outputSchema"]
    # History selection exposes the service's canonical accepted vocabulary.
    history_items = by_name["get_task_history"]["inputSchema"]["properties"]["collections"]["items"]
    assert history_items["enum"] == list(HISTORY_COLLECTIONS)
    # Truthful annotations: the reads are read-only; the intake and Start
    # commands are additive, not destructive; the consequential gate
    # commands and interruption/cancellation are destructive.
    for name in (
        "list_issues",
        "get_issue",
        "list_tasks",
        "get_task",
        "get_task_history",
        "list_workflow_events",
        "get_owner_gate_discussion_status",
    ):
        assert by_name[name]["annotations"]["readOnlyHint"] is True
    assert by_name["create_task"]["annotations"]["readOnlyHint"] is False
    assert by_name["create_task"]["annotations"]["destructiveHint"] is False
    assert by_name["start_task"]["annotations"]["destructiveHint"] is False
    for name in (
        "abort_task",
        "cancel_task",
        "authorize_implementation",
        "approve_and_merge_pr",
    ):
        assert by_name[name]["annotations"]["destructiveHint"] is True
    # The only real external system effect is the merge.
    assert by_name["approve_and_merge_pr"]["annotations"]["openWorldHint"] is True
    assert by_name["authorize_implementation"]["annotations"]["openWorldHint"] is False


def test_issue_discovery_metadata_describes_native_addresses(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #623: the issue tools' discovery metadata describes the native
    addresses and the bounded on-demand reads, consistent with the
    supported schemas — no retired projection/mirror/selector claims."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    with client:
        result = _result(_list_tools(client, token))
    by_name = {tool["name"]: tool for tool in result["tools"]}

    # list_issues is addressed by Workspace and Repository: ONE bounded
    # provider page with GitHub's native state filter, the provider's
    # returned order preserved, and an opaque cursor continuation — no
    # durable-projection claim, no ordering promise, no refresh guidance.
    list_issues = by_name["list_issues"]
    assert "bounded on-demand GitHub read" in list_issues["description"]
    assert "Workspace and Repository IDs" in list_issues["description"]
    assert "provider's returned order is preserved" in list_issues["description"]
    for retired in (
        "durable-projection",
        "deterministically",
        "request_github_refresh",
        "projection",
        "mirror",
    ):
        assert retired not in list_issues["description"]
    state = list_issues["inputSchema"]["properties"]["state"]
    # The state filter description names GitHub's filter; the accepted
    # values, default and request shape are unchanged.
    assert state["enum"] == ["open", "closed", "all"]
    assert state["description"] == (
        "GitHub's native issue-state filter applied to the bounded provider page (default open)"
    )

    # get_issue additionally requires the repository-local issue number:
    # the on-demand targeted read, no selector matrix, no fallback address,
    # no refresh guidance, and no promised single failure outcome (provider
    # authorization and not-found failures surface their distinct typed
    # errors).
    get_issue = by_name["get_issue"]
    assert "on-demand GitHub read" in get_issue["description"]
    assert "issue_number" in get_issue["description"]
    assert "typed error" in get_issue["description"]
    assert "fallback" in get_issue["description"]
    assert "uniform" not in get_issue["description"]
    assert get_issue["inputSchema"]["required"] == [
        "workspace_id",
        "repository_id",
        "issue_number",
    ]
    for retired in (
        "lookup_by",
        "issue_id",
        "projection UUID",
        "mirror",
        "request_github_refresh",
    ):
        assert retired not in get_issue["description"]
        assert retired not in get_issue["inputSchema"]["properties"]

    # create_task addresses the issue natively and validates the stable
    # numeric identity at intake — no projection-UUID address.
    create_task = by_name["create_task"]
    assert "issue_number" in create_task["description"]
    assert "github_issue_id" in create_task["description"]
    assert "identity validation" in create_task["description"]
    assert "projection UUID" not in create_task["description"]
    assert "lookup_by" not in create_task["description"]
    assert create_task["inputSchema"]["required"] == [
        "workspace_id",
        "repository_id",
        "issue_number",
        "github_issue_id",
    ]


# --- get_issue native addressing -------------------------------------------------


def test_get_issue_addresses_the_exact_issue_number(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #610: get_issue addresses GitHub's targeted issue-number read —
    no selector matrix and no internal projection UUID."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    item = _issue_item(workspace_id)
    by_number_calls: list[dict[str, Any]] = []

    def fake_by_number(*args: Any, **kwargs: Any) -> SimpleNamespace:
        by_number_calls.append(kwargs)
        return SimpleNamespace(item=item, body="Full nullable requirements body.")

    monkeypatch.setattr(
        "openorc.services.github_issue_reads.get_repository_issue_for_owner_by_number",
        fake_by_number,
    )
    with client:
        by_number = _result(
            _call_tool(
                client,
                token,
                "get_issue",
                {
                    "workspace_id": str(workspace_id),
                    "repository_id": str(repository_id),
                    "issue_number": 543,
                },
            )
        )
    assert len(by_number_calls) == 1
    assert by_number_calls[0]["issue_number"] == 543
    assert by_number_calls[0]["profile_id"] == PROFILE_ID
    structured = by_number["structuredContent"]
    assert structured["github"]["id"] == 987654
    assert structured["github"]["number"] == 543
    assert structured["github"]["body"] == "Full nullable requirements body."
    assert "id" not in structured["openorc"]
    assert structured["openorc"]["actions"] == ["create_task"]
    assert json.loads(by_number["content"][0]["text"]) == structured
    _assert_tool_conforms(by_number, "get_issue")


def test_list_issues_delegates_the_exact_scope_and_preserves_the_cursor(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    calls: list[dict[str, Any]] = []

    def fake_list(*args: Any, **kwargs: Any) -> tuple[list[SimpleNamespace], str]:
        calls.append(kwargs)
        return [_issue_item(workspace_id)], "issue-544"

    monkeypatch.setattr(
        "openorc.services.github_issue_reads.list_repository_issues_for_owner", fake_list
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "list_issues",
                {"workspace_id": str(workspace_id), "repository_id": str(repository_id)},
            )
        )
    assert calls[0]["workspace_id"] == workspace_id
    assert calls[0]["repository_id"] == repository_id
    assert calls[0]["profile_id"] == PROFILE_ID
    assert calls[0]["state"] == "open"  # the documented default
    assert calls[0]["cursor"] is None
    structured = result["structuredContent"]
    assert structured["next_cursor"] == "issue-544"
    _assert_tool_conforms(result, "list_issues")


def test_list_tasks_scope_conditionals_and_per_scope_archival_defaults(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The explicit scope is never widened, and the documented archival
    defaults differ by scope: issue attempt history includes archived
    attempts (all), Workspace/Repository lists default to current."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.READY_TO_PLAN)
    calls: list[dict[str, Any]] = []

    def fake_issue_list(*args: Any, **kwargs: Any) -> tuple[list[SimpleNamespace], None]:
        calls.append(kwargs)
        return [_summary_item(task)], None

    monkeypatch.setattr("openorc.services.task_reads.list_issue_tasks_for_owner", fake_issue_list)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "list_tasks",
                {
                    "workspace_id": str(workspace_id),
                    "scope": "issue",
                    "repository_id": str(repository_id),
                    "github_issue_id": 987654,
                },
            )
        )
    assert calls[0]["archival"] == "all"  # the issue-attempt-history default
    assert calls[0]["github_issue_id"] == 987654
    assert calls[0]["profile_id"] == PROFILE_ID
    list_item = result["structuredContent"]["items"][0]["openorc"]
    assert list_item["id"] == str(task.id)
    # The compact current-work collection rides the shared summary (the
    # REST-parity wire shape), unknown review context included.
    assert list_item["current_work"] == [
        {
            "operation": "reviewer_review",
            "role": "reviewer",
            "review_purpose": "pr_review",
            "review_iteration_number": 2,
        },
        {
            "operation": "pr_remediation_execution",
            "role": "producer",
            "review_purpose": None,
            "review_iteration_number": None,
        },
    ]
    _assert_tool_conforms(result, "list_tasks")


def test_list_tasks_rejects_scope_mismatches_with_zero_service_calls(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    called: list[int] = []

    def refuse(*args: Any, **kwargs: Any) -> tuple[list[Any], None]:
        called.append(1)
        return [], None

    for name in (
        "list_workspace_tasks_for_owner",
        "list_repository_tasks_for_owner",
        "list_issue_tasks_for_owner",
    ):
        monkeypatch.setattr(f"openorc.services.task_reads.{name}", refuse)
    with client:
        missing_issue_id = _call_tool(
            client,
            token,
            "list_tasks",
            {
                "workspace_id": str(workspace_id),
                "scope": "issue",
                "repository_id": str(repository_id),
            },
        )
        missing_repository_id = _call_tool(
            client,
            token,
            "list_tasks",
            {
                "workspace_id": str(workspace_id),
                "scope": "issue",
                "issue_id": str(uuid4()),
            },
        )
        widened_scope = _call_tool(
            client,
            token,
            "list_tasks",
            {
                "workspace_id": str(workspace_id),
                "scope": "workspace",
                "repository_id": str(repository_id),
            },
        )
    assert missing_issue_id.json()["error"]["code"] == INVALID_PARAMS
    assert missing_repository_id.json()["error"]["code"] == INVALID_PARAMS
    assert widened_scope.json()["error"]["code"] == INVALID_PARAMS
    assert called == []


def test_list_tasks_rejects_the_incompatible_archive_order_through_the_shared_service(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #627: the order/archival compatibility stays with the shared
    list services — no MCP-specific pre-dispatch duplication. An
    incompatible combination reaches the shared service and surfaces as the
    established typed ``isError`` result; a supported call delegates the
    order verbatim to the same service."""
    import contextlib

    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    calls: list[dict[str, Any]] = []

    def fake_page(
        pool: Any,
        *,
        statuses: Any,
        archival: str,
        limit: int,
        order: str | None = None,
        **_kwargs: Any,
    ) -> list[Any]:
        calls.append({"order": order, "archival": archival, "limit": limit})
        return []

    @contextlib.contextmanager
    def fake_read_tx(pool: Any) -> Any:
        yield pool

    # Focus the shared service's inner page seam only: the service itself —
    # its order/archival validation boundary included — runs for real.
    monkeypatch.setattr(
        "openorc.services.task_reads.require_profile_workspace", lambda pool, **kwargs: None
    )
    monkeypatch.setattr("openorc.services.task_reads.composed_read_transaction", fake_read_tx)
    monkeypatch.setattr("openorc.services.task_reads.list_workspace_tasks_page", fake_page)
    monkeypatch.setattr("openorc.services.task_reads.list_repository_tasks_page", fake_page)
    monkeypatch.setattr("openorc.services.task_reads.list_issue_tasks_page", fake_page)

    with client:
        incompatible = _call_tool(
            client,
            token,
            "list_tasks",
            {"workspace_id": str(workspace_id), "scope": "workspace", "order": "archived_at_desc"},
        )
        unsupported = _call_tool(
            client,
            token,
            "list_tasks",
            {"workspace_id": str(workspace_id), "scope": "workspace", "order": "created_at_desc"},
        )
        supported = _call_tool(
            client,
            token,
            "list_tasks",
            {
                "workspace_id": str(workspace_id),
                "scope": "workspace",
                "archival": "archived",
                "order": "archived_at_desc",
            },
        )

    # The shared service rejected the incompatible combination through the
    # established typed isError result: the only page read recorded is the
    # supported call's — the incompatible combination never reached it.
    incompatible_result = incompatible.json()["result"]
    assert incompatible_result["isError"] is True
    assert "requires archival" in incompatible_result["content"][0]["text"]

    # An order value outside the advertised closed vocabulary is the
    # protocol-level invalid-params rejection (schema validation).
    assert unsupported.json()["error"]["code"] == INVALID_PARAMS

    # The supported combination reaches the shared service verbatim.
    supported_result = _result(supported)
    assert supported_result["structuredContent"] == {"items": [], "next_cursor": None}
    assert calls == [{"order": "archived_at_desc", "archival": "archived", "limit": 51}]
    _assert_tool_conforms(supported_result, "list_tasks")


# --- canonical Task reads ----------------------------------------------------------


def _session(workspace_id: UUID, task_id: UUID) -> TaskAgentSession:
    return TaskAgentSession(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
        connection_id=uuid4(),
        # A READY session is initialized: the external identity and the
        # effective configuration snapshot are established facts.
        external_session_id="cline:session-42",
        lifecycle_status=TaskSessionLifecycleStatus.READY,
        effective_config_snapshot={"cline": {"provider": "openrouter"}},
        reported_provider=None,
        reported_model=None,
        reported_runtime_version=None,
        retained_cost_usd=Decimal("1.25"),
        cost_observed_at=NOW,
        initialized_at=NOW,
        ended_at=None,
        created_at=NOW,
        updated_at=NOW,
    )


def _review_loop_facts(workspace_id: UUID, task_id: UUID) -> SimpleNamespace:
    """One open PR-review loop with its latest finalized iteration whose
    findings are the canonical typed finding objects."""
    loop = ReviewLoop(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task_id,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=5,
        status=ReviewLoopStatus.OPEN,
        closed_at=None,
        created_at=NOW,
    )
    iteration = ReviewIteration(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task_id,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=None,
        # A PR-review iteration binds the exact TaskPullRequest plus the
        # reviewed head (domain invariant).
        task_pull_request_id=uuid4(),
        reviewed_head_sha="def456",
        outcome=ReviewOutcome.CHANGES_REQUESTED,
        summary="Please fix the imports.",
        findings=[{"code": "style", "file": "app.py", "line": 12}],
        decided_at=NOW,
        created_at=NOW,
    )
    return SimpleNamespace(
        loop=loop,
        presented_iterations=(SimpleNamespace(iteration=iteration),),
        iteration_total=1,
        iterations_bounded=True,
    )


def _execution(workspace_id: UUID, task_id: UUID) -> Execution:
    return Execution(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task_id,
        producer_session_id=uuid4(),
        execution_number=1,
        status=ExecutionStatus.SUCCEEDED,
        created_at=NOW,
        updated_at=NOW,
        implementation_result={
            "status": "COMPLETED",
            "branch": "feat/task",
            "summary": "Implemented.",
            "changes": ["a", "b"],
            "validation": ["checks passed"],
            "notes": None,
        },
    )


def _detail(task: Task) -> SimpleNamespace:
    """One composed populated TaskDetail: the actual domain shapes the
    projections must carry — gate with its offered menu, a populated session,
    an execution with its canonical result, a review loop whose iteration
    findings are typed objects, a pending interaction with its honestly
    absent session identity and start instant, a receipt, an intent, and the
    Task's committed terminalization (detail cleanup evidence included)."""
    gate = _pending_gate(task.workspace_id, task.id)
    summary = _summary_item(task, actions=("start", "cancel_task"))
    summary.current_gate = SimpleNamespace(gate=gate, actions=("approve", "cancel_task", "discuss"))
    return SimpleNamespace(
        summary=summary,
        current_plan=None,
        sessions=[
            SimpleNamespace(
                session=_session(task.workspace_id, task.id),
                configured_provider="openrouter",
                configured_model="anthropic/claude-sonnet-4.5",
            )
        ],
        executions=[
            SimpleNamespace(
                execution=_execution(task.workspace_id, task.id),
                result={  # the E6 validated canonical implementation result
                    "status": "COMPLETED",
                    "branch": "feat/task",
                    "summary": "Implemented.",
                    "changes": ["a", "b"],
                    "validation": ["checks passed"],
                    "notes": None,
                },
            )
        ],
        executions_total=1,
        planning_bootstrap_stage=None,
        review_loops=[_review_loop_facts(task.workspace_id, task.id)],
        pending_runtime_interactions=[
            SimpleNamespace(
                operation="planning_bootstrap",
                role="producer",
                task_agent_session_id=None,  # honestly absent pre-establishment
                subject={"kind": "prepare", "stage": "prepare"},  # the typed object
                started_at=None,  # residue claimed before instant evidence
            )
        ],
        pending_runtime_requests=[],
        pending_runtime_requests_total=0,
        outstanding_receipts=[],
        outstanding_receipts_total=0,
        outstanding_intents=[],
        outstanding_intents_total=0,
    )


def test_get_task_projects_the_canonical_detail_with_gate_and_state_token(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.WAITING_FOR_OWNER)
    detail = _detail(task)
    calls: list[dict[str, Any]] = []

    def fake_get(*args: Any, **kwargs: Any) -> SimpleNamespace:
        calls.append(kwargs)
        return detail

    monkeypatch.setattr("openorc.services.task_reads.get_task_for_owner", fake_get)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_task",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
    assert calls[0]["task_id"] == task.id
    assert calls[0]["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]["openorc"]
    # The canonical read: the exact current gate and its backend-generated
    # actions, the exact state_token, and the durable cost facts.
    assert structured["id"] == str(task.id)
    assert structured["status"] == "waiting_for_owner"
    assert structured["state_token"] == str(task.state_token)
    assert structured["current_owner_gate"]["actions"] == [
        "approve",
        "cancel_task",
        "discuss",
    ]
    assert structured["current_owner_gate"]["gate_type"] == "implementation_authorization"
    assert structured["current_owner_gate"]["status"] == "pending"
    assert structured["cost"]["retained_cost_usd"] == "1.25"
    assert structured["actions"] == ["start", "cancel_task"]
    # The summary-embedded current-work collection is populated on the
    # detail block exactly as on the list items (list/detail parity).
    assert structured["current_work"] == [
        {
            "operation": "reviewer_review",
            "role": "reviewer",
            "review_purpose": "pr_review",
            "review_iteration_number": 2,
        },
        {
            "operation": "pr_remediation_execution",
            "role": "producer",
            "review_purpose": None,
            "review_iteration_number": None,
        },
    ]
    # The populated composition: the session's captured configuration, the
    # execution's canonical result, and the review iteration's typed finding
    # objects.
    session = structured["sessions"][0]
    assert session["role"] == "producer"
    assert session["configured_provider"] == "openrouter"
    assert session["retained_cost_usd"] == "1.25"
    execution = structured["executions"][0]
    assert execution["result"]["status"] == "COMPLETED"
    assert execution["result"]["changes"] == ["a", "b"]
    review_loop = structured["review_loops"][0]
    iteration = review_loop["iterations"][0]
    assert iteration["outcome"] == "changes_requested"
    assert iteration["findings"] == [{"code": "style", "file": "app.py", "line": 12}]
    assert review_loop["iteration_total"] == 1
    # The pending interaction carries its honestly absent session identity
    # and start instant (never the string 'None') and its typed subject.
    interaction = structured["pending_runtime_interactions"][0]
    assert interaction["task_agent_session_id"] is None
    assert interaction["started_at"] is None
    assert interaction["subject"] == {"kind": "prepare", "stage": "prepare"}
    assert json.loads(result["content"][0]["text"]) == result["structuredContent"]
    _assert_tool_conforms(result, "get_task")


def test_get_task_projects_the_terminalization_detail_cleanup_evidence(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The detail's terminalization carries the bounded cleanup-send
    evidence the summary shape omits, exactly like the REST detail."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(
        workspace_id,
        status=TaskStatus.CANCELLED,
        archived_at=NOW,
        terminalization_outcome=TaskStatus.CANCELLED,
        terminalization_origin=TaskTerminalizationOrigin.OWNER_CANCELLED,
        terminalization_established_at=NOW,
        cleanup_send_claimed_at=NOW,
        cleanup_send_settled_at=NOW,
    )
    detail = _detail(task)
    monkeypatch.setattr(
        "openorc.services.task_reads.get_task_for_owner", lambda *args, **kwargs: detail
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_task",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
    terminalization = result["structuredContent"]["openorc"]["terminalization"]
    assert terminalization["outcome"] == "cancelled"
    assert terminalization["origin"] == "owner_cancelled"
    assert terminalization["cleanup_send_claimed_at"] == NOW.isoformat()
    assert terminalization["cleanup_send_settled_at"] == NOW.isoformat()
    _assert_tool_conforms(result, "get_task")


def test_get_task_history_projects_historical_gates_without_actionable_menus(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Historical domain records, not reconstructed audit events: a
    historical OwnerGate carries its decision record only, and the
    projection dispatch covers the real domain vocabulary."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id)
    plan = PlanRevision(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task.id,
        revision_number=1,
        content="The plan.",
        repository_base_sha="abc123",
        created_at=NOW,
    )
    gate = OwnerGate(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task.id,
        gate_type=OwnerGateType.MERGE_DECISION,
        status=OwnerGateStatus.APPROVED,
        plan_revision_id=None,
        subject_head_sha="def456",
        task_pull_request_id=uuid4(),
        task_block_id=None,
        decided_at=NOW,
        created_at=NOW,
    )
    history = SimpleNamespace(
        task_id=task.id,
        collections=[
            SimpleNamespace(name="plan_revisions", items=[plan], next_cursor="next-page", total=1),
            SimpleNamespace(name="owner_gates", items=[gate], next_cursor=None, total=1),
        ],
    )
    calls: list[dict[str, Any]] = []

    def fake_history(*args: Any, **kwargs: Any) -> SimpleNamespace:
        calls.append(kwargs)
        return history

    monkeypatch.setattr("openorc.services.task_history.list_task_history_for_owner", fake_history)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_task_history",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
        selected = _result(
            _call_tool(
                client,
                token,
                "get_task_history",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "collections": ["plan_revisions", "owner_gates"],
                },
            )
        )
        invalid = _call_tool(
            client,
            token,
            "get_task_history",
            {
                "workspace_id": str(workspace_id),
                "task_id": str(task.id),
                "collections": ["blocks"],
            },
        )
    assert len(calls) == 2
    assert calls[0]["task_id"] == task.id
    assert calls[0]["collections"] is None
    assert calls[1]["collections"] == ["plan_revisions", "owner_gates"]
    assert selected["structuredContent"] == result["structuredContent"]
    assert invalid.json()["error"]["code"] == INVALID_PARAMS
    collections = result["structuredContent"]["collections"]
    assert "actions" not in collections[1]["items"][0]  # never actionable
    assert collections[1]["items"][0]["status"] == "approved"
    assert collections[0]["items"][0]["content"] == "The plan."
    assert collections[0]["next_cursor"] == "next-page"
    _assert_tool_conforms(result, "get_task_history")


def test_list_workflow_events_exposes_the_complete_audit_vocabulary(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression: the audit read exposes the complete existing event
    vocabulary — an event outside the ten selected C5 notification types is
    projected like any other, proving no MCP-specific filtering exists. The
    fixtures are real PublicWorkflowEvent records, including one with a
    non-null subject UUID."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    events = [
        PublicWorkflowEvent(
            id=uuid4(),
            workspace_id=workspace_id,
            task_id=None,
            event_type="workspace_configuration_changed",  # outside the C5 ten
            actor_type="openorc",
            actor_id=None,
            subject_type="workspace",
            subject_id=workspace_id,  # a real subject UUID
            context={},
            created_at=NOW,
        ),
        PublicWorkflowEvent(
            id=uuid4(),
            workspace_id=workspace_id,
            task_id=uuid4(),
            event_type="task_created",
            actor_type="owner",
            actor_id=str(PROFILE_ID),
            subject_type="task",
            subject_id=uuid4(),
            context={"github_issue_number": 543},
            created_at=NOW,
        ),
    ]
    calls: list[dict[str, Any]] = []

    def fake_workspace_events(*args: Any, **kwargs: Any) -> tuple[list[PublicWorkflowEvent], str]:
        calls.append(kwargs)
        return events, "event-page-2"

    monkeypatch.setattr(
        "openorc.services.event_reads.list_workspace_events_for_owner", fake_workspace_events
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "list_workflow_events",
                {"workspace_id": str(workspace_id), "scope": "workspace"},
            )
        )
    assert calls[0]["workspace_id"] == workspace_id
    assert calls[0]["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]
    assert structured["next_cursor"] == "event-page-2"
    types = [item["event_type"] for item in structured["items"]]
    assert "workspace_configuration_changed" in types  # complete vocabulary
    assert "task_created" in types
    assert structured["items"][1]["actor_id"] == str(PROFILE_ID)
    # Subject UUIDs serialize as their canonical string form, never null
    # coerced and never dropped.
    assert structured["items"][0]["subject_id"] == str(workspace_id)
    assert isinstance(structured["items"][1]["subject_id"], str)
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "list_workflow_events")


def test_list_workflow_events_task_scope_requires_the_exact_task(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    called: list[int] = []

    def refuse(*args: Any, **kwargs: Any) -> tuple[list[Any], None]:
        called.append(1)
        return [], None

    monkeypatch.setattr("openorc.services.event_reads.list_task_events_for_owner", refuse)
    with client:
        missing_task = _call_tool(
            client,
            token,
            "list_workflow_events",
            {"workspace_id": str(workspace_id), "scope": "task"},
        )
    assert missing_task.json()["error"]["code"] == INVALID_PARAMS
    assert called == []


# --- transient runtime reads --------------------------------------------------------


def test_get_task_telemetry_reports_honestly_unknown_facts(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A session that cannot be read reports every fact unknown, never
    guessed; nothing is recorded durably by the read-and-discard snapshot."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id)
    session_id = uuid4()
    projection = SimpleNamespace(
        task_id=task.id,
        sessions=[
            SimpleNamespace(
                task_agent_session_id=session_id,
                role=_enum("producer"),
                lifecycle_status=_enum("running"),
                snapshot=None,
            )
        ],
    )
    monkeypatch.setattr(
        workflow_governance,
        "build_cline_telemetry_factory",
        lambda pool, *, workspace_id, task_id: object(),
    )
    monkeypatch.setattr(
        workflow_governance,
        "project_task_telemetry_snapshot",
        lambda *args, **kwargs: projection,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_task_telemetry",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
    entry = result["structuredContent"]["sessions"][0]
    assert entry["task_agent_session_id"] == str(session_id)
    assert entry["connectivity"]["availability"] == "unknown"
    assert entry["connectivity"]["value"] is None
    assert entry["root_usage"]["value"] is None
    _assert_tool_conforms(result, "get_task_telemetry")


def test_get_task_reviewer_conversation_projects_the_transient_read(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id)
    session_id = uuid4()
    projection = SimpleNamespace(
        task_id=task.id,
        reviewer_session_id=session_id,
        messages=(
            SimpleNamespace(index=0, kind="user", text="Hello"),
            SimpleNamespace(index=1, kind="assistant", text=None),
        ),
    )
    monkeypatch.setattr(
        workflow_governance,
        "build_cline_reviewer_conversation_factory",
        lambda pool, *, workspace_id, task_id: object(),
    )
    monkeypatch.setattr(
        workflow_governance,
        "project_task_reviewer_conversation",
        lambda *args, **kwargs: projection,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_task_reviewer_conversation",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
    structured = result["structuredContent"]
    assert structured["reviewer_session_id"] == str(session_id)
    assert structured["messages"] == [
        {"index": 0, "kind": "user", "text": "Hello"},
        {"index": 1, "kind": "assistant", "text": None},
    ]
    _assert_tool_conforms(result, "get_task_reviewer_conversation")


def test_get_owner_gate_discussion_status_without_exchange_is_not_available(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task_id = uuid4()
    owner_gate_id = uuid4()
    monkeypatch.setattr(
        "openorc.services.task_owner_reviewer_discussion.get_owner_gate_discussion_status",
        lambda *args, **kwargs: None,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_owner_gate_discussion_status",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task_id),
                    "owner_gate_id": str(owner_gate_id),
                },
            )
        )
    assert result["isError"] is True
    assert "structuredContent" not in result


# --- consequential commands: complete composition -----------------------------------


def test_create_task_re_proves_eligibility_through_the_service(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The offered action is navigation, never authorization: the intake
    eligibility is freshly re-proved by the shared service, and the command
    snapshot carries the exact post-write facts including the state_token."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    pool = _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    repository_id = uuid4()
    task = _task(workspace_id)
    calls: list[dict[str, Any]] = []

    def fake_intake(pool_arg, github_client, **kwargs: Any) -> SimpleNamespace:
        calls.append({"pool": pool_arg, "github_client": github_client, **kwargs})
        return SimpleNamespace(task=task, created=True)

    monkeypatch.setattr(
        "openorc.services.task_intake.intake_repository_task_for_owner",
        fake_intake,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "create_task",
                {
                    "workspace_id": str(workspace_id),
                    "repository_id": str(repository_id),
                    "issue_number": 543,
                    "github_issue_id": 987654,
                },
            )
        )
    assert calls[0]["pool"] is pool
    assert calls[0]["profile_id"] == PROFILE_ID
    assert calls[0]["workspace_id"] == workspace_id
    assert calls[0]["issue_number"] == 543
    assert calls[0]["expected_github_issue_id"] == 987654
    assert calls[0]["dependencies_acknowledgement"] is None
    structured = result["structuredContent"]
    assert structured["outcome"] == "task_created"
    assert structured["created"] is True
    assert structured["task"]["task_id"] == str(task.id)
    assert structured["task"]["status"] == "ready_to_plan"
    assert structured["task"]["state_token"]
    _assert_tool_conforms(result, "create_task")


def test_create_task_returns_the_typed_confirmation_required_decision(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #609: a positive outstanding dependency count or an explicitly
    unknown dependency status — without a matching acknowledgement — is the
    structured advisory decision with NO Task on the warning branch."""
    from openorc.services.task_intake import (
        DependencyWarningKind,
        TaskDependencyWarning,
        TaskIntakeConfirmationRequired,
    )

    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()

    def fake_intake(*args: Any, **kwargs: Any) -> TaskIntakeConfirmationRequired:
        return TaskIntakeConfirmationRequired(
            warning=TaskDependencyWarning(
                kind=DependencyWarningKind.OUTSTANDING,
                outstanding_count=3,
                issue_html_url="https://github.com/example/repo/issues/543",
            )
        )

    monkeypatch.setattr(
        "openorc.services.task_intake.intake_repository_task_for_owner",
        fake_intake,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "create_task",
                {
                    "workspace_id": str(workspace_id),
                    "repository_id": str(uuid4()),
                    "issue_number": 543,
                    "github_issue_id": 987654,
                },
            )
        )
    structured = result["structuredContent"]
    assert structured == {
        "outcome": "confirmation_required",
        "warning": "outstanding",
        "outstanding_count": 3,
        "issue_html_url": "https://github.com/example/repo/issues/543",
    }
    _assert_tool_conforms(result, "create_task")


def test_create_task_passes_the_matching_acknowledgement_through(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openorc.services.task_intake import (
        DependencyWarningKind,
        TaskDependencyAcknowledgement,
    )

    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id)
    calls: list[dict[str, Any]] = []

    def fake_intake(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return SimpleNamespace(task=task, created=True)

    monkeypatch.setattr(
        "openorc.services.task_intake.intake_repository_task_for_owner",
        fake_intake,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "create_task",
                {
                    "workspace_id": str(workspace_id),
                    "repository_id": str(uuid4()),
                    "issue_number": 543,
                    "github_issue_id": 987654,
                    "dependencies_acknowledgement": {
                        "kind": "unknown",
                    },
                },
            )
        )
    acknowledgement = calls[0]["dependencies_acknowledgement"]
    assert isinstance(acknowledgement, TaskDependencyAcknowledgement)
    assert acknowledgement.kind is DependencyWarningKind.UNKNOWN
    assert acknowledgement.outstanding_count is None
    assert result["structuredContent"]["outcome"] == "task_created"
    _assert_tool_conforms(result, "create_task")


def test_create_task_rejects_an_inconsistent_acknowledgement(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    with client:
        missing_count = _call_tool(
            client,
            token,
            "create_task",
            {
                "workspace_id": str(uuid4()),
                "repository_id": str(uuid4()),
                "issue_number": 543,
                "github_issue_id": 987654,
                "dependencies_acknowledgement": {"kind": "outstanding"},
            },
        )
        unknown_with_count = _call_tool(
            client,
            token,
            "create_task",
            {
                "workspace_id": str(uuid4()),
                "repository_id": str(uuid4()),
                "issue_number": 543,
                "github_issue_id": 987654,
                "dependencies_acknowledgement": {"kind": "unknown", "outstanding_count": 1},
            },
        )
        bad_kind = _call_tool(
            client,
            token,
            "create_task",
            {
                "workspace_id": str(uuid4()),
                "repository_id": str(uuid4()),
                "issue_number": 543,
                "github_issue_id": 987654,
                "dependencies_acknowledgement": {"kind": "whatever"},
            },
        )
    for response in (missing_count, unknown_with_count, bad_kind):
        assert response.json()["error"]["code"] == INVALID_PARAMS


def test_start_task_composes_the_f11_queue_wake_submission_seam(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The queue-first Start submits its post-commit F11 wake through the
    serving process's own operation seam, exactly like the REST router; the
    wake outcome is separately-typed delivery evidence."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.QUEUED, queued_at=NOW)
    captured: dict[str, Any] = {}

    def fake_start(*args: Any, **kwargs: Any) -> SimpleNamespace:
        captured.update(kwargs)
        return SimpleNamespace(
            task=task, queue_wake_outcome=SubmissionOutcome.ACCEPTED_FOR_DELIVERY
        )

    monkeypatch.setattr("openorc.services.task_start.start_task_for_owner", fake_start)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "start_task",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    assert isinstance(captured["queue_wake"], F1TaskQueueWakeSubmission)
    assert captured["expected_state_token"] == task.state_token
    structured = result["structuredContent"]
    assert structured["task"]["status"] == "queued"
    assert structured["task"]["queued_at"] == NOW.isoformat()
    assert structured["queue_wake_outcome"] == "accepted_for_delivery"
    _assert_tool_conforms(result, "start_task")


def test_authorize_implementation_submits_the_f1_continuation_through_the_serving_process(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The committed approval arranges its already-owned E5→E6 F1
    continuation post-commit, resolved from the serving process's own
    submission seam; a committed outcome and its delivery evidence stay
    separate facts."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    pool = _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.IMPLEMENTING)
    gate = _pending_gate(workspace_id, task.id)
    authorization = SimpleNamespace(task=task, owner_gate=gate)
    submissions: list[dict[str, Any]] = []

    def fake_submit(authorization_arg, **kwargs: Any) -> SimpleNamespace:
        submissions.append({"authorization": authorization_arg, **kwargs})
        return SimpleNamespace(outcome=SubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    monkeypatch.setattr(
        "openorc.services.task_implementation_authorization.approve_implementation_authorization",
        lambda *args, **kwargs: authorization,
    )
    monkeypatch.setattr(
        workflow_governance, "submit_authorized_implementation_after_approval", fake_submit
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "authorize_implementation",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    assert len(submissions) == 1
    assert submissions[0]["authorization"] is authorization
    assert submissions[0]["profile_id"] == PROFILE_ID
    dependencies = submissions[0]["dependencies"]
    # The continuation submits through the serving process's own seam — the
    # same operation submitter and pool seam the REST router resolves.
    assert (
        dependencies.continuation_submitter_provider(None)
        is cast(Any, client.app).state.operation_submitter
    )
    assert dependencies.database_pool_provider(None) is pool
    structured = result["structuredContent"]
    assert structured["task"]["status"] == "implementing"
    assert structured["owner_gate"]["id"] == str(gate.id)
    assert structured["continuation_outcome"] == "accepted_for_delivery"
    _assert_tool_conforms(result, "authorize_implementation")


def test_authorize_pr_publication_projects_committed_approval_and_delivery_evidence(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.WAITING_FOR_OWNER)
    gate = _pending_gate(workspace_id, task.id)
    authorization = SimpleNamespace(task=task, owner_gate=gate)
    submissions: list[dict[str, Any]] = []

    def fake_submit(authorization_arg, **kwargs: Any) -> SimpleNamespace:
        submissions.append({"authorization": authorization_arg, **kwargs})
        return SimpleNamespace(outcome=SubmissionOutcome.UNCERTAIN)

    monkeypatch.setattr(
        "openorc.services.task_pr_authorization.approve_pr_authorization",
        lambda *args, **kwargs: authorization,
    )
    monkeypatch.setattr(workflow_governance, "submit_pr_composition_after_approval", fake_submit)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "authorize_pr_publication",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    assert len(submissions) == 1
    # An uncertain continuation never fails or reverses the committed
    # approval: the structured result carries both facts, distinctly.
    structured = result["structuredContent"]
    assert structured["task"]["status"] == "waiting_for_owner"
    assert structured["continuation_outcome"] == "uncertain"
    _assert_tool_conforms(result, "authorize_pr_publication")


def test_resume_and_cost_continue_submit_the_original_session_continuation(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both blocked-Task continuation authorizations arrange the one-shot
    original-session submission post-commit with separately-typed evidence."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.REVIEWING)
    gate = _pending_gate(workspace_id, task.id)
    block = SimpleNamespace(id=uuid4(), reason=_enum("owner_abort"), created_at=NOW)
    outcome = SimpleNamespace(task=task, resolved_owner_gate=gate, resolved_task_block=block)
    submissions: list[dict[str, Any]] = []

    def fake_submit(authorized, **kwargs: Any) -> SimpleNamespace:
        submissions.append({"authorized": authorized, **kwargs})
        return SimpleNamespace(outcome=SubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    monkeypatch.setattr(
        workflow_governance, "submit_task_session_resume_after_authorization", fake_submit
    )
    gate_arguments = {
        "workspace_id": str(workspace_id),
        "task_id": str(task.id),
        "owner_gate_id": str(gate.id),
        "state_token": str(task.state_token),
    }
    monkeypatch.setattr(
        "openorc.services.task_owner_resume.resume_task_after_abort",
        lambda *args, **kwargs: outcome,
    )
    continue_outcome = SimpleNamespace(
        task=task,
        resolved_owner_gate=gate,
        resolved_task_block=block,
        effective_cost_threshold_usd=Decimal("17.50"),
    )
    monkeypatch.setattr(
        "openorc.services.task_owner_cost_continue.continue_task_after_cost_limit",
        lambda *args, **kwargs: continue_outcome,
    )
    with client:
        resume_result = _result(_call_tool(client, token, "resume_task", gate_arguments))
        continue_result = _result(
            _call_tool(client, token, "continue_task_after_cost_limit", gate_arguments)
        )
    assert submissions[0]["authorized"] is outcome
    assert submissions[1]["authorized"] is continue_outcome
    assert len(submissions) == 2
    resume_structured = resume_result["structuredContent"]
    assert resume_structured["owner_gate"]["id"] == str(gate.id)
    assert resume_structured["task_block"]["id"] == str(block.id)
    assert resume_structured["continuation_outcome"] == "accepted_for_delivery"
    _assert_tool_conforms(resume_result, "resume_task")
    continue_structured = continue_result["structuredContent"]
    # The refreshed spending threshold is exact decimal text.
    assert continue_structured["effective_cost_threshold_usd"] == "17.50"
    assert continue_structured["continuation_outcome"] == "accepted_for_delivery"
    _assert_tool_conforms(continue_result, "continue_task_after_cost_limit")


def test_approve_and_merge_pr_composes_the_f10_f12_seams_and_projects_the_outcome(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The merge command runs the real Owner merge through the shared
    service with the F10/F12 submission seams composed, and the response
    maps the service's classified outcome kinds verbatim — never blanket
    success."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.REVIEWING)
    gate = _pending_gate(workspace_id, task.id)
    retry_gate = _pending_gate(workspace_id, task.id)
    outcome = SimpleNamespace(
        kind=_enum("retry_gate_installed"),
        task=task,
        pull_request=None,
        retry_gate=retry_gate,
        task_block=None,
        merge_commit_sha=None,
        retry_attempt=None,
        merge_rejection=SimpleNamespace(
            reason=_enum("not_mergeable"),
            merge_state_support="behind",
        ),
    )
    captured: dict[str, Any] = {}

    def fake_merge(*args: Any, **kwargs: Any) -> SimpleNamespace:
        captured.update(kwargs)
        return outcome

    monkeypatch.setattr("openorc.services.task_merge_lifecycle.request_task_merge", fake_merge)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "approve_and_merge_pr",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    # The F10/F12 submission seams compose this serving process's submitter.
    assert isinstance(
        captured["terminal_finalization_submission"], F1TerminalFinalizationSubmission
    )
    assert captured["expected_state_token"] == task.state_token
    assert captured["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]
    # The classified kind is projected verbatim: a newly installed retry
    # gate is the truthful disposition, not a merge confirmation.
    assert structured["kind"] == "retry_gate_installed"
    assert structured["merge_commit_sha"] is None
    assert structured["retry_gate"]["id"] == str(retry_gate.id)
    # Issue #617: the bounded refusal reason is projected through the MCP
    # surface too — the actionable classification plus the recognized
    # branch-update support fact, never a provider payload.
    assert structured["merge_rejection"] == {
        "reason": "not_mergeable",
        "merge_state_support": "behind",
    }
    _assert_tool_conforms(result, "approve_and_merge_pr")


def test_approve_and_merge_pr_projects_a_refusal_whose_read_failed(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A definitively refused merge whose post-refusal reconciliation read
    failed returns blocked_uncertain with the bounded refusal classification
    and no merge-state support — uncertainty about the follow-up read does
    not erase a known refusal (issue #617)."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.REVIEWING)
    gate = _pending_gate(workspace_id, task.id)
    block = SimpleNamespace(
        id=uuid4(), reason=_enum("external_operation_uncertain"), created_at=NOW
    )
    outcome = SimpleNamespace(
        kind=_enum("blocked_uncertain"),
        task=task,
        pull_request=None,
        retry_gate=None,
        task_block=block,
        merge_commit_sha=None,
        retry_attempt=None,
        merge_rejection=SimpleNamespace(
            reason=_enum("unknown"),
            merge_state_support=None,
        ),
    )

    def fake_merge(*args: Any, **kwargs: Any) -> SimpleNamespace:
        return outcome

    monkeypatch.setattr("openorc.services.task_merge_lifecycle.request_task_merge", fake_merge)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "approve_and_merge_pr",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    structured = result["structuredContent"]
    assert structured["kind"] == "blocked_uncertain"
    assert structured["task_block"]["reason"] == "external_operation_uncertain"
    # The known refusal survives the failed read on the MCP surface too,
    # explicitly unknown, with no merge-state support asserted.
    assert structured["merge_rejection"] == {
        "reason": "unknown",
        "merge_state_support": None,
    }
    _assert_tool_conforms(result, "approve_and_merge_pr")


def test_approve_and_merge_pr_projects_a_null_refusal_evidence(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proven pre-delivery failure or uncertain outcome carries no refusal
    evidence: the bounded refusal classification is present exactly when
    GitHub itself received and refused the merge (issue #617)."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.REVIEWING)
    gate = _pending_gate(workspace_id, task.id)
    retry_gate = _pending_gate(workspace_id, task.id)
    outcome = SimpleNamespace(
        kind=_enum("retry_gate_installed"),
        task=task,
        pull_request=None,
        retry_gate=retry_gate,
        task_block=None,
        merge_commit_sha=None,
        retry_attempt=None,
        merge_rejection=None,
    )

    def fake_merge(*args: Any, **kwargs: Any) -> SimpleNamespace:
        return outcome

    monkeypatch.setattr("openorc.services.task_merge_lifecycle.request_task_merge", fake_merge)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "approve_and_merge_pr",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    structured = result["structuredContent"]
    assert structured["kind"] == "retry_gate_installed"
    assert structured["merge_rejection"] is None
    _assert_tool_conforms(result, "approve_and_merge_pr")


def test_abort_task_projects_the_committed_block_and_dispatch_facts(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The interruption targets are derived by the service from durable
    admitted-operation evidence; an acknowledged Interrupt is never
    settlement."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.IMPLEMENTING)
    block = SimpleNamespace(id=uuid4(), reason=_enum("owner_action_required"), created_at=NOW)
    outcome = SimpleNamespace(
        kind=_enum("interrupted"),
        task=task,
        task_block=block,
        interrupt_outcomes=(
            SimpleNamespace(
                task_interrupt_intent_id=uuid4(),
                workflow_role=_enum("producer"),
                status=_enum("dispatched"),
                detail=None,
            ),
        ),
    )
    monkeypatch.setattr(
        "openorc.services.task_abort.abort_task_activity_for_owner",
        lambda *args, **kwargs: outcome,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "abort_task",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    structured = result["structuredContent"]
    assert structured["kind"] == "interrupted"
    assert structured["task_block"]["reason"] == "owner_action_required"
    assert structured["interrupt_outcomes"][0]["workflow_role"] == "producer"
    assert structured["interrupt_outcomes"][0]["status"] == "dispatched"
    _assert_tool_conforms(result, "abort_task")


def test_stale_and_foreign_subjects_project_to_actionable_tool_errors(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The typed application vocabulary is the actionable tool execution
    error: fail closed, hide missing/foreign subjects uniformly, and direct
    the client to canonical reads — never protocol-level failures."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id)

    def stale(*args: Any, **kwargs: Any) -> SimpleNamespace:
        raise ConflictError("the addressed task state token is stale; re-query get_task")

    def missing(*args: Any, **kwargs: Any) -> SimpleNamespace:
        raise NotFoundError("the requested task is not available in this workspace")

    monkeypatch.setattr("openorc.services.task_cancellation.cancel_task", stale)
    monkeypatch.setattr("openorc.services.task_reads.get_task_for_owner", missing)
    with client:
        stale_result = _result(
            _call_tool(
                client,
                token,
                "cancel_task",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "state_token": str(uuid4()),
                },
            )
        )
        missing_result = _result(
            _call_tool(
                client,
                token,
                "get_task",
                {"workspace_id": str(workspace_id), "task_id": str(task.id)},
            )
        )
    assert stale_result["isError"] is True
    assert "state token is stale" in stale_result["content"][0]["text"]
    assert "structuredContent" not in stale_result
    assert missing_result["isError"] is True
    assert "not available in this workspace" in missing_result["content"][0]["text"]


# --- the discussion admission seam ---------------------------------------------------


def _prepare_discussion_seam(
    monkeypatch: pytest.MonkeyPatch,
    task: Task,
    gate: OwnerGate,
) -> tuple[SimpleNamespace, UUID]:
    receipt_id = uuid4()
    prepared = SimpleNamespace(
        receipt=SimpleNamespace(id=receipt_id, status=_enum("claimed"), claimed_at=NOW),
        owner_gate=gate,
        reviewer_session=SimpleNamespace(id=uuid4()),
        task=task,
    )
    monkeypatch.setattr(
        "openorc.services.task_owner_reviewer_discussion.prepare_owner_reviewer_discussion",
        lambda *args, **kwargs: prepared,
    )
    return prepared, receipt_id


def _gate_arguments(task: Task, gate: OwnerGate) -> dict[str, Any]:
    return {
        "workspace_id": str(task.workspace_id),
        "task_id": str(task.id),
        "owner_gate_id": str(gate.id),
        "message": "Please re-check the merge base.",
    }


def test_send_discussion_message_accepted_for_delivery_returns_the_receipt(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """202-equivalent transport acceptance only: the prepared receipt's
    identity is returned for the separately-read durable lifecycle."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.WAITING_FOR_OWNER)
    gate = _pending_gate(workspace_id, task.id)
    prepared, receipt_id = _prepare_discussion_seam(monkeypatch, task, gate)
    submitter = _RecordingSubmitter(SubmissionOutcome.ACCEPTED_FOR_DELIVERY)
    with client:
        # The lifespan owns the serving process's submitter; the recorded
        # fake replaces it deterministically for this session.
        _patch_submitter(monkeypatch, client, submitter)
        result = _result(
            _call_tool(
                client, token, "send_owner_gate_discussion_message", _gate_arguments(task, gate)
            )
        )
    # The invocation composes the exact durable identities with the
    # Reviewer role and the already-prepared gate-bound receipt.
    assert len(submitter.invocations) == 1
    payload = submitter.invocations[0].payload
    assert payload.task.task_id == str(task.id)
    assert payload.task.role.value == "reviewer"
    assert payload.profile_id == str(PROFILE_ID)
    assert payload.owner_gate_id == str(gate.id)
    assert payload.receipt_id == str(receipt_id)
    assert payload.message == "Please re-check the merge base."
    structured = result["structuredContent"]
    assert structured["receipt_id"] == str(receipt_id)
    assert structured["reviewer_session_id"] == str(prepared.reviewer_session.id)
    assert structured["status"] == "claimed"
    _assert_tool_conforms(result, "send_owner_gate_discussion_message")


def test_send_discussion_message_known_refusal_releases_the_prepared_receipt(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A positively refused submission means no worker will ever run: the
    prepared receipt is released through the one-shot refusal transition and
    the response is the honest failure — never acceptance."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.WAITING_FOR_OWNER)
    gate = _pending_gate(workspace_id, task.id)
    _, receipt_id = _prepare_discussion_seam(monkeypatch, task, gate)
    released: list[UUID] = []
    monkeypatch.setattr(
        "openorc.services.task_owner_reviewer_discussion.release_prepared_discussion_receipt",
        lambda *args, **kwargs: released.append(kwargs["receipt_id"]),
    )
    with client:
        _patch_submitter(monkeypatch, client, _RecordingSubmitter(SubmissionOutcome.KNOWN_REFUSED))
        result = _result(
            _call_tool(
                client, token, "send_owner_gate_discussion_message", _gate_arguments(task, gate)
            )
        )
    assert released == [receipt_id]
    assert result["isError"] is True
    assert "refused before delivery" in result["content"][0]["text"]
    assert "structuredContent" not in result


def test_send_discussion_message_uncertainty_keeps_the_receipt_claimed(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An uncertain submission is neither acceptance nor proven non-delivery:
    the receipt stays conservatively claimed, OpenOrc never blindly
    re-submits, and the status projection remains the Owner-visible truth."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.WAITING_FOR_OWNER)
    gate = _pending_gate(workspace_id, task.id)
    _, receipt_id = _prepare_discussion_seam(monkeypatch, task, gate)
    released: list[UUID] = []
    monkeypatch.setattr(
        "openorc.services.task_owner_reviewer_discussion.release_prepared_discussion_receipt",
        lambda *args, **kwargs: released.append(kwargs["receipt_id"]),
    )
    with client:
        _patch_submitter(monkeypatch, client, _RecordingSubmitter(SubmissionOutcome.UNCERTAIN))
        result = _result(
            _call_tool(
                client, token, "send_owner_gate_discussion_message", _gate_arguments(task, gate)
            )
        )
    assert released == []  # never claimed released on uncertainty
    assert result["isError"] is True
    assert "unknown" in result["content"][0]["text"]


def test_get_owner_gate_discussion_status_projects_the_receipt_lifecycle(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task_id = uuid4()
    owner_gate_id = uuid4()
    receipt_id = uuid4()
    status = SimpleNamespace(
        receipt_id=receipt_id,
        status=TaskDetachedTurnReceiptStatus.ADMITTED,
        claimed_at=NOW,
        admission_attempted_at=NOW,
        admitted_at=NOW,
        settled_at=None,
        outcome_label=None,
    )
    calls: list[dict[str, Any]] = []

    def fake_status(*args: Any, **kwargs: Any) -> SimpleNamespace:
        calls.append(kwargs)
        return status

    monkeypatch.setattr(
        "openorc.services.task_owner_reviewer_discussion.get_owner_gate_discussion_status",
        fake_status,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_owner_gate_discussion_status",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task_id),
                    "owner_gate_id": str(owner_gate_id),
                },
            )
        )
    assert calls[0]["owner_gate_id"] == owner_gate_id
    assert calls[0]["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]
    assert structured["receipt_id"] == str(receipt_id)
    assert structured["status"] == "admitted"
    assert structured["admitted_at"] == NOW.isoformat()
    assert structured["settled_at"] is None
    assert structured["outcome_label"] is None
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "get_owner_gate_discussion_status")


def test_cancel_task_commits_terminalization_through_the_f10_finalization_seam(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared Cancel command resolves the exact current gate and commits
    its guarded terminalization with the F10 finalization seam composed from
    this serving process's submitter; the closed loops, the reconciled PR
    facts (nullable presentation fields honestly null) and the recorded
    PR-close obligation project verbatim."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(
        workspace_id,
        status=TaskStatus.CANCELLED,
        archived_at=NOW,
        terminalization_outcome=TaskStatus.CANCELLED,
        terminalization_origin=TaskTerminalizationOrigin.OWNER_CANCELLED,
        terminalization_established_at=NOW,
    )
    gate = _pending_gate(workspace_id, task.id)
    loop = ReviewLoop(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task.id,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=5,
        status=ReviewLoopStatus.CLOSED,
        closed_at=NOW,
        created_at=NOW,
    )
    pull_request = TaskPullRequest(
        id=uuid4(),
        workspace_id=workspace_id,
        task_id=task.id,
        repository_id=task.repository_id,
        github_pr_id=424242,
        github_pr_number=17,
        head_ref="openorc/task",
        base_ref="main",
        head_sha="def456",
        state=TaskPullRequestState.OPEN,
        merged_at=None,
        created_at=NOW,
        updated_at=NOW,
        # The presentation facts are honestly unobserved before reconciliation.
    )
    outcome = SimpleNamespace(
        kind=_enum("cancelled"),
        task=task,
        owner_gate=gate,
        closed_loops=(loop,),
        pull_request=pull_request,
        close_intent=SimpleNamespace(
            id=uuid4(),
            github_pr_id=424242,
            github_pr_number=17,
            status=_enum("recorded"),
        ),
    )
    captured: dict[str, Any] = {}

    def fake_cancel(*args: Any, **kwargs: Any) -> SimpleNamespace:
        captured.update(kwargs)
        return outcome

    monkeypatch.setattr("openorc.services.task_cancellation.cancel_task", fake_cancel)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "cancel_task",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    # The F10 terminal-finalization seam composes this serving process's
    # submitter, exactly like the REST router.
    assert isinstance(
        captured["terminal_finalization_submission"], F1TerminalFinalizationSubmission
    )
    assert captured["expected_state_token"] == task.state_token
    assert captured["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]
    assert structured["kind"] == "cancelled"
    assert structured["task"]["status"] == "cancelled"
    assert structured["task"]["archived_at"] == NOW.isoformat()
    assert structured["terminalization"]["outcome"] == "cancelled"
    assert structured["owner_gate"]["id"] == str(gate.id)
    assert structured["closed_loops"][0]["status"] == "closed"
    # The reconciled PR's nullable presentation facts stay honestly null.
    assert structured["pull_request"]["title"] is None
    assert structured["pull_request"]["draft"] is None
    assert structured["pull_request"]["id"] == 424242
    assert structured["close_intent"]["status"] == "recorded"
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "cancel_task")


def test_ignore_github_source_change_represents_the_re_approval_boundary(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Ignore command acknowledges the exact observed change and the
    interrupted PR-authorization approval boundary re-presents its existing
    gate in the same commit: no continuation is submitted — the re-presented
    gate is the committed handoff the Owner addresses next."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    _install_github_client_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.BLOCKED)
    gate = _pending_gate(workspace_id, task.id)
    block = SimpleNamespace(id=uuid4(), reason=_enum("github_source_changed"), created_at=NOW)
    presented = PrAuthorizationGateOpened(
        task=task,
        owner_gate=gate,
        canonical_branch="openorc/task-543",
        verified_head_sha="abc123",
    )
    outcome = SimpleNamespace(
        task=task,
        resolved_owner_gate=gate,
        resolved_task_block=block,
        boundary=_enum("pr_authorization"),
        acknowledged_fingerprint="a" * 64,
        presented=presented,
    )
    monkeypatch.setattr(
        "openorc.services.task_source_change_ignore.ignore_github_source_change",
        lambda *args, **kwargs: outcome,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "ignore_github_source_change",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "owner_gate_id": str(gate.id),
                    "state_token": str(task.state_token),
                },
            )
        )
    structured = result["structuredContent"]
    assert structured["boundary"] == "pr_authorization"
    assert structured["acknowledged_fingerprint"] == "a" * 64
    assert structured["task_block"]["reason"] == "github_source_changed"
    presented_wire = structured["presented"]
    assert presented_wire["owner_gate"]["id"] == str(gate.id)
    assert presented_wire["plan_revision_id"] is None
    assert presented_wire["canonical_branch"] == "openorc/task-543"
    assert presented_wire["verified_head_sha"] == "abc123"
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "ignore_github_source_change")


def test_abandon_task_projects_the_committed_terminalization_and_resolved_gate(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The controlled abandonment is one destructive one-shot command: the
    committed CANCELLED terminalization and the resolved gate are projected
    verbatim, and the tool schema conformance holds."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    task = _task(workspace_id, status=TaskStatus.BLOCKED)
    gate = _pending_gate(workspace_id, task.id)
    outcome = SimpleNamespace(
        kind=_enum("abandoned"),
        task=task,
        owner_gate=gate,
        closed_loops=(),
    )
    seen: dict[str, Any] = {}

    def _abandon(pool: Any, observer: Any, **kwargs: Any) -> Any:
        seen.update(kwargs, observer=observer, pool=pool)
        return outcome

    monkeypatch.setattr("openorc.services.task_owner_abandon.abandon_task", _abandon)
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "abandon_task",
                {
                    "workspace_id": str(workspace_id),
                    "task_id": str(task.id),
                    "state_token": str(task.state_token),
                    "acknowledge_uncertain_delivery": True,
                },
            )
        )
    structured = result["structuredContent"]
    assert structured["kind"] == "abandoned"
    assert structured["owner_gate"]["status"] == "pending"
    _assert_tool_conforms(result, "abandon_task")
    assert seen["acknowledge_uncertain_delivery"] is True
    assert seen["expected_state_token"] == task.state_token
