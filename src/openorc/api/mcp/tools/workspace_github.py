"""The C2 Workspace & GitHub MCP tool transport (issue #541).

The MCP projection of the approved 20-tool catalog onto the existing
authenticated application services. This is a parallel thin transport: it
never calls REST over HTTP, never queries persistence directly, never
duplicates workflow/eligibility rules, and never adds authority — the
shared Workspace-scoped services keep every authorization, currentness and
trust-boundary decision (their uniform not-found vocabulary hides missing
and foreign subjects).

Composition and seams:

- The handlers registered on the SDK server (``tools/list`` and
  ``tools/call``) resolve the caller's Profile from the per-request verified
  admission only — the SDK hands the handler the Starlette request whose
  scope carries the authenticated identity projected by the MCP admission
  (issue #525). The Profile is never taken from tool arguments.
- Blocking persistence/service work runs off the event loop via
  ``asyncio.to_thread`` (the v1 persistence surface is synchronous).
- The transport maps the typed application-error vocabulary onto actionable
  tool execution errors (``isError`` results with a safe message); malformed
  tool requests (unknown tool, arguments outside the advertised input
  schema) are protocol-level errors. Unexpected internal failures keep the
  SDK's own protocol handling.
- ``request_github_refresh`` composes the process-owned F1 submission seam
  at call time from the serving application state, exactly like the REST
  router — never captured at factory time.
- Every ``list_*`` tool returns the owning service's complete deterministic
  collection (never truncated) in the legacy-compatible ``items`` envelope.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, cast
from uuid import UUID

from jsonschema import Draft202012Validator
from mcp.server.context import ServerRequestContext
from mcp.shared.exceptions import MCPError
from mcp_types import (
    INTERNAL_ERROR,
    INVALID_PARAMS,
    CallToolRequestParams,
    CallToolResult,
    ListToolsResult,
    PaginatedRequestParams,
    TextContent,
    Tool,
)
from starlette.requests import Request

from openorc.api.dependencies.github_user_flow import resolve_user_flow_composition
from openorc.api.mcp.tools.catalog import CATALOG_TOOLS
from openorc.config import Settings
from openorc.domain.github_installations import GitHubInstallation
from openorc.domain.github_user_authorization_flows import GitHubUserAuthorizationFlowPurpose
from openorc.domain.ownership import Project, Workspace
from openorc.persistence.pool import DatabasePool, get_database_pool
from openorc.services import (
    github_installation_claims,
    github_installations,
    github_refresh,
    github_user_authorization_flows,
    repository_onboarding,
    workspace_configuration,
)
from openorc.services.errors import ApplicationError, InvalidCommandError
from openorc.services.repository_onboarding import WorkspaceRepositoryStatus
from openorc.services.workspace_lifecycle import (
    create_workspace_for_profile,
    list_owned_workspaces,
)
from openorc.workers.github_operations import F1RefreshExecutionSubmission

__all__ = ["WorkspaceGitHubTools", "build_workspace_github_tools"]

# The MCP layer's own handler types (the exact SDK signatures the transport
# surface binds onto the server).
ListToolsHandler = Callable[
    [ServerRequestContext[Any, Any], PaginatedRequestParams | None],
    Awaitable[ListToolsResult],
]
CallToolHandler = Callable[
    [ServerRequestContext[Any, Any], CallToolRequestParams],
    Awaitable[CallToolResult],
]

# One tool execution's resolved composition context.
ToolHandler = Callable[["_CallContext", dict[str, object]], Awaitable[dict[str, object]]]


@dataclass(frozen=True, slots=True)
class _CallContext:
    """One tool call's resolved composition context.

    ``pool`` resolves through the module-level seam (deterministic tests
    inject the same controlled pool seam the REST tests use);
    ``request`` is the verified HTTP request whose serving-process state the
    refresh submission composes from, exactly like the REST router.
    """

    settings: Settings
    pool: DatabasePool
    profile_id: UUID
    request: Request


# --- argument parsing (service-shaped, fail closed) ----------------------------


def _uuid_argument(arguments: Mapping[str, object], name: str) -> UUID:
    value = arguments.get(name)
    if not isinstance(value, str):
        raise InvalidCommandError(f"{name} must be a UUID")
    try:
        return UUID(value)
    except ValueError as error:
        raise InvalidCommandError(f"{name} must be a UUID") from error


def _text_argument(arguments: Mapping[str, object], name: str) -> str:
    value = arguments.get(name)
    if not isinstance(value, str):
        raise InvalidCommandError(f"{name} must be a string")
    return value


def _int_argument(arguments: Mapping[str, object], name: str) -> int:
    value = arguments.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidCommandError(f"{name} must be an integer")
    return value


def _exact_usd_argument(arguments: Mapping[str, object], name: str) -> Decimal | None:
    """Parse one exact USD amount: explicit null, decimal text, or JSON number.

    Exactness is preserved by parsing the canonical decimal text (a JSON
    number converts through its text form, never binary float arithmetic);
    the positivity/finiteness rule stays the owning service's.
    """
    value = arguments.get(name)
    if value is None:
        return None
    if isinstance(value, bool):
        raise InvalidCommandError(f"{name} must be an exact decimal USD amount or null")
    if isinstance(value, (int, float)):
        value = str(value)
    if not isinstance(value, str):
        raise InvalidCommandError(f"{name} must be an exact decimal USD amount or null")
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise InvalidCommandError(f"{name} must be an exact decimal USD amount or null") from error


# --- projections (REST wire semantics without the FastAPI DTOs) ---------------


def _iso(value: datetime) -> str:
    return value.isoformat()


def _optional_iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def _optional_uuid(value: UUID | None) -> str | None:
    return None if value is None else str(value)


def _decimal_text(value: Decimal | None) -> str | None:
    """Canonical decimal text for an exact USD amount (never a binary float)."""
    return None if value is None else str(value)


def _workspace_projection(workspace: Workspace) -> dict[str, object]:
    """Map the domain Workspace onto the catalog's Workspace read shape."""
    return {
        "id": str(workspace.id),
        "owner_profile_id": str(workspace.owner_profile_id),
        "name": workspace.name,
        "created_at": _iso(workspace.created_at),
        "updated_at": _iso(workspace.updated_at),
        "review_iteration_limit": workspace.review_iteration_limit,
        "guidance": workspace.guidance,
        "default_task_budget_usd": _decimal_text(workspace.default_task_budget_usd),
    }


def _project_projection(project: Project) -> dict[str, object]:
    """Map the domain Project onto the catalog's Project read shape."""
    return {
        "id": str(project.id),
        "workspace_id": str(project.workspace_id),
        "name": project.name,
        "created_at": _iso(project.created_at),
        "updated_at": _iso(project.updated_at),
    }


def _installation_projection(installation: GitHubInstallation) -> dict[str, object]:
    """Map the installation record onto the catalog's read shape.

    The observed block is present only when trusted GitHub reconciliation
    has established the record; a claim record projects a null observed
    block, and no credential material or derived status exists anywhere.
    """
    account = installation.account
    return {
        "id": str(installation.id),
        "workspace_id": str(installation.workspace_id),
        "github_installation_id": installation.identity.github_installation_id,
        "observed": (
            None
            if account is None
            else {
                "github_account_id": account.github_account_id,
                "account_login": account.login,
                "account_type": account.type,
                "suspended_at": _optional_iso(installation.suspended_at),
            }
        ),
        "created_at": _iso(installation.created_at),
        "updated_at": _iso(installation.updated_at),
    }


def _repository_projection(status: WorkspaceRepositoryStatus) -> dict[str, object]:
    """Map one Repository mapping status onto the catalog's read shape.

    The claim/observation trust boundary is structural: a null observed
    block is the unverified claim state, and the route reference is a
    configuration fact that never implies access or permission.
    """
    repository = status.repository
    metadata = repository.metadata
    installation = status.installation
    return {
        "id": str(repository.id),
        "project_id": str(repository.project_id),
        "workspace_id": str(repository.workspace_id),
        "github_repository_id": repository.identity.github_repository_id,
        "observed": (
            None
            if metadata is None
            else {
                "owner_login": metadata.owner_login,
                "name": metadata.name,
                "html_url": metadata.html_url,
                "is_private": metadata.is_private,
                "default_branch": metadata.default_branch,
            }
        ),
        "installation_route": (
            None
            if installation is None
            else {
                "installation_id": str(installation.id),
                "github_installation_id": installation.identity.github_installation_id,
            }
        ),
        "created_at": _iso(repository.created_at),
        "updated_at": _iso(repository.updated_at),
    }


# --- tool handlers (one per catalog entry, delegating to shared services) -----


async def _list_workspaces(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    del arguments  # no parameters; identity comes from the verified session
    workspaces = await asyncio.to_thread(
        list_owned_workspaces, call.pool, profile_id=call.profile_id
    )
    # The complete authorized collection, verbatim: never truncated.
    return {"items": [_workspace_projection(workspace) for workspace in workspaces]}


async def _get_workspace(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    workspace = await asyncio.to_thread(
        workspace_configuration.get_workspace_configuration,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
    )
    return _workspace_projection(workspace)


async def _create_workspace(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    workspace = await asyncio.to_thread(
        create_workspace_for_profile,
        call.pool,
        profile_id=call.profile_id,
        name=_text_argument(arguments, "name"),
    )
    return _workspace_projection(workspace)


async def _set_workspace_guidance(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    result = await asyncio.to_thread(
        workspace_configuration.set_guidance,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        guidance=_text_argument(arguments, "guidance"),
    )
    return {"workspace_id": str(result.workspace_id), "changed": result.changed}


async def _set_workspace_review_iteration_limit(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    result = await asyncio.to_thread(
        workspace_configuration.set_review_iteration_limit,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        review_iteration_limit=_int_argument(arguments, "review_iteration_limit"),
    )
    return {
        "workspace_id": str(result.workspace_id),
        "changed": result.changed,
        "previous_review_iteration_limit": result.previous_review_iteration_limit,
        "new_review_iteration_limit": result.new_review_iteration_limit,
    }


async def _set_workspace_default_task_budget(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    result = await asyncio.to_thread(
        workspace_configuration.set_default_task_budget,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        default_task_budget_usd=_exact_usd_argument(arguments, "default_task_budget_usd"),
    )
    return {
        "workspace_id": str(result.workspace_id),
        "changed": result.changed,
        "previous_default_task_budget_usd": _decimal_text(result.previous_default_task_budget_usd),
        "new_default_task_budget_usd": _decimal_text(result.new_default_task_budget_usd),
    }


async def _list_projects(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    projects = await asyncio.to_thread(
        repository_onboarding.list_workspace_projects,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
    )
    # The complete authorized collection, verbatim: never truncated.
    return {"items": [_project_projection(project) for project in projects]}


async def _create_project(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    project = await asyncio.to_thread(
        repository_onboarding.create_workspace_project,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        name=_text_argument(arguments, "name"),
    )
    return _project_projection(project)


async def _list_repositories(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    statuses = await asyncio.to_thread(
        repository_onboarding.list_workspace_repositories,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
    )
    # The complete authorized collection, verbatim: never truncated.
    return {"items": [_repository_projection(status) for status in statuses]}


async def _get_repository(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    status = await asyncio.to_thread(
        repository_onboarding.read_workspace_repository,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        repository_id=_uuid_argument(arguments, "repository_id"),
    )
    return _repository_projection(status)


async def _claim_repository(call: _CallContext, arguments: dict[str, object]) -> dict[str, object]:
    repository = await asyncio.to_thread(
        repository_onboarding.claim_workspace_repository,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        project_id=_uuid_argument(arguments, "project_id"),
        github_repository_id=_int_argument(arguments, "github_repository_id"),
    )
    # The created record is claim state by construction: no observed block
    # and no configured route yet.
    return _repository_projection(
        WorkspaceRepositoryStatus(repository=repository, installation=None)
    )


async def _bind_repository_installation(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    workspace_id = _uuid_argument(arguments, "workspace_id")
    repository_id = _uuid_argument(arguments, "repository_id")
    await asyncio.to_thread(
        github_installations.bind_repository_installation,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_installation_id=_uuid_argument(arguments, "installation_id"),
    )
    # The response is the repository's current recorded status, composed
    # through the shared read service — never a handler-side reconstruction.
    status = await asyncio.to_thread(
        repository_onboarding.read_workspace_repository,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=workspace_id,
        repository_id=repository_id,
    )
    return _repository_projection(status)


async def _list_github_installations(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    installations = await asyncio.to_thread(
        github_installation_claims.list_workspace_installation_claims,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
    )
    # The complete authorized collection, verbatim: never truncated.
    return {"items": [_installation_projection(installation) for installation in installations]}


async def _get_github_installation(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    installation = await asyncio.to_thread(
        github_installation_claims.read_installation_claim,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        installation_id=_uuid_argument(arguments, "installation_id"),
    )
    return _installation_projection(installation)


async def _claim_github_installation(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    installation = await asyncio.to_thread(
        github_installation_claims.record_installation_claim,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        github_installation_id=_int_argument(arguments, "github_installation_id"),
    )
    return _installation_projection(installation)


async def _get_github_authorization_status(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    del arguments  # no parameters; identity comes from the verified session
    status = await asyncio.to_thread(
        github_user_authorization_flows.read_github_user_authorization_status,
        call.pool,
        profile_id=call.profile_id,
    )
    pending_flow = status.pending_flow
    return {
        "status": status.status,
        "github_user_id": status.github_user_id,
        "github_login": status.github_login,
        "authorized_at": _optional_iso(status.authorized_at),
        "refresh_expires_at": _optional_iso(status.refresh_expires_at),
        "pending_flow": (
            None
            if pending_flow is None
            else {
                "purpose": pending_flow.purpose.value,
                "started_at": _iso(pending_flow.started_at),
                "expires_at": _iso(pending_flow.expires_at),
            }
        ),
    }


async def _start_github_authorization(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    return await _start_github_user_flow(call, GitHubUserAuthorizationFlowPurpose.AUTHORIZE)


async def _start_github_reauthorization(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    return await _start_github_user_flow(call, GitHubUserAuthorizationFlowPurpose.REAUTHORIZE)


async def _start_github_user_flow(
    call: _CallContext, purpose: GitHubUserAuthorizationFlowPurpose
) -> dict[str, object]:
    """Start one pending authorization flow under the existing service contract.

    The user-flow composition (the deployment credentials' fail-closed
    boundary) is resolved per call, exactly like the REST router — it is
    never captured at factory time.
    """
    composition = await asyncio.to_thread(resolve_user_flow_composition, call.settings)
    start = await asyncio.to_thread(
        github_user_authorization_flows.start_github_user_authorization_flow,
        call.pool,
        profile_id=call.profile_id,
        purpose=purpose,
        user_flow_client_id=composition.user_flow_client_id,
    )
    return {
        "authorize_url": start.authorize_url,
        "purpose": start.purpose.value,
        "expires_at": _iso(start.expires_at),
    }


async def _request_github_refresh(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    """Request one refresh under the caller's explicit scope discriminator.

    The scope is exactly the declared one: 'workspace' alone, or
    'repository' with the addressed Repository's exact ID — the handler
    never widens a request, and the input schema additionally rejects any
    undeclared property so a misspelled identifier cannot silently fall
    back to the wider scope. The submission seam is the serving process's
    own operation submitter, composed from the application state at call
    time like the REST router.
    """
    scope = _text_argument(arguments, "scope")
    workspace_id = _uuid_argument(arguments, "workspace_id")

    def _request():
        submission = F1RefreshExecutionSubmission(call.request.app.state.operation_submitter)
        if scope == "workspace":
            return github_refresh.request_workspace_github_refresh_for_owner(
                call.pool,
                submission,
                profile_id=call.profile_id,
                workspace_id=workspace_id,
            )
        return github_refresh.request_repository_github_refresh_for_owner(
            call.pool,
            submission,
            profile_id=call.profile_id,
            workspace_id=workspace_id,
            repository_id=_uuid_argument(arguments, "repository_id"),
        )

    record = await asyncio.to_thread(_request)
    return {
        "refresh_id": str(record.id),
        "workspace_id": str(record.workspace_id),
        "repository_id": _optional_uuid(record.repository_id),
        "status": record.status.value,
    }


async def _get_github_refresh_status(
    call: _CallContext, arguments: dict[str, object]
) -> dict[str, object]:
    projection = await asyncio.to_thread(
        github_refresh.get_workspace_github_refresh_for_owner,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument(arguments, "workspace_id"),
        refresh_id=_uuid_argument(arguments, "refresh_id"),
    )
    summary = projection.summary
    return {
        "refresh_id": str(projection.id),
        "workspace_id": str(projection.workspace_id),
        "repository_id": _optional_uuid(projection.repository_id),
        "status": projection.status.value,
        "started_at": _optional_iso(projection.started_at),
        "completed_at": _optional_iso(projection.completed_at),
        "summary": (
            None
            if summary is None
            else {
                "repositories_checked": summary.repositories_checked,
                "issues_discovered": summary.issues_discovered,
                "issues_updated": summary.issues_updated,
                "issues_closed": summary.issues_closed,
                "pull_requests_checked": summary.pull_requests_checked,
            }
        ),
        "errors": [
            {
                "family": error.family,
                "code": error.code,
                "workspace_id": _optional_uuid(error.workspace_id),
                "repository_id": _optional_uuid(error.repository_id),
                "github_issue_id": error.github_issue_id,
                "delivery_guid": error.delivery_guid,
            }
            for error in projection.errors
        ],
    }


# --- the exact catalog dispatch table ------------------------------------------

_HANDLERS: dict[str, ToolHandler] = {
    "list_workspaces": _list_workspaces,
    "get_workspace": _get_workspace,
    "create_workspace": _create_workspace,
    "set_workspace_guidance": _set_workspace_guidance,
    "set_workspace_review_iteration_limit": _set_workspace_review_iteration_limit,
    "set_workspace_default_task_budget": _set_workspace_default_task_budget,
    "list_projects": _list_projects,
    "create_project": _create_project,
    "list_repositories": _list_repositories,
    "get_repository": _get_repository,
    "claim_repository": _claim_repository,
    "bind_repository_installation": _bind_repository_installation,
    "list_github_installations": _list_github_installations,
    "get_github_installation": _get_github_installation,
    "claim_github_installation": _claim_github_installation,
    "get_github_authorization_status": _get_github_authorization_status,
    "start_github_authorization": _start_github_authorization,
    "start_github_reauthorization": _start_github_reauthorization,
    "request_github_refresh": _request_github_refresh,
    "get_github_refresh_status": _get_github_refresh_status,
}

_CATALOG_BY_NAME: dict[str, Tool] = {tool.name: tool for tool in CATALOG_TOOLS}


# --- result construction -------------------------------------------------------


def _success_result(structured: dict[str, object]) -> CallToolResult:
    """One successful tool result: schema-conformant structured content plus
    the compatible text representation (the JSON form of the same value)."""
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(structured))],
        structured_content=structured,
        is_error=False,
    )


def _error_result(message: str) -> CallToolResult:
    """One actionable tool execution error.

    The typed application-error vocabulary's safe messages are projected
    into the result (never protocol-level), so the client can see and
    self-correct. No structured content is attached: an error result makes
    no schema conformance claim about the success shape.
    """
    return CallToolResult(
        content=[TextContent(type="text", text=message)],
        structured_content=None,
        is_error=True,
    )


def _validate_arguments(tool: Tool, arguments: Mapping[str, object]) -> dict[str, object]:
    """Reject arguments outside the tool's advertised input schema.

    A malformed tool request is a protocol-level error (the arguments do not
    conform to the schema the server itself advertises), distinct from an
    actionable tool execution error. The message carries no argument values.
    """
    errors = list(
        Draft202012Validator(tool.input_schema).iter_errors(cast("dict[str, Any]", dict(arguments)))
    )
    if errors:
        raise MCPError(
            code=INVALID_PARAMS,
            message=(
                f"the arguments for tool '{tool.name}' do not conform to the "
                "tool's advertised input schema"
            ),
        )
    return dict(arguments)


def _verified_request_and_profile(ctx: ServerRequestContext[Any, Any]) -> tuple[Request, UUID]:
    """Resolve the caller's verified request and Profile identity.

    The SDK hands the handler the Starlette request whose scope carries the
    authenticated identity projected by the MCP admission (issue #525): the
    Profile claim is transport invariant — admission established it before
    the request reached the server — and it is never taken from tool
    arguments. A missing transport attachment or an unparseable claim is a
    serving-process invariant failure, never a tool outcome.
    """
    request = ctx.request
    if not isinstance(request, Request):
        raise MCPError(
            code=INTERNAL_ERROR,
            message="the MCP transport did not attach the verified request",
        )
    user = request.scope.get("user")
    claims = getattr(getattr(user, "access_token", None), "claims", None) or {}
    raw = claims.get("profile_id")
    if raw is None:
        raise MCPError(
            code=INTERNAL_ERROR,
            message="the verified MCP session carries no Profile identity",
        )
    try:
        return request, UUID(str(raw))
    except ValueError as error:
        raise MCPError(
            code=INTERNAL_ERROR,
            message="the verified MCP session carries no usable Profile identity",
        ) from error


@dataclass(frozen=True, slots=True)
class WorkspaceGitHubTools:
    """The C2 leaf's registered MCP handlers.

    The transport surface binds both onto the SDK server at composition:
    ``on_list_tools`` advertises the exact approved catalog (the complete
    collection, no pagination), and ``on_call_tool`` dispatches executions
    through the service-delegating handlers above.
    """

    on_list_tools: ListToolsHandler
    on_call_tool: CallToolHandler


def build_workspace_github_tools(settings: Settings) -> WorkspaceGitHubTools:
    """Build the C2 leaf's SDK handlers for one serving-process composition.

    ``settings`` is deployment configuration (never caller-supplied
    material): the pool resolves through the module-level seam per call,
    and the user-flow composition for the browser-flow tools is resolved
    per call, exactly like the REST router.
    """

    async def on_list_tools(
        _ctx: ServerRequestContext[Any, Any],
        params: PaginatedRequestParams | None,
    ) -> ListToolsResult:
        # The catalog is the complete, fixed assignment: no pagination, so a
        # client-supplied cursor is an invalid request, and the response is
        # every approved tool exactly once.
        if params is not None and params.cursor is not None:
            raise MCPError(
                code=INVALID_PARAMS,
                message="the server's tool catalog is complete and does not paginate",
            )
        return ListToolsResult(tools=list(CATALOG_TOOLS))

    async def on_call_tool(
        ctx: ServerRequestContext[Any, Any],
        params: CallToolRequestParams,
    ) -> CallToolResult:
        tool = _CATALOG_BY_NAME.get(params.name)
        if tool is None:
            raise MCPError(
                code=INVALID_PARAMS,
                message="the requested tool is not available",
                data=params.name,
            )
        validated = _validate_arguments(tool, params.arguments or {})
        handler = _HANDLERS[params.name]
        request, profile_id = _verified_request_and_profile(ctx)
        call = _CallContext(
            settings=settings,
            pool=get_database_pool(settings),
            profile_id=profile_id,
            request=request,
        )
        try:
            structured = await handler(call, validated)
        except ApplicationError as error:
            # The typed application vocabulary is the actionable tool
            # execution error: fail closed, hide missing/foreign subjects
            # uniformly, and direct the client to canonical reads for
            # uncertain outcomes (the messages carry that guidance).
            return _error_result(str(error))
        return _success_result(structured)

    return WorkspaceGitHubTools(on_list_tools=on_list_tools, on_call_tool=on_call_tool)
