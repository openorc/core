"""Shared MCP tool-transport machinery for the Core AX leaves (issues #541/#542).

The tool-owning leaves project the same approved contract shape onto the SDK
server: native ``Tool`` advertisements built from the shared draft 2020-12
schema helpers, per-call verified identity resolution, argument validation
against the tool's advertised input schema, and the typed application-error
vocabulary projected onto actionable ``isError`` results. This module owns
none of the leaves' domain behavior: every semantic rule stays in the shared
application services, the caller's Profile is never taken from tool
arguments, and each leaf's database pool resolves through the leaf's own
module-level seam so deterministic tests inject the same controlled fakes the
REST tests use.

Blocking persistence/service work runs off the event loop (the leaves call
the v1 synchronous service surface through ``asyncio.to_thread``); malformed
tool requests (unknown tool, arguments outside the advertised input schema)
are protocol-level errors, while typed application errors are actionable tool
execution results.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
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
    ToolAnnotations,
)
from starlette.requests import Request

from openorc.config import Settings
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import ApplicationError, InvalidCommandError

__all__ = [
    "DATE_TIME_FIELD",
    "INT_FIELD",
    "TEXT_FIELD",
    "UUID_FIELD",
    "CallToolHandler",
    "ComposedTools",
    "ToolCallContext",
    "ToolHandler",
    "ToolLeaf",
    "compose_tool_leaves",
    "error_result",
    "int_argument",
    "iso",
    "leaf_call_handler",
    "list_envelope",
    "nullable_schema",
    "object_schema",
    "optional_iso",
    "optional_uuid",
    "success_result",
    "text_argument",
    "tool_annotations",
    "uuid_argument",
    "validate_arguments",
    "verified_request_and_profile",
]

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
ToolHandler = Callable[["ToolCallContext", dict[str, object]], Awaitable[dict[str, object]]]


@dataclass(frozen=True, slots=True)
class ToolCallContext:
    """One tool call's resolved composition context.

    ``pool`` resolves through the owning leaf's module-level seam
    (deterministic tests inject the same controlled pool seam the REST tests
    use); ``request`` is the verified HTTP request whose serving-process state
    a call-time composition resolves from, exactly like the REST routers.
    """

    settings: Settings
    pool: DatabasePool
    profile_id: UUID
    request: Request


@dataclass(frozen=True, slots=True)
class ToolLeaf:
    """One AX leaf's registered MCP contribution.

    ``catalog`` is the leaf's exact approved tool advertisement; the composed
    server advertises the union across the leaves and dispatches every
    ``tools/call`` to the leaf that owns the addressed tool name.
    """

    catalog: tuple[Tool, ...]
    on_call_tool: CallToolHandler


@dataclass(frozen=True, slots=True)
class ComposedTools:
    """The composed catalog handlers the SDK server registers."""

    on_list_tools: ListToolsHandler
    on_call_tool: CallToolHandler


# --- shared draft 2020-12 schema helpers ---------------------------------------


def object_schema(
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


def nullable_schema(schema: dict[str, object]) -> dict[str, object]:
    """One object-typed field that is also legitimately null (absent block)."""
    return {**schema, "type": ["object", "null"]}


def tool_annotations(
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


def list_envelope(item_schema: dict[str, object]) -> dict[str, object]:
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


# --- shared field schemas -------------------------------------------------------

UUID_FIELD = {"type": "string", "format": "uuid"}
INT_FIELD = {"type": "integer"}
TEXT_FIELD = {"type": "string"}
DATE_TIME_FIELD = {"type": "string", "format": "date-time"}


# --- shared argument parsing (service-shaped, fail closed) ----------------------


def uuid_argument(arguments: Mapping[str, object], name: str) -> UUID:
    value = arguments.get(name)
    if not isinstance(value, str):
        raise InvalidCommandError(f"{name} must be a UUID")
    try:
        return UUID(value)
    except ValueError as error:
        raise InvalidCommandError(f"{name} must be a UUID") from error


def text_argument(arguments: Mapping[str, object], name: str) -> str:
    value = arguments.get(name)
    if not isinstance(value, str):
        raise InvalidCommandError(f"{name} must be a string")
    return value


def int_argument(arguments: Mapping[str, object], name: str) -> int:
    value = arguments.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidCommandError(f"{name} must be an integer")
    return value


# --- shared projection helpers (REST wire semantics without the DTOs) -----------


def iso(value: datetime) -> str:
    return value.isoformat()


def optional_iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def optional_uuid(value: UUID | None) -> str | None:
    return None if value is None else str(value)


# --- result construction ---------------------------------------------------------


def success_result(structured: dict[str, object]) -> CallToolResult:
    """One successful tool result: schema-conformant structured content plus
    the compatible text representation (the JSON form of the same value)."""
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(structured))],
        structured_content=structured,
        is_error=False,
    )


def error_result(message: str) -> CallToolResult:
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


def validate_arguments(tool: Tool, arguments: Mapping[str, object]) -> dict[str, object]:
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


def verified_request_and_profile(ctx: ServerRequestContext[Any, Any]) -> tuple[Request, UUID]:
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


def leaf_call_handler(
    catalog: tuple[Tool, ...],
    handlers: Mapping[str, ToolHandler],
    settings: Settings,
    pool_provider: Callable[[Settings], DatabasePool],
) -> CallToolHandler:
    """Build one leaf's ``tools/call`` handler over its exact catalog.

    The dispatch table must cover exactly the leaf's advertised tools, and
    the pool resolves through the leaf's own module-level seam at call time
    (``pool_provider`` closes over the leaf module's import so deterministic
    tests keep patching the leaf's namespace).
    """

    catalog_by_name: dict[str, Tool] = {tool.name: tool for tool in catalog}
    assert set(catalog_by_name) == set(handlers), "every advertised tool owns exactly one handler"

    async def on_call_tool(
        ctx: ServerRequestContext[Any, Any],
        params: CallToolRequestParams,
    ) -> CallToolResult:
        tool = catalog_by_name.get(params.name)
        if tool is None:
            raise MCPError(
                code=INVALID_PARAMS,
                message="the requested tool is not available",
                data=params.name,
            )
        validated = validate_arguments(tool, params.arguments or {})
        handler = handlers[params.name]
        request, profile_id = verified_request_and_profile(ctx)
        call = ToolCallContext(
            settings=settings,
            pool=pool_provider(settings),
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
            return error_result(str(error))
        return success_result(structured)

    return on_call_tool


def compose_tool_leaves(leaves: Sequence[ToolLeaf]) -> ComposedTools:
    """Compose the AX leaves into the SDK server's two catalog handlers.

    ``tools/list`` advertises the exact union of the leaves' approved
    catalogs (every tool exactly once, no pagination — a client-supplied
    cursor is an invalid request), and ``tools/call`` routes each execution
    to the leaf that owns the addressed tool name, with one deterministic
    protocol error for a name no leaf advertises.
    """
    catalog = tuple(tool for leaf in leaves for tool in leaf.catalog)
    names = [tool.name for tool in catalog]
    assert len(names) == len(set(names)), "leaf catalogs must not share tool names"
    leaf_by_name: dict[str, ToolLeaf] = {
        tool.name: leaf for leaf in leaves for tool in leaf.catalog
    }

    async def on_list_tools(
        _ctx: ServerRequestContext[Any, Any],
        params: PaginatedRequestParams | None,
    ) -> ListToolsResult:
        if params is not None and params.cursor is not None:
            raise MCPError(
                code=INVALID_PARAMS,
                message="the server's tool catalog is complete and does not paginate",
            )
        return ListToolsResult(tools=list(catalog))

    async def on_call_tool(
        ctx: ServerRequestContext[Any, Any],
        params: CallToolRequestParams,
    ) -> CallToolResult:
        leaf = leaf_by_name.get(params.name)
        if leaf is None:
            raise MCPError(
                code=INVALID_PARAMS,
                message="the requested tool is not available",
                data=params.name,
            )
        return await leaf.on_call_tool(ctx, params)

    return ComposedTools(on_list_tools=on_list_tools, on_call_tool=on_call_tool)
