"""The C3 Runtime configuration MCP tool transport (issue #542).

The MCP projection of the approved 4-tool catalog onto the existing
authenticated application services — the Workspace Connection administration
service (issue #371) and the role-binding configuration service (issue
#162). This is a parallel thin transport: it never calls REST over HTTP,
never queries persistence directly, never duplicates workflow/eligibility or
configuration rules, and never adds authority — the shared Workspace-scoped
services keep every authorization, currentness and trust-boundary decision
(their uniform not-found vocabulary hides missing and foreign subjects).

Authority boundaries preserved verbatim from the shared services:

- Connection-record configuration authority and role-binding configuration
  authority are separate. The service deliberately permits an Owner to
  update a role binding's ``runtime_config`` and ``role_prompt_override``
  while it is routed to an operator-protected Connection (protection guards
  Connection-record mutations only); this transport adds no refusal of its
  own and never refuses a same-route configuration replacement on a
  protected Connection.
- Deployment-operator routing restrictions apply unchanged: the
  ``restrict_owner_role_rerouting`` setting is resolved at call time from
  the serving process's ``Settings`` (exactly like the REST router) and
  forwarded to the service, which serializes the restricted-route check
  with the write under the row locks.

The handlers resolve the caller's Profile from the per-request verified
admission only, run blocking service work off the event loop via
``asyncio.to_thread``, and project the REST wire semantics without importing
the FastAPI DTOs. No credential material exists anywhere in the projection:
the Connection's opaque ``auth_reference`` appears solely as the
``credential_configured`` presence boolean.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from openorc.adapters.cline.connection_endpoint import (
    CONNECTION_CONTROL_ENDPOINT_CONFIG_KEY,
    CONNECTION_REPOSITORY_BASE_CONFIG_KEY,
)
from openorc.api.mcp.tools.catalog_runtime import RUNTIME_CATALOG_TOOLS
from openorc.api.mcp.tools.transport import (
    ToolHandler,
    ToolLeaf,
    iso,
    leaf_call_handler,
    uuid_argument,
)
from openorc.config import Settings
from openorc.domain.connections import Connection, WorkflowRole, WorkflowRoleBinding
from openorc.persistence.pool import DatabasePool, get_database_pool
from openorc.services import connection_configuration, role_binding_configuration
from openorc.services.errors import InvalidCommandError

__all__ = ["build_runtime_configuration_tools"]


def _pool(settings: Settings) -> DatabasePool:
    """The leaf's own pool seam (deterministic tests patch this module)."""
    return get_database_pool(settings)


# --- argument shaping (schema-validated, fail closed) ---------------------------

_ROLES: dict[str, WorkflowRole] = {
    "producer": WorkflowRole.PRODUCER,
    "reviewer": WorkflowRole.REVIEWER,
}


def _role_argument(arguments: dict[str, object]) -> WorkflowRole:
    value = arguments.get("role")
    role = _ROLES.get(value) if isinstance(value, str) else None
    if role is None:
        raise InvalidCommandError("role must be the producer or reviewer role")
    return role


def _runtime_config_argument(arguments: dict[str, object]) -> object:
    """The raw runtime configuration value, passed through for canonicalization.

    The advertised input schema already restricts the shape (the nested
    adapter object or explicit null); the shared service remains the sole
    authoritative validator and canonicalizes the mapping through the
    addressed Connection's adapter-specific contract.
    """
    value = arguments.get("runtime_config")
    if value is not None and not isinstance(value, dict):
        raise InvalidCommandError(
            "runtime_config must be null (unconfigured) or the adapter-specific "
            "nested configuration object"
        )
    return value


def _role_prompt_override_argument(arguments: dict[str, object]) -> str | None:
    value = arguments.get("role_prompt_override")
    if value is not None and not isinstance(value, str):
        raise InvalidCommandError("the role-prompt override must be a string or null")
    return value


# --- projections (REST wire semantics without the FastAPI DTOs) ---------------


def _permitted_value(safe_config: Mapping[str, object], key: str) -> str | None:
    """Project one permitted safe-config value.

    The service boundary has validated every returned value against the
    established contracts (the read-boundary rule), so the permitted fields
    are mapped directly and unknown persisted keys are never projected.
    """
    value = safe_config.get(key)
    return value if isinstance(value, str) else None


def _connection_projection(connection: Connection) -> dict[str, object]:
    """Map the domain Connection onto the catalog's safe inventory shape.

    The opaque ``auth_reference`` appears only as the presence boolean; no
    credential value, reference text, or runtime-URL assertion is ever
    carried, and the exposed state is configured inventory — never runtime
    health, session readiness, or active-run state.
    """
    return {
        "id": str(connection.id),
        "workspace_id": str(connection.workspace_id),
        "adapter_type": connection.adapter.value,
        "name": connection.name,
        "repository_base": _permitted_value(
            connection.safe_config, CONNECTION_REPOSITORY_BASE_CONFIG_KEY
        ),
        "control_endpoint": _permitted_value(
            connection.safe_config, CONNECTION_CONTROL_ENDPOINT_CONFIG_KEY
        ),
        "session_capacity": connection.session_capacity,
        "enabled": connection.enabled,
        "owner_editable": connection.owner_editable,
        "retired": connection.retired,
        "credential_configured": connection.auth_reference is not None,
        "created_at": iso(connection.created_at),
        "updated_at": iso(connection.updated_at),
    }


def _binding_projection(binding: WorkflowRoleBinding) -> dict[str, object]:
    """Map the domain binding onto the catalog's typed configuration shape.

    The stored ``runtime_config`` is the service's canonical form (an unset
    reasoning effort is already omitted), projected verbatim.
    """
    return {
        "id": str(binding.id),
        "workspace_id": str(binding.workspace_id),
        "role": binding.role.value,
        "connection_id": str(binding.connection_id),
        "runtime_config": (
            None if binding.runtime_config is None else dict(binding.runtime_config)
        ),
        "role_prompt_override": binding.role_prompt_override,
        "created_at": iso(binding.created_at),
        "updated_at": iso(binding.updated_at),
    }


# --- tool handlers (one per catalog entry, delegating to shared services) -----


def _uuid_argument_value(arguments: dict[str, object], name: str) -> UUID:
    return uuid_argument(arguments, name)


async def _list_connections(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    connections = await asyncio.to_thread(
        connection_configuration.list_workspace_connections,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument_value(arguments, "workspace_id"),
    )
    # The complete authorized collection of the addressed Workspace,
    # verbatim: never truncated, never aggregated across Workspaces.
    return {"items": [_connection_projection(connection) for connection in connections]}


async def _get_connection(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    connection = await asyncio.to_thread(
        connection_configuration.get_workspace_connection,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument_value(arguments, "workspace_id"),
        connection_id=_uuid_argument_value(arguments, "connection_id"),
    )
    return _connection_projection(connection)


async def _get_role_binding(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    binding = await asyncio.to_thread(
        role_binding_configuration.get_role_binding_configuration,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument_value(arguments, "workspace_id"),
        role=_role_argument(arguments),
    )
    return _binding_projection(binding)


async def _replace_role_binding(call: Any, arguments: dict[str, object]) -> dict[str, object]:
    result = await asyncio.to_thread(
        role_binding_configuration.set_role_binding_configuration,
        call.pool,
        profile_id=call.profile_id,
        workspace_id=_uuid_argument_value(arguments, "workspace_id"),
        role=_role_argument(arguments),
        connection_id=_uuid_argument_value(arguments, "connection_id"),
        runtime_config=_runtime_config_argument(arguments),
        role_prompt_override=_role_prompt_override_argument(arguments),
        # The deployment's routing restriction is serving-process
        # configuration (never caller-supplied material), resolved at call
        # time exactly like the REST router.
        routing_restricted=call.settings.restrict_owner_role_rerouting,
    )
    return _binding_projection(result.binding)


# --- the exact catalog dispatch table ------------------------------------------

_HANDLERS: dict[str, ToolHandler] = {
    "list_connections": _list_connections,
    "get_connection": _get_connection,
    "get_role_binding": _get_role_binding,
    "replace_role_binding": _replace_role_binding,
}


def build_runtime_configuration_tools(settings: Settings) -> ToolLeaf:
    """Build the C3 leaf's contribution for one serving-process composition.

    ``settings`` is deployment configuration (never caller-supplied
    material); the pool resolves through the leaf's module-level seam per
    call.
    """
    return ToolLeaf(
        catalog=RUNTIME_CATALOG_TOOLS,
        on_call_tool=leaf_call_handler(RUNTIME_CATALOG_TOOLS, _HANDLERS, settings, _pool),
    )
