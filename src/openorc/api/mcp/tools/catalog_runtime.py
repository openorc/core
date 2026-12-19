"""The approved C3 tool catalog for the Core MCP server (issue #542).

The exact 4-tool AX catalog assigned to the Runtime configuration leaf,
expressed as native SDK ``Tool`` advertisements: every entry carries its
exact scoped identifier, a human-readable title, a self-contained
description (prerequisites and follow-ups named by exact registered tool
names), a typed ``inputSchema``/``outputSchema``, and explicit standard
annotations reflecting the tool's actual effects. No production
placeholders, no synthetic capabilities, and no general executor: the leaf
extends the composed catalog with this module without redefining the C2 one.

The input/output schemas are the contract the MCP layer validates and
projects against — the semantics stay the shared services'. Projections
mirror the established REST wire shapes (the safe configured-inventory read
model and the typed role-binding configuration record) without importing the
FastAPI DTOs. There is deliberately no provider/model catalog or search
schema: agents use known provider/model identifiers, never enumerate native
catalogs.
"""

from __future__ import annotations

from mcp_types import Tool

from openorc.api.mcp.tools.transport import (
    DATE_TIME_FIELD,
    INT_FIELD,
    TEXT_FIELD,
    UUID_FIELD,
    list_envelope,
    nullable_schema,
    object_schema,
    tool_annotations,
)

__all__ = ["RUNTIME_CATALOG_TOOLS"]

# --- shared record schemas ----------------------------------------------------

# The durable Connection read model: safe configured inventory only. The
# opaque ``auth_reference`` appears solely as the ``credential_configured``
# presence boolean — no credential value, reference text, or runtime-URL
# assertion is carried, and the exposed state is never runtime health,
# session readiness, or active-run state.
_CONNECTION_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": UUID_FIELD,
        "workspace_id": UUID_FIELD,
        "adapter_type": {
            "type": "string",
            "enum": ["cline"],
            "description": "the addressed agent-runtime adapter (v1: Cline only)",
        },
        "name": TEXT_FIELD,
        "repository_base": {
            "type": ["string", "null"],
            "description": "the runtime-side repository base, or null when unset",
        },
        "control_endpoint": {
            "type": ["string", "null"],
            "description": "the configured control endpoint, or null when unset",
        },
        "session_capacity": INT_FIELD,
        "enabled": {"type": "boolean"},
        "owner_editable": {"type": "boolean"},
        "retired": {"type": "boolean"},
        "credential_configured": {
            "type": "boolean",
            "description": "whether an OpenOrc-owned control credential reference "
            "exists — never a value or a health fact",
        },
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
    },
    "required": [
        "id",
        "workspace_id",
        "adapter_type",
        "name",
        "repository_base",
        "control_endpoint",
        "session_capacity",
        "enabled",
        "owner_editable",
        "retired",
        "credential_configured",
        "created_at",
        "updated_at",
    ],
}

# The adapter-specific runtime configuration shape, mirroring the
# adapter-owned authoritative schema: a complete nonblank Cline provider/model
# pair under the 'cline' key with an optional supported reasoning-effort level
# and no unknown fields. An unset (absent or null) reasoning effort
# canonicalizes to omission, so the output schema keeps it optional.
_CLINE_RUNTIME_CONFIG_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "provider": {
            "type": "string",
            "minLength": 1,
            "description": "the known Cline provider identifier (opaque, verbatim)",
        },
        "model": {
            "type": "string",
            "minLength": 1,
            "description": "the known Cline model identifier (opaque, verbatim)",
        },
        "reasoning_effort": {
            "type": ["string", "null"],
            "enum": ["none", "minimal", "low", "medium", "high", "xhigh", "max", None],
            "description": "the optional reasoning-effort preference; absent or "
            "null means no explicit override",
        },
    },
    "required": ["provider", "model"],
    "additionalProperties": False,
}

# ``runtime_config`` is null (the explicit unconfigured state — such a binding
# cannot construct a session) or the adapter-specific nested object.
_RUNTIME_CONFIG_SCHEMA: dict[str, object] = nullable_schema(
    object_schema(
        {"cline": _CLINE_RUNTIME_CONFIG_SCHEMA},
        ["cline"],
        additional_properties=True,
    )
)

_ROLE_BINDING_SCHEMA: dict[str, object] = {
    "type": "object",
    "properties": {
        "id": UUID_FIELD,
        "workspace_id": UUID_FIELD,
        "role": {"type": "string", "enum": ["producer", "reviewer"]},
        "connection_id": UUID_FIELD,
        "runtime_config": _RUNTIME_CONFIG_SCHEMA,
        "role_prompt_override": {
            "type": ["string", "null"],
            "description": "the Owner-authored role-prompt Markdown override, or "
            "null for the current shipped default",
        },
        "created_at": DATE_TIME_FIELD,
        "updated_at": DATE_TIME_FIELD,
    },
    "required": [
        "id",
        "workspace_id",
        "role",
        "connection_id",
        "runtime_config",
        "role_prompt_override",
        "created_at",
        "updated_at",
    ],
}

_ROLE_FIELD: dict[str, object] = {
    "type": "string",
    "enum": ["producer", "reviewer"],
    "description": "the addressed workflow role",
}


# --- the approved catalog (exact identifiers) ---------------------------------

RUNTIME_CATALOG_TOOLS: tuple[Tool, ...] = (
    Tool(
        name="list_connections",
        title="List Connections",
        description=(
            "List the configured Agent Runtime Connections of one Workspace "
            "(its ID from list_workspaces) — the complete collection of that "
            "Workspace only, never truncated and never aggregated across "
            "Workspaces. Each record is safe configured inventory: the "
            "permitted non-secret configuration fields, the Owner-controlled "
            "enabled switch and admission capacity, and the credential "
            "presence boolean only — never a credential, and never runtime "
            "health, session readiness, or active-run state. Inspect one "
            "record with get_connection."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD},
            ["workspace_id"],
            additional_properties=True,
        ),
        output_schema=list_envelope(_CONNECTION_SCHEMA),
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_connection",
        title="Get Connection",
        description=(
            "Inspect one exact Workspace Connection using its ID from "
            "list_connections: its safe configured-inventory state (the "
            "permitted configuration fields, admission capacity, enabled "
            "switch, credential presence, and the additive "
            "owner-editable/retired authority facts). This is a configured "
            "inventory read, never a live inference readiness probe — the "
            "configured state is never proven runtime health or session "
            "readiness. Use the record's id as a role-binding route with "
            "replace_role_binding."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD, "connection_id": UUID_FIELD},
            ["workspace_id", "connection_id"],
            additional_properties=True,
        ),
        output_schema=_CONNECTION_SCHEMA,
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="get_role_binding",
        title="Get Role Binding",
        description=(
            "Read one Workspace role's current typed runtime configuration "
            "for the exact Workspace (its ID from list_workspaces) and the "
            "producer or reviewer role: the routed Connection and the "
            "adapter-specific runtime_config and role-prompt override. Use "
            "list_connections or get_connection to inspect the routed "
            "Connection. This is recorded configuration, never a live "
            "runtime observation, and re-query it after replace_role_binding "
            "instead of assuming from the replacement result."
        ),
        input_schema=object_schema(
            {"workspace_id": UUID_FIELD, "role": _ROLE_FIELD},
            ["workspace_id", "role"],
            additional_properties=True,
        ),
        output_schema=_ROLE_BINDING_SCHEMA,
        annotations=tool_annotations(read_only=True),
    ),
    Tool(
        name="replace_role_binding",
        title="Replace Role Binding",
        description=(
            "Replace one role's complete typed runtime configuration for the "
            "exact Workspace and the producer or reviewer role: the routed "
            "connection_id (from list_connections), the adapter-specific "
            "runtime_config (explicit null is the unconfigured state), and "
            "the role-prompt override (explicit null resets to the shipped "
            "default). Read the current binding through get_role_binding "
            "first, and re-query it after the replacement. Every field is "
            "required — an omitted field is an invalid request, never a "
            "silent clear. Use known provider/model identifiers only; there "
            "is no provider or model catalog or search to enumerate. "
            "Deployment-operator routing restrictions apply unchanged: where "
            "role routing is restricted, only the bound Connection's runtime "
            "configuration and prompt override may be changed, and creating "
            "a binding or changing its routed Connection is refused. No "
            "Connection record, credential, or existing Task session is ever "
            "touched."
        ),
        input_schema=object_schema(
            {
                "workspace_id": UUID_FIELD,
                "role": _ROLE_FIELD,
                "connection_id": UUID_FIELD,
                "runtime_config": _RUNTIME_CONFIG_SCHEMA,
                "role_prompt_override": {
                    "type": ["string", "null"],
                    "description": "the desired verbatim role-prompt Markdown "
                    "override, or null to reset to the shipped default",
                },
            },
            [
                "workspace_id",
                "role",
                "connection_id",
                "runtime_config",
                "role_prompt_override",
            ],
            additional_properties=True,
        ),
        output_schema=_ROLE_BINDING_SCHEMA,
        annotations=tool_annotations(destructive=True, idempotent=True),
    ),
)

# The exact assigned catalog: exactly the 4 approved identifiers, no extras.
assert len(RUNTIME_CATALOG_TOOLS) == 4, "the approved C3 catalog is exactly 4 tools"
