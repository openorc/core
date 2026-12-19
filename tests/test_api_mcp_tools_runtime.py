"""Deterministic tests for the C3 runtime-configuration MCP tool transport
(issue #542).

The tests drive the ACTUAL composed application (``create_app`` with the MCP
surface built from the qualified SDK) over real HTTP via the test client,
reusing the #525/#541 harness: the Supabase Auth verifier is bound to an
in-memory JWKS serving locally generated ES256 keys, the session-authority
lookup and Profile bootstrap are recorded fakes, and the C3 leaf's own
seams — the database pool and the delegated application services — are
recorded fakes at the transport's import boundary, so each test proves the
projection, the schema contract, and the error mapping without live
infrastructure.

Coverage is proportional to the leaf: the C3 catalog's discovery shapes
(inside the composed 24-tool catalog), the exact addressed-Workspace
delegation and safe-inventory projection of the Connection reads (credential
material structurally absent), the typed role-binding read and full-record
replacement (canonical runtime configuration, explicit-null resets, and the
deployment routing restriction forwarded at call time), the authority
boundaries (a same-route configuration replacement on a protected Connection
succeeds — Connection protection never prohibits role configuration — while
a restricted deployment refuses rerouting), and the seams: uniformly hidden
foreign subjects, schema-level protocol errors, and the protocol-error
versus actionable-tool-error distinction.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator
from mcp_types import (
    CLIENT_CAPABILITIES_META_KEY,
    INVALID_PARAMS,
    PROTOCOL_VERSION_META_KEY,
)

from openorc.adapters.cline.connection_endpoint import (
    CONNECTION_REPOSITORY_BASE_CONFIG_KEY,
)
from openorc.api.mcp.tools import runtime_configuration
from openorc.api.mcp.tools.catalog import CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_runtime import RUNTIME_CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_workflow import WORKFLOW_CATALOG_TOOLS
from openorc.domain.connections import (
    AdapterType,
    Connection,
    WorkflowRole,
    WorkflowRoleBinding,
)
from openorc.services.errors import AuthorizationError, ConflictError, NotFoundError
from openorc.services.role_binding_configuration import RoleBindingConfigurationUpdate
from tests.test_api_mcp import (
    MODERN_PROTOCOL_VERSION,
    RESOURCE,
    _client_token,
    _mcp_client,
)

PROFILE_ID = uuid4()
NOW = datetime(2026, 12, 19, tzinfo=UTC)
C3_TOOL_NAMES = [tool.name for tool in RUNTIME_CATALOG_TOOLS]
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
    tool = next(
        tool
        for tool in (*CATALOG_TOOLS, *RUNTIME_CATALOG_TOOLS, *WORKFLOW_CATALOG_TOOLS)
        if tool.name == tool_name
    )
    output_schema = tool.output_schema
    assert output_schema is not None
    Draft202012Validator(output_schema).validate(result["structuredContent"])


def _install_pool_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runtime_configuration, "get_database_pool", lambda settings: object())


# --- representative domain records ---------------------------------------------


def _connection(
    workspace_id: Any,
    *,
    owner_editable: bool = True,
    retired: bool = False,
    with_credential: bool = False,
) -> Connection:
    return Connection(
        id=uuid4(),
        workspace_id=workspace_id,
        adapter=AdapterType.CLINE,
        name="Build box",
        safe_config={CONNECTION_REPOSITORY_BASE_CONFIG_KEY: "/srv/workspaces/studio"},
        session_capacity=2,
        enabled=True,
        owner_editable=owner_editable,
        auth_reference=None if not with_credential else "vault://connections/reference",
        created_at=NOW,
        updated_at=NOW,
        retired=retired,
    )


_CONFIGURED_RUNTIME_CONFIG = {
    "cline": {"provider": "openrouter", "model": "anthropic/claude-sonnet-4.5"},
}


def _binding(
    workspace_id: Any,
    connection_id: Any,
    *,
    role: WorkflowRole = WorkflowRole.PRODUCER,
    runtime_config: Any = None,
    role_prompt_override: str | None = None,
) -> WorkflowRoleBinding:
    return WorkflowRoleBinding(
        id=uuid4(),
        workspace_id=workspace_id,
        role=role,
        connection_id=connection_id,
        runtime_config=runtime_config,
        role_prompt_override=role_prompt_override,
        created_at=NOW,
        updated_at=NOW,
    )


# --- catalog discovery ---------------------------------------------------------


def test_tools_list_advertises_the_c3_catalog_inside_the_composed_catalog(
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
    for name in C3_TOOL_NAMES:
        tool = by_name[name]
        assert tool["title"]
        assert tool["description"]
        assert tool["inputSchema"]["type"] == "object"
        assert tool["outputSchema"]["type"] == "object"
    # Truthful annotations: the reads are read-only; the full-record
    # replacement is a destructive same-value no-op (idempotent).
    assert all(by_name[name]["annotations"]["readOnlyHint"] is True for name in C3_TOOL_NAMES[:3])
    replacement = by_name["replace_role_binding"]["annotations"]
    assert replacement["readOnlyHint"] is False
    assert replacement["destructiveHint"] is True
    assert replacement["idempotentHint"] is True


# --- Connection reads -----------------------------------------------------------


def test_list_connections_requires_the_workspace_identifier(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing or misspelled Workspace identifier is a protocol error before
    any service effect — no default Workspace is ever inferred."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    called: list[int] = []

    def refuse(*args: Any, **kwargs: Any) -> list[Connection]:
        called.append(1)
        return []

    monkeypatch.setattr(
        "openorc.services.connection_configuration.list_workspace_connections", refuse
    )
    with client:
        missing = _call_tool(client, token, "list_connections", arguments={})
        misspelled = _call_tool(
            client,
            token,
            "list_connections",
            {"workspace_Id": str(uuid4())},
        )
    assert missing.json()["error"]["code"] == INVALID_PARAMS
    assert misspelled.json()["error"]["code"] == INVALID_PARAMS
    assert called == []


def test_list_connections_delegates_the_exact_workspace_and_projects_safe_inventory(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection = _connection(workspace_id, owner_editable=False, with_credential=True)
    calls: dict[str, Any] = {}

    def fake_list(*args: Any, **kwargs: Any) -> list[Connection]:
        calls.update(kwargs)
        return [connection]

    monkeypatch.setattr(
        "openorc.services.connection_configuration.list_workspace_connections", fake_list
    )
    with client:
        result = _result(
            _call_tool(client, token, "list_connections", {"workspace_id": str(workspace_id)})
        )
    # The exact addressed Workspace and the verified Profile — never an
    # inferred default Workspace and never an aggregation across Workspaces.
    assert calls["workspace_id"] == workspace_id
    assert calls["profile_id"] == PROFILE_ID
    structured = result["structuredContent"]
    assert structured == {
        "items": [
            {
                "id": str(connection.id),
                "workspace_id": str(workspace_id),
                "adapter_type": "cline",
                "name": "Build box",
                "repository_base": "/srv/workspaces/studio",
                "control_endpoint": None,
                "session_capacity": 2,
                "enabled": True,
                "owner_editable": False,
                "retired": False,
                "credential_configured": True,
                "created_at": NOW.isoformat(),
                "updated_at": NOW.isoformat(),
            }
        ]
    }
    # No credential material exists anywhere in the projection.
    assert "auth_reference" not in structured["items"][0]
    assert json.loads(result["content"][0]["text"]) == structured
    _assert_tool_conforms(result, "list_connections")


def test_get_connection_uniformly_hides_foreign_subjects(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def refuse(*args: Any, **kwargs: Any) -> Connection:
        raise NotFoundError("the requested connection is not available in this workspace")

    monkeypatch.setattr(
        "openorc.services.connection_configuration.get_workspace_connection", refuse
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_connection",
                {"workspace_id": str(uuid4()), "connection_id": str(uuid4())},
            )
        )
    assert result["isError"] is True
    assert "structuredContent" not in result
    assert result["content"][0]["text"] == (
        "the requested connection is not available in this workspace"
    )


# --- role-binding reads and the full-record replacement --------------------------


def test_get_role_binding_reads_the_typed_configuration(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection_id = uuid4()
    binding = _binding(
        workspace_id,
        connection_id,
        role=WorkflowRole.REVIEWER,
        runtime_config=_CONFIGURED_RUNTIME_CONFIG,
    )
    calls: dict[str, Any] = {}

    def fake_read(*args: Any, **kwargs: Any) -> WorkflowRoleBinding:
        calls.update(kwargs)
        return binding

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.get_role_binding_configuration",
        fake_read,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "get_role_binding",
                {"workspace_id": str(workspace_id), "role": "reviewer"},
            )
        )
    assert calls["workspace_id"] == workspace_id
    assert calls["role"] is WorkflowRole.REVIEWER
    assert calls["profile_id"] == PROFILE_ID
    assert result["structuredContent"] == {
        "id": str(binding.id),
        "workspace_id": str(workspace_id),
        "role": "reviewer",
        "connection_id": str(connection_id),
        "runtime_config": _CONFIGURED_RUNTIME_CONFIG,
        "role_prompt_override": None,
        "created_at": NOW.isoformat(),
        "updated_at": NOW.isoformat(),
    }
    _assert_tool_conforms(result, "get_role_binding")


def test_replace_role_binding_replaces_the_full_record(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE, subject=PROFILE_ID)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection_id = uuid4()
    updated = _binding(
        workspace_id,
        connection_id,
        runtime_config=_CONFIGURED_RUNTIME_CONFIG,
        role_prompt_override="Review the diff against the plan.",
    )
    calls: dict[str, Any] = {}

    def fake_replace(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        calls.update(kwargs)
        return RoleBindingConfigurationUpdate(binding=updated, changed=True)

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        fake_replace,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(workspace_id),
                    "role": "producer",
                    "connection_id": str(connection_id),
                    "runtime_config": _CONFIGURED_RUNTIME_CONFIG,
                    "role_prompt_override": "Review the diff against the plan.",
                },
            )
        )
    # The full desired record and the deployment's routing restriction
    # (unrestricted on this deployment) reach the shared service exactly.
    assert calls["workspace_id"] == workspace_id
    assert calls["role"] is WorkflowRole.PRODUCER
    assert calls["connection_id"] == connection_id
    assert calls["runtime_config"] == _CONFIGURED_RUNTIME_CONFIG
    assert calls["role_prompt_override"] == "Review the diff against the plan."
    assert calls["routing_restricted"] is False
    assert calls["profile_id"] == PROFILE_ID
    assert result["structuredContent"]["connection_id"] == str(connection_id)
    assert result["structuredContent"]["runtime_config"] == _CONFIGURED_RUNTIME_CONFIG
    assert result["isError"] is False
    _assert_tool_conforms(result, "replace_role_binding")


def test_an_explicit_null_reasoning_effort_delegates_and_canonicalizes_to_omission(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The authoritative adapter schema accepts omission and an explicit null
    reasoning effort identically: the transport delegates the declared value
    verbatim and the service's canonical form (the returned configuration)
    carries the omission."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection_id = uuid4()
    canonical_binding = _binding(
        workspace_id, connection_id, runtime_config=_CONFIGURED_RUNTIME_CONFIG
    )
    calls: dict[str, Any] = {}

    def fake_replace(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        calls.update(kwargs)
        return RoleBindingConfigurationUpdate(binding=canonical_binding, changed=True)

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        fake_replace,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(workspace_id),
                    "role": "producer",
                    "connection_id": str(connection_id),
                    "runtime_config": {
                        "cline": {
                            "provider": "openrouter",
                            "model": "anthropic/claude-sonnet-4.5",
                            "reasoning_effort": None,
                        }
                    },
                    "role_prompt_override": None,
                },
            )
        )
    # The declared value (explicit null) reaches the shared service verbatim;
    # canonicalization is the service's single boundary.
    assert calls["runtime_config"] == {
        "cline": {
            "provider": "openrouter",
            "model": "anthropic/claude-sonnet-4.5",
            "reasoning_effort": None,
        }
    }
    # The returned configuration is the canonical form: the unset effort is
    # omitted, never serialized as null.
    assert result["structuredContent"]["runtime_config"] == _CONFIGURED_RUNTIME_CONFIG
    assert result["isError"] is False
    _assert_tool_conforms(result, "replace_role_binding")


def test_replace_role_binding_carries_the_explicit_null_resets(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection_id = uuid4()
    binding = _binding(workspace_id, connection_id)
    calls: dict[str, Any] = {}

    def fake_replace(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        calls.update(kwargs)
        return RoleBindingConfigurationUpdate(binding=binding, changed=True)

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        fake_replace,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(workspace_id),
                    "role": "reviewer",
                    "connection_id": str(connection_id),
                    "runtime_config": None,
                    "role_prompt_override": None,
                },
            )
        )
    # Explicit nulls are the only reset values and reach the service verbatim.
    assert calls["runtime_config"] is None
    assert calls["role_prompt_override"] is None
    assert result["structuredContent"]["runtime_config"] is None
    _assert_tool_conforms(result, "replace_role_binding")


# --- authority boundaries and error seams ---------------------------------------


def test_protected_connections_keep_their_owner_role_configuration(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Connection protection guards Connection-record mutations, never role
    configuration: the transport delegates the same-route replacement for a
    binding routed to an operator-protected Connection without adding any
    refusal of its own."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    protected_connection = _connection(workspace_id, owner_editable=False)
    updated = _binding(workspace_id, protected_connection.id)
    calls: dict[str, Any] = {}

    def fake_replace(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        calls.update(kwargs)
        return RoleBindingConfigurationUpdate(binding=updated, changed=True)

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        fake_replace,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(workspace_id),
                    "role": "producer",
                    "connection_id": str(protected_connection.id),
                    "runtime_config": _CONFIGURED_RUNTIME_CONFIG,
                    "role_prompt_override": None,
                },
            )
        )
    assert calls["connection_id"] == protected_connection.id
    assert result["isError"] is False
    assert result["structuredContent"]["connection_id"] == str(protected_connection.id)
    _assert_tool_conforms(result, "replace_role_binding")


def test_the_restricted_deployment_refuses_rerouting(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a deployment that restricts role routing to the operator's trusted
    provisioning, the setting is forwarded at call time and the service's
    typed refusal is the actionable tool error."""
    client, key, _, _ = _mcp_client(
        settings_factory,
        monkeypatch,
        restrict_owner_role_rerouting=True,
    )
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    workspace_id = uuid4()
    connection_id = uuid4()
    calls: dict[str, Any] = {}

    def fake_replace(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        calls.update(kwargs)
        raise AuthorizationError(
            "role routing on this deployment is managed by the deployment "
            "operator's trusted provisioning; only the bound connection's "
            "runtime configuration and role prompt override may be changed"
        )

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        fake_replace,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(workspace_id),
                    "role": "producer",
                    "connection_id": str(connection_id),
                    "runtime_config": _CONFIGURED_RUNTIME_CONFIG,
                    "role_prompt_override": None,
                },
            )
        )
    assert calls["routing_restricted"] is True
    assert result["isError"] is True
    assert "managed by the deployment operator" in result["content"][0]["text"]


def test_replace_role_binding_hides_a_foreign_connection(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def refuse(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        raise NotFoundError("the requested connection is not available in this workspace")

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        refuse,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(uuid4()),
                    "role": "producer",
                    "connection_id": str(uuid4()),
                    "runtime_config": _CONFIGURED_RUNTIME_CONFIG,
                    "role_prompt_override": None,
                },
            )
        )
    assert result["isError"] is True
    assert result["content"][0]["text"] == (
        "the requested connection is not available in this workspace"
    )


def test_a_retired_route_target_is_a_typed_conflict(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)

    def refuse(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        raise ConflictError(
            "the connection is permanently retired and cannot be assigned to a new role route"
        )

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        refuse,
    )
    with client:
        result = _result(
            _call_tool(
                client,
                token,
                "replace_role_binding",
                {
                    "workspace_id": str(uuid4()),
                    "role": "reviewer",
                    "connection_id": str(uuid4()),
                    "runtime_config": None,
                    "role_prompt_override": None,
                },
            )
        )
    assert result["isError"] is True
    assert "permanently retired" in result["content"][0]["text"]


def test_malformed_requests_never_reach_the_service(
    settings_factory: Callable[..., Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Schema violations are protocol errors: an unknown role, an omitted
    full-record field, and an undeclared runtime-config key are rejected
    before any service effect (no silent clears, no widening)."""
    client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
    token = _client_token(key, aud=RESOURCE)
    _install_pool_seam(monkeypatch)
    called: list[int] = []

    def refuse(*args: Any, **kwargs: Any) -> RoleBindingConfigurationUpdate:
        called.append(1)
        raise AssertionError("the service must not be reached")

    monkeypatch.setattr(
        "openorc.services.role_binding_configuration.set_role_binding_configuration",
        refuse,
    )
    with client:
        unknown_role = _call_tool(
            client,
            token,
            "replace_role_binding",
            {
                "workspace_id": str(uuid4()),
                "role": "owner",
                "connection_id": str(uuid4()),
                "runtime_config": None,
                "role_prompt_override": None,
            },
        )
        omitted_field = _call_tool(
            client,
            token,
            "replace_role_binding",
            {
                "workspace_id": str(uuid4()),
                "role": "producer",
                "connection_id": str(uuid4()),
                "runtime_config": None,
            },
        )
        undeclared_config_key = _call_tool(
            client,
            token,
            "replace_role_binding",
            {
                "workspace_id": str(uuid4()),
                "role": "producer",
                "connection_id": str(uuid4()),
                "runtime_config": {
                    "cline": {
                        "provider": "openrouter",
                        "model": "anthropic/claude-sonnet-4.5",
                        "temperature": 0.7,
                    }
                },
                "role_prompt_override": None,
            },
        )
        # An undeclared root argument (e.g. a client-invented dry_run) is an
        # invalid request: it can never be silently ignored while the actual
        # mutation proceeds.
        undeclared_argument = _call_tool(
            client,
            token,
            "replace_role_binding",
            {
                "workspace_id": str(uuid4()),
                "role": "producer",
                "connection_id": str(uuid4()),
                "runtime_config": None,
                "role_prompt_override": None,
                "dry_run": True,
            },
        )
        undeclared_read_argument = _call_tool(
            client,
            token,
            "list_connections",
            {"workspace_id": str(uuid4()), "verbose": True},
        )

    assert unknown_role.json()["error"]["code"] == INVALID_PARAMS
    assert omitted_field.json()["error"]["code"] == INVALID_PARAMS
    assert undeclared_config_key.json()["error"]["code"] == INVALID_PARAMS
    assert undeclared_argument.json()["error"]["code"] == INVALID_PARAMS
    assert undeclared_read_argument.json()["error"]["code"] == INVALID_PARAMS
    assert called == []
