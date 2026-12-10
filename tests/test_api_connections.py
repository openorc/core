"""Tests for the Workspace Connection administration transport (issue #371).

Route-level coverage of the HTTP mapping: transport thinness — the routes
delegate every decision to the patched application-service boundaries with
the exact command values (full-record replacement with explicit null resets
included) — the safe read model that structurally cannot carry credential
material (no ``auth_reference``, no credential value, only the presence
boolean), the uniform 401/404 isolation outcomes, the application-level
application-error mapping, and wire-shape rejections that never reach the
services. The established credential-failure matrices stay in the issue #55
service tests and the authenticated-Profile failure matrices in the
role-binding transport tests; a representative uniform 401 is re-proven
here.
"""

from __future__ import annotations

import urllib.parse
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.routers import connections as connections_router
from openorc.domain.connections import AdapterType, Connection
from openorc.domain.ownership import Profile
from openorc.services import connection_configuration, connection_credentials
from openorc.services.connection_authority import OWNER_CONFIGURATION_AUTHORITY
from openorc.services.errors import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    InvalidCommandError,
    NotFoundError,
)

_OBSERVED = datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC)

_CREDENTIAL = "s3cr3t-credential-value"


def _connection(
    workspace_id: Any = None,
    *,
    name: str = "primary cline hub",
    repository_base: str | None = "/srv/openorc",
    control_endpoint: str | None = "ws://127.0.0.1:25463/hub",
    session_capacity: int = 2,
    enabled: bool = True,
    owner_editable: bool = True,
    auth_reference: str | None = None,
    retired: bool = False,
) -> Connection:
    safe_config: dict[str, object] = {}
    if repository_base is not None:
        safe_config["repository_base"] = repository_base
    if control_endpoint is not None:
        safe_config["control_endpoint"] = control_endpoint
    return Connection(
        id=uuid.uuid4(),
        workspace_id=workspace_id or uuid.uuid4(),
        adapter=AdapterType.CLINE,
        name=name,
        safe_config=safe_config,
        session_capacity=session_capacity,
        enabled=enabled,
        owner_editable=owner_editable,
        auth_reference=auth_reference,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        retired=retired,
    )


class _ServiceSeam:
    """The patched service boundaries: recorded commands and scripted outcomes."""

    def __init__(self) -> None:
        self.lists: list[dict[str, Any]] = []
        self.creates: list[dict[str, Any]] = []
        self.reads: list[dict[str, Any]] = []
        self.replaces: list[dict[str, Any]] = []
        self.configures: list[dict[str, Any]] = []
        self.rotates: list[dict[str, Any]] = []
        self.pool_acquisitions = 0


@pytest.fixture
def service_seam(monkeypatch: pytest.MonkeyPatch):
    def _make(
        *,
        list_result: Any = None,
        list_error: Exception | None = None,
        create_result: Any = None,
        create_error: Exception | None = None,
        read_result: Any = None,
        read_error: Exception | None = None,
        replace_result: Any = None,
        replace_error: Exception | None = None,
        credential_result: Any = None,
        credential_error: Exception | None = None,
    ) -> _ServiceSeam:
        seam = _ServiceSeam()

        def _fake_get_database_pool(settings: Any) -> object:
            seam.pool_acquisitions += 1
            return object()

        def _list(pool: Any, *, profile_id: Any, workspace_id: Any) -> Any:
            seam.lists.append({"profile_id": profile_id, "workspace_id": workspace_id})
            if list_error is not None:
                raise list_error
            return [] if list_result is None else list_result

        def _create(pool: Any, **command: Any) -> Any:
            seam.creates.append(command)
            if create_error is not None:
                raise create_error
            assert create_result is not None
            return create_result

        def _read(pool: Any, **command: Any) -> Any:
            seam.reads.append(command)
            if read_error is not None:
                raise read_error
            assert read_result is not None
            return read_result

        def _replace(pool: Any, **command: Any) -> Any:
            seam.replaces.append(command)
            if replace_error is not None:
                raise replace_error
            assert replace_result is not None
            return replace_result

        def _configure(pool: Any, **command: Any) -> Any:
            seam.configures.append(command)
            if credential_error is not None:
                raise credential_error
            assert credential_result is not None
            return credential_result

        def _rotate(pool: Any, **command: Any) -> Any:
            seam.rotates.append(command)
            if credential_error is not None:
                raise credential_error
            assert credential_result is not None
            return credential_result

        monkeypatch.setattr(connections_router, "get_database_pool", _fake_get_database_pool)
        monkeypatch.setattr(connection_configuration, "list_workspace_connections", _list)
        monkeypatch.setattr(connection_configuration, "create_workspace_connection", _create)
        monkeypatch.setattr(connection_configuration, "get_workspace_connection", _read)
        monkeypatch.setattr(connection_configuration, "replace_workspace_connection", _replace)
        monkeypatch.setattr(connection_credentials, "configure_connection_credential", _configure)
        monkeypatch.setattr(connection_credentials, "rotate_connection_credential", _rotate)
        return seam

    return _make


@pytest.fixture
def owner_profile() -> Profile:
    return Profile(id=uuid.uuid4(), created_at=_OBSERVED)


def _client(settings: Any, owner_profile: Profile) -> TestClient:
    app = create_app(settings)
    app.dependency_overrides[authentication_dependency.authenticated_profile] = lambda: (
        owner_profile
    )
    return TestClient(app)


def test_list_delegates_and_maps_the_safe_read_models(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    configured = _connection(workspace_id, auth_reference="vault-ref-1")
    bare = _connection(workspace_id, repository_base=None, control_endpoint=None)
    seam = service_seam(list_result=[configured, bare])
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/connections")

    assert response.status_code == 200
    items = response.json()
    assert len(items) == 2
    assert items[0]["id"] == str(configured.id)
    assert items[0]["workspace_id"] == str(workspace_id)
    assert items[0]["adapter_type"] == "cline"
    assert items[0]["name"] == "primary cline hub"
    assert items[0]["repository_base"] == "/srv/openorc"
    assert items[0]["control_endpoint"] == "ws://127.0.0.1:25463/hub"
    assert items[0]["session_capacity"] == 2
    assert items[0]["enabled"] is True
    assert items[0]["owner_editable"] is True
    assert items[0]["retired"] is False
    assert items[0]["credential_configured"] is True
    assert items[1]["repository_base"] is None
    assert items[1]["control_endpoint"] is None
    assert items[1]["credential_configured"] is False
    # The opaque reference never appears on the wire in any form.
    assert "auth_reference" not in items[0]
    assert "vault-ref-1" not in response.text
    assert seam.lists == [{"profile_id": owner_profile.id, "workspace_id": workspace_id}]


def test_the_retired_fact_is_a_safe_read_only_wire_field(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    retired = _connection(
        workspace_id,
        enabled=False,
        owner_editable=False,
        auth_reference=None,
        retired=True,
    )
    service_seam(read_result=retired)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/connections/{retired.id}")

    assert response.status_code == 200
    body = response.json()
    assert body["retired"] is True
    assert body["enabled"] is False
    assert body["owner_editable"] is False
    # Retirement is never an Owner-writable field: the write models carry no
    # such field at all, so no request content can carry it.
    assert b"retired" not in response.request.content


def test_create_returns_201_and_delegates_the_exact_command(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    created = _connection(workspace_id, session_capacity=3, enabled=False)
    seam = service_seam(create_result=created)
    client = _client(settings_factory(), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections",
        json={
            "name": "primary cline hub",
            "adapter_type": "cline",
            "repository_base": "/srv/openorc",
            "control_endpoint": "ws://127.0.0.1:25463/hub",
            "session_capacity": 3,
            "enabled": False,
        },
    )

    assert response.status_code == 201
    assert response.json()["id"] == str(created.id)
    assert response.json()["credential_configured"] is False
    assert seam.creates == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "adapter_type": AdapterType.CLINE,
            "name": "primary cline hub",
            "repository_base": "/srv/openorc",
            "control_endpoint": "ws://127.0.0.1:25463/hub",
            "session_capacity": 3,
            "enabled": False,
            "creation_restricted": False,
        }
    ]


def test_create_delegates_the_declared_defaults(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    created = _connection(workspace_id)
    seam = service_seam(create_result=created)
    client = _client(settings_factory(), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections",
        json={"name": "primary cline hub"},
    )

    assert response.status_code == 201
    # The unprovided optional fields delegate as their declared defaults:
    # the durable capacity default and enabled state are the service's.
    assert seam.creates == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "adapter_type": AdapterType.CLINE,
            "name": "primary cline hub",
            "repository_base": None,
            "control_endpoint": None,
            "session_capacity": None,
            "enabled": True,
            "creation_restricted": False,
        }
    ]


def test_read_maps_the_safe_read_model_and_never_discloses_secrets(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    connection = _connection(workspace_id, auth_reference="vault-ref-1")
    seam = service_seam(read_result=connection)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}")

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == str(connection.id)
    assert body["credential_configured"] is True
    assert body["control_endpoint"] == "ws://127.0.0.1:25463/hub"
    # The opaque reference and any credential material never appear on the
    # wire in any form; the endpoint is part of the approved safe config.
    assert "auth_reference" not in body
    assert "vault-ref-1" not in response.text
    assert seam.reads == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "connection_id": connection_id,
        }
    ]


def test_replace_delegates_the_full_record_with_explicit_null_resets(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    replaced = _connection(workspace_id)
    seam = service_seam(replace_result=replaced)
    client = _client(settings_factory(), owner_profile)

    response = client.put(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}",
        json={
            "name": "renamed hub",
            "repository_base": None,
            "control_endpoint": None,
            "session_capacity": 1,
            "enabled": True,
        },
    )

    assert response.status_code == 200
    assert response.json()["id"] == str(replaced.id)
    # Full-record replacement: every field delegates, and explicit null is
    # the reset value — omitted fields are wire errors, never silent clears.
    assert seam.replaces == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "connection_id": connection_id,
            "name": "renamed hub",
            "repository_base": None,
            "control_endpoint": None,
            "session_capacity": 1,
            "enabled": True,
        }
    ]


def test_credential_setup_returns_201_and_never_echoes_the_value(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    connection = _connection(workspace_id, auth_reference="vault-ref-1")
    seam = service_seam(credential_result=connection)
    client = _client(settings_factory(), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/credentials",
        json={"credential": _CREDENTIAL},
    )

    assert response.status_code == 201
    assert response.json()["credential_configured"] is True
    # The #55 service delegates unchanged, and the credential value is never
    # echoed back by any response.
    assert seam.configures == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "connection_id": connection_id,
            "credential": _CREDENTIAL,
            "authority": OWNER_CONFIGURATION_AUTHORITY,
        }
    ]
    assert _CREDENTIAL not in response.text
    assert "vault-ref-1" not in response.text


def test_credential_rotation_returns_200_and_delegates(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    connection = _connection(workspace_id, auth_reference="vault-ref-1")
    seam = service_seam(credential_result=connection)
    client = _client(settings_factory(), owner_profile)

    response = client.put(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/credentials",
        json={"credential": _CREDENTIAL},
    )

    assert response.status_code == 200
    assert response.json()["credential_configured"] is True
    assert seam.rotates == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "connection_id": connection_id,
            "credential": _CREDENTIAL,
            "authority": OWNER_CONFIGURATION_AUTHORITY,
        }
    ]
    assert _CREDENTIAL not in response.text


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (NotFoundError("not found"), 404),
        (AuthorizationError("forbidden"), 403),
        (InvalidCommandError("invalid command"), 422),
        (ConflictError("conflict"), 409),
    ],
)
def test_connection_errors_map_to_their_http_statuses(
    service_seam, settings_factory, owner_profile, error: Exception, status: int
) -> None:
    workspace_id = uuid.uuid4()
    seam = service_seam(read_error=error)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/connections/{uuid.uuid4()}")

    assert response.status_code == status
    assert response.json()["detail"] == str(error)
    assert len(seam.reads) == 1


def test_credential_setup_conflict_maps_to_409(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    service_seam(
        credential_error=ConflictError(
            "the connection already has a configured credential; rotate it instead"
        )
    )
    client = _client(settings_factory(), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections/{uuid.uuid4()}/credentials",
        json={"credential": _CREDENTIAL},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "the connection already has a configured credential; rotate it instead"
    )
    # The conflict message is authored safe: no credential material.
    assert _CREDENTIAL not in response.text


def test_missing_or_malformed_credentials_are_a_uniform_401(settings_factory) -> None:
    app = create_app(settings_factory(supabase_url="https://supabase.example.com"))

    def _fail() -> None:
        raise AuthenticationError("authentication failed: the access token is missing or malformed")

    app.dependency_overrides[authentication_dependency.authenticated_profile] = _fail
    client = TestClient(app)

    response = client.get(f"/api/v1/workspaces/{uuid.uuid4()}/connections")

    assert response.status_code == 401
    assert "connections" not in response.json()["detail"]


def test_malformed_bodies_never_reach_the_services(
    service_seam, settings_factory, owner_profile
) -> None:
    seam = service_seam()
    client = _client(settings_factory(), owner_profile)
    workspace_id = uuid.uuid4()

    missing_name = client.post(f"/api/v1/workspaces/{workspace_id}/connections", json={})
    boolean_capacity = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections",
        json={"name": "hub", "session_capacity": True},
    )
    unknown_adapter = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections",
        json={"name": "hub", "adapter_type": "gherkin"},
    )
    incomplete_replace = client.put(
        f"/api/v1/workspaces/{workspace_id}/connections/{uuid.uuid4()}",
        json={"name": "renamed hub", "session_capacity": 1, "enabled": True},
    )
    missing_credential = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections/{uuid.uuid4()}/credentials",
        json={},
    )

    for response in (
        missing_name,
        boolean_capacity,
        unknown_adapter,
        incomplete_replace,
        missing_credential,
    ):
        assert response.status_code == 422
    assert seam.lists == []
    assert seam.creates == []
    assert seam.reads == []
    assert seam.replaces == []
    assert seam.configures == []
    assert seam.rotates == []


def test_credential_response_fails_closed_on_a_malformed_persisted_endpoint(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    stored = "wss://user:pass@hub.example/hub"
    # The #55 seam returns the post-configure Connection unchanged; the
    # service composition must fail the projection closed instead of
    # exposing the unvalidated stored endpoint the reads would reject.
    leaked = _connection(workspace_id, auth_reference="vault-ref-1", control_endpoint=stored)
    seam = service_seam(credential_result=leaked)
    client = _client(settings_factory(), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/credentials",
        json={"credential": _CREDENTIAL},
    )

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "the connection's stored configuration does not satisfy the established "
        "safe-configuration contract"
    )
    # The prohibited endpoint and its components are never disclosed, even
    # though the credential composition itself succeeded.
    assert stored not in response.text
    assert "user:pass" not in response.text
    assert _CREDENTIAL not in response.text
    assert len(seam.configures) == 1


# --- Connection-scoped discovery reads (issue #409) ----------------------------


class _DiscoverySeam:
    """The patched discovery service/attachment seam with call records."""

    def __init__(self) -> None:
        self.provider_calls: list[dict[str, Any]] = []
        self.model_calls: list[dict[str, Any]] = []
        self.factory_calls: list[dict[str, Any]] = []
        self.factory_leases: list[object] = []


@pytest.fixture
def discovery_seam(monkeypatch: pytest.MonkeyPatch):
    def _make(
        *,
        providers_result: Any = None,
        providers_error: Exception | None = None,
        models_result: Any = None,
        models_error: Exception | None = None,
    ) -> _DiscoverySeam:
        seam = _DiscoverySeam()

        def _fake_get_database_pool(settings: Any) -> object:
            return object()

        def _factory(pool: Any, *, workspace_id: Any, connection_id: Any) -> Any:
            lease = object()
            seam.factory_calls.append(
                {"pool": pool, "workspace_id": workspace_id, "connection_id": connection_id}
            )
            seam.factory_leases.append(lease)
            return lease  # the patched service never enters the lease

        def _providers(pool: Any, **command: Any) -> Any:
            seam.provider_calls.append(command)
            if providers_error is not None:
                raise providers_error
            return [] if providers_result is None else providers_result

        def _models(pool: Any, **command: Any) -> Any:
            seam.model_calls.append(command)
            if models_error is not None:
                raise models_error
            return [] if models_result is None else models_result

        monkeypatch.setattr(connections_router, "get_database_pool", _fake_get_database_pool)
        monkeypatch.setattr(connections_router, "build_cline_discovery_factory", _factory)
        monkeypatch.setattr(
            connections_router.connection_discovery_service,
            "list_workspace_connection_providers",
            _providers,
        )
        monkeypatch.setattr(
            connections_router.connection_discovery_service,
            "list_workspace_connection_provider_models",
            _models,
        )
        return seam

    return _make


def test_provider_list_delegates_and_maps_the_safe_allowlisted_dto(
    discovery_seam, settings_factory, owner_profile
) -> None:
    from openorc.adapters.agent_runtime.discovery import RuntimeProvider

    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    seam = discovery_seam(
        providers_result=[
            RuntimeProvider(
                id="anthropic", name="Anthropic", enabled=True, configured=True, model_count=12
            ),
            RuntimeProvider(
                id="bare", name="Bare", enabled=False, configured=False, model_count=None
            ),
        ]
    )
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers"
    )

    assert response.status_code == 200
    items = response.json()
    assert items == [
        {
            "id": "anthropic",
            "name": "Anthropic",
            "enabled": True,
            "configured": True,
            "model_count": 12,
        },
        {
            "id": "bare",
            "name": "Bare",
            "enabled": False,
            "configured": False,
            "model_count": None,
        },
    ]
    assert seam.provider_calls == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "connection_id": connection_id,
            "runtime_attachment": seam.factory_leases[0],
        }
    ]


def test_provider_list_projects_an_honest_empty_catalog(
    discovery_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    discovery_seam(providers_result=[])
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers"
    )

    assert response.status_code == 200
    assert response.json() == []


def test_model_list_delegates_the_verbatim_opaque_identifier_and_maps_nulls(
    discovery_seam, settings_factory, owner_profile
) -> None:
    from openorc.adapters.agent_runtime.discovery import RuntimeProviderModel

    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    opaque = "openrouter/anthropic/claude-3.5 sonnet"
    seam = discovery_seam(
        models_result=[
            RuntimeProviderModel(
                id=opaque,
                name="Claude",
                description=None,
                context_window=200000,
                supports_attachments=True,
                supports_vision=None,
                supports_reasoning=None,
                operation="completion",
                operation_modes=("plan", "act"),
                input_modalities=("text",),
                output_modalities=None,
            )
        ]
    )
    client = _client(settings_factory(), owner_profile)

    quoted = urllib.parse.quote(opaque, safe="")
    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers/{quoted}/models"
    )

    assert response.status_code == 200
    # The opaque identifier round-trips verbatim through the encoded path,
    # and the tuple facts map onto JSON arrays with honest nulls elsewhere.
    assert response.json() == [
        {
            "id": opaque,
            "name": "Claude",
            "description": None,
            "context_window": 200000,
            "supports_attachments": True,
            "supports_vision": None,
            "supports_reasoning": None,
            "operation": "completion",
            "operation_modes": ["plan", "act"],
            "input_modalities": ["text"],
            "output_modalities": None,
        }
    ]
    assert seam.model_calls[0]["provider_id"] == opaque


def test_discovery_maps_the_typed_service_failures(
    discovery_seam, settings_factory, owner_profile
) -> None:
    from openorc.services.errors import (
        ConflictError,
        ExternalOperationFailedError,
        NotFoundError,
    )

    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    discovery_seam(
        providers_error=NotFoundError(
            "the requested connection is not available in this workspace"
        ),
    )
    client = _client(settings_factory(), owner_profile)
    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers"
    )
    assert response.status_code == 404

    discovery_seam(
        providers_error=ConflictError(
            "the addressed connection's runtime does not support provider discovery"
        ),
    )
    client = _client(settings_factory(), owner_profile)
    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers"
    )
    assert response.status_code == 409
    assert response.json()["detail"] == (
        "the addressed connection's runtime does not support provider discovery"
    )

    discovery_seam(
        models_error=ExternalOperationFailedError(
            "provider discovery is currently unavailable for the addressed connection"
        ),
    )
    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/connections/{connection_id}/providers/anthropic/models"
    )
    assert response.status_code == 503
    assert response.json()["detail"] == (
        "provider discovery is currently unavailable for the addressed connection"
    )


# --- configuration authority (issue #483) --------------------------------------


def test_the_read_model_projects_the_additive_authority_fact(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    protected = _connection(workspace_id, owner_editable=False)
    service_seam(read_result=protected)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/connections/{protected.id}")

    assert response.status_code == 200
    body = response.json()
    assert body["owner_editable"] is False
    # The additive fact is read-only on the wire: no request model carries it.
    editable = _connection(workspace_id)
    service_seam(create_result=editable)
    client = _client(settings_factory(), owner_profile)
    created = client.post(f"/api/v1/workspaces/{workspace_id}/connections", json={"name": "hub"})
    assert created.status_code == 201
    assert created.json()["owner_editable"] is True
    assert b"owner_editable" not in created.request.content


def test_create_delegates_the_deployment_creation_restriction(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    created = _connection(workspace_id)
    seam = service_seam(create_result=created)
    client = _client(settings_factory(restrict_owner_connection_creation=True), owner_profile)

    response = client.post(
        f"/api/v1/workspaces/{workspace_id}/connections", json={"name": "primary cline hub"}
    )

    assert response.status_code == 201
    assert seam.creates[0]["creation_restricted"] is True


def test_a_protected_connection_mutation_maps_to_forbidden(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    service_seam(
        replace_error=AuthorizationError(
            "the connection is operator-configured and protected from workspace-owner modification"
        )
    )
    client = _client(settings_factory(), owner_profile)

    response = client.put(
        f"/api/v1/workspaces/{workspace_id}/connections/{uuid.uuid4()}",
        json={
            "name": "primary cline hub",
            "repository_base": None,
            "control_endpoint": None,
            "session_capacity": 2,
            "enabled": True,
        },
    )

    assert response.status_code == 403
    assert "protected" in response.json()["detail"]
