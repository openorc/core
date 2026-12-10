"""Thin Workspace Connection administration transport (issue #371).

Public paths compose under the versioned ``/api/v1`` namespace (issue #369).

This router owns HTTP concerns only: authenticated Profile extraction (the
#52 dependency), request path/body parsing, delegation to the shared
Owner-authorized application services, and the domain-to-wire response
mapping. It owns no authorization policy, no safe-config semantics, and no
persistence behavior — those belong to the service layer. Connection
administration delegates to the issue #371 configuration service; credential
setup and rotation delegate through its thin composition of the issue #55
credential service, so every projected response passes the same
read-boundary validation. The issue #374 administrative disconnect and
deletion routes delegate to the issue #97 administrative-deletion service
unchanged. Blocking database work runs off the event loop
(sync route handlers; the v1 persistence surface is synchronous). The
addressed errors are the typed application vocabulary, mapped to HTTP by the
application-level application-error handler.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from openorc.adapters.agent_runtime.discovery import (
    RuntimeProvider,
    RuntimeProviderModel,
)
from openorc.adapters.cline.connection_endpoint import (
    CONNECTION_CONTROL_ENDPOINT_CONFIG_KEY,
    CONNECTION_REPOSITORY_BASE_CONFIG_KEY,
)
from openorc.api.dependencies.application_errors import (
    DOCUMENTED_AUTH_401,
    DOCUMENTED_CONFLICT_409,
    DOCUMENTED_FORBIDDEN_403,
    DOCUMENTED_INVALID_COMMAND_422,
    DOCUMENTED_NOT_FOUND_404,
    DOCUMENTED_UNAVAILABLE_503,
)
from openorc.api.dependencies.authentication import authenticated_profile
from openorc.api.schemas.connection_discovery import (
    ConnectionProviderModelRead,
    ConnectionProviderRead,
)
from openorc.api.schemas.connections import (
    ConnectionCreate,
    ConnectionCredentialValue,
    ConnectionRead,
    ConnectionReplace,
)
from openorc.config import Settings
from openorc.domain.connections import Connection
from openorc.domain.ownership import Profile
from openorc.persistence.pool import get_database_pool
from openorc.services import (
    administrative_deletion,
    connection_configuration,
)
from openorc.services import (
    connection_discovery as connection_discovery_service,
)
from openorc.services.cline_attachment import build_cline_discovery_factory

router = APIRouter(tags=["connections"])

AuthenticatedProfile = Annotated[Profile, Depends(authenticated_profile)]

# The documented responses shared by the administrative disconnect/deletion
# routes (issue #374): guarded refusals are conflicts, never successes, and
# a wholly operator-configured Connection refuses both as forbidden.
_DELETION_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: DOCUMENTED_AUTH_401,
    403: DOCUMENTED_FORBIDDEN_403,
    404: DOCUMENTED_NOT_FOUND_404,
    409: DOCUMENTED_CONFLICT_409,
    503: DOCUMENTED_UNAVAILABLE_503,
}


@router.get(
    "/workspaces/{workspace_id}/connections",
    response_model=list[ConnectionRead],
    operation_id="list_workspace_connections",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def list_connections(
    workspace_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> list[ConnectionRead]:
    """List the Workspace's configured Agent Runtime Connections."""
    settings: Settings = request.app.state.settings
    connections = connection_configuration.list_workspace_connections(
        get_database_pool(settings), profile_id=profile.id, workspace_id=workspace_id
    )
    return [_to_wire(connection) for connection in connections]


@router.post(
    "/workspaces/{workspace_id}/connections",
    response_model=ConnectionRead,
    status_code=201,
    operation_id="create_workspace_connection",
    responses={
        401: DOCUMENTED_AUTH_401,
        403: DOCUMENTED_FORBIDDEN_403,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        422: DOCUMENTED_INVALID_COMMAND_422,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def create_connection(
    workspace_id: UUID,
    payload: ConnectionCreate,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Create one Agent Runtime Connection in the Workspace.

    On a deployment that restricts Connection creation to the deployment
    operator's trusted provisioning, Owner creation is refused as forbidden;
    an ordinary deployment always permits it.
    """
    settings: Settings = request.app.state.settings
    connection = connection_configuration.create_workspace_connection(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        adapter_type=payload.adapter_type,
        name=payload.name,
        repository_base=payload.repository_base,
        control_endpoint=payload.control_endpoint,
        session_capacity=payload.session_capacity,
        enabled=payload.enabled,
        creation_restricted=settings.restrict_owner_connection_creation,
    )
    return _to_wire(connection)


@router.get(
    "/workspaces/{workspace_id}/connections/{connection_id}",
    response_model=ConnectionRead,
    operation_id="read_workspace_connection",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def read_connection(
    workspace_id: UUID,
    connection_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Read one Connection's configured-inventory state."""
    settings: Settings = request.app.state.settings
    connection = connection_configuration.get_workspace_connection(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
    )
    return _to_wire(connection)


@router.put(
    "/workspaces/{workspace_id}/connections/{connection_id}",
    response_model=ConnectionRead,
    operation_id="replace_workspace_connection",
    responses={
        401: DOCUMENTED_AUTH_401,
        403: DOCUMENTED_FORBIDDEN_403,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        422: DOCUMENTED_INVALID_COMMAND_422,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def replace_connection(
    workspace_id: UUID,
    connection_id: UUID,
    payload: ConnectionReplace,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Replace one Connection's full mutable Owner configuration record."""
    settings: Settings = request.app.state.settings
    connection = connection_configuration.replace_workspace_connection(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        name=payload.name,
        repository_base=payload.repository_base,
        control_endpoint=payload.control_endpoint,
        session_capacity=payload.session_capacity,
        enabled=payload.enabled,
    )
    return _to_wire(connection)


@router.post(
    "/workspaces/{workspace_id}/connections/{connection_id}/credentials",
    response_model=ConnectionRead,
    status_code=201,
    operation_id="configure_connection_credential",
    responses={
        401: DOCUMENTED_AUTH_401,
        403: DOCUMENTED_FORBIDDEN_403,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        422: DOCUMENTED_INVALID_COMMAND_422,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def configure_credential(
    workspace_id: UUID,
    connection_id: UUID,
    payload: ConnectionCredentialValue,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Configure the Connection's trusted control credential.

    Configuring over an existing credential is a conflict: rotate instead.
    The credential value is never echoed back by any response, and the
    response passes the service's read-boundary validation — a legacy or
    malformed persisted safe config fails closed instead of being projected.
    """
    settings: Settings = request.app.state.settings
    connection = connection_configuration.setup_connection_credential(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        credential=payload.credential,
    )
    return _to_wire(connection)


@router.put(
    "/workspaces/{workspace_id}/connections/{connection_id}/credentials",
    response_model=ConnectionRead,
    operation_id="rotate_connection_credential",
    responses={
        401: DOCUMENTED_AUTH_401,
        403: DOCUMENTED_FORBIDDEN_403,
        404: DOCUMENTED_NOT_FOUND_404,
        409: DOCUMENTED_CONFLICT_409,
        422: DOCUMENTED_INVALID_COMMAND_422,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def rotate_credential(
    workspace_id: UUID,
    connection_id: UUID,
    payload: ConnectionCredentialValue,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Rotate the Connection's trusted control credential in place.

    Rotating without a configured credential is a conflict: set one up
    first. The credential value is never echoed back by any response, and
    the response passes the service's read-boundary validation — a legacy
    or malformed persisted safe config fails closed instead of being
    projected.
    """
    settings: Settings = request.app.state.settings
    connection = connection_configuration.rotate_connection_credential(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        credential=payload.credential,
    )
    return _to_wire(connection)


@router.delete(
    "/workspaces/{workspace_id}/connections/{connection_id}/credentials",
    response_model=ConnectionRead,
    operation_id="disconnect_connection_credential",
    responses=_DELETION_RESPONSES,
)
def disconnect_credential(
    workspace_id: UUID,
    connection_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Disconnect the Connection's trusted control credential.

    One atomic administrative composition: the account-wide Owner-mutation
    barrier, the Workspace ownership gate, the row-locked Connection read,
    the referenced OpenOrc-owned Vault secret's deletion, and the
    disconnect semantics (``enabled = false`` with ``auth_reference =
    null``). Distinct from disabling the Connection (the replace operation
    with ``enabled = false`` keeps its credential) and from deleting the
    Connection's record (the DELETE on the Connection itself). A malformed
    or dangling credential reference is a conflict — never a reported
    success — and runtime-owned credentials and provider state are never
    touched.
    """
    settings: Settings = request.app.state.settings
    disconnected = administrative_deletion.disconnect_connection_credential(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
    )
    return _to_wire(disconnected)


@router.delete(
    "/workspaces/{workspace_id}/connections/{connection_id}",
    response_model=ConnectionRead,
    operation_id="delete_workspace_connection",
    responses=_DELETION_RESPONSES,
)
def delete_connection(
    workspace_id: UUID,
    connection_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> ConnectionRead:
    """Hard-delete an unreferenced Connection with its credential cleanup.

    The OpenOrc-owned Vault secret cleanup runs first; the Phase 1 delete
    primitive then forces its historical-reference constraints immediate —
    a Connection still referenced by historical TaskAgentSessions or
    workflow role bindings is a typed conflict (history is never cascaded
    away to make the delete succeed). The response is the deleted
    Connection's final configured-inventory state; no runtime Hub or
    filesystem state is ever touched.
    """
    settings: Settings = request.app.state.settings
    deleted = administrative_deletion.delete_connection_record(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
    )
    return _to_wire(deleted)


# The documented responses shared by the two discovery read routes (issue
# #409): the stable safe unsupported-discovery conflict and the stable safe
# unavailable-discovery failure, beside the uniform guards.
_DISCOVERY_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: DOCUMENTED_AUTH_401,
    404: DOCUMENTED_NOT_FOUND_404,
    409: DOCUMENTED_CONFLICT_409,
    503: DOCUMENTED_UNAVAILABLE_503,
}


@router.get(
    "/workspaces/{workspace_id}/connections/{connection_id}/providers",
    response_model=list[ConnectionProviderRead],
    operation_id="list_workspace_connection_providers",
    responses=_DISCOVERY_RESPONSES,
)
def list_connection_providers(
    workspace_id: UUID,
    connection_id: UUID,
    request: Request,
    profile: AuthenticatedProfile,
) -> list[ConnectionProviderRead]:
    """List the addressed Connection runtime's currently visible providers.

    One authorized, read-only, session-independent discovery read for role
    selection; the typed role-binding runtime configuration stays the sole
    selection authority. The response is the runtime's own complete compact
    provider list in native order — no pagination, no backend search, no
    catalog cache — and never a claim of inference readiness or usability.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    providers = connection_discovery_service.list_workspace_connection_providers(
        pool,
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        runtime_attachment=build_cline_discovery_factory(
            pool, workspace_id=workspace_id, connection_id=connection_id
        ),
    )
    return [_provider_to_wire(provider) for provider in providers]


@router.get(
    "/workspaces/{workspace_id}/connections/{connection_id}/providers/{provider_id:path}/models",
    response_model=list[ConnectionProviderModelRead],
    operation_id="list_workspace_connection_provider_models",
    responses=_DISCOVERY_RESPONSES,
)
def list_connection_provider_models(
    workspace_id: UUID,
    connection_id: UUID,
    provider_id: str,
    request: Request,
    profile: AuthenticatedProfile,
) -> list[ConnectionProviderModelRead]:
    """List one addressed provider's currently visible models.

    The provider identifier is an opaque nonblank string preserved verbatim;
    only the addressed provider's models are fetched. Same read-only,
    session-independent discovery discipline as the provider list."""
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    models = connection_discovery_service.list_workspace_connection_provider_models(
        pool,
        profile_id=profile.id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        provider_id=provider_id,
        runtime_attachment=build_cline_discovery_factory(
            pool, workspace_id=workspace_id, connection_id=connection_id
        ),
    )
    return [_model_to_wire(model) for model in models]


def _provider_to_wire(provider: RuntimeProvider) -> ConnectionProviderRead:
    """Map one neutral projected provider onto the wire DTO verbatim."""
    return ConnectionProviderRead(
        id=provider.id,
        name=provider.name,
        enabled=provider.enabled,
        configured=provider.configured,
        model_count=provider.model_count,
    )


def _model_to_wire(model: RuntimeProviderModel) -> ConnectionProviderModelRead:
    """Map one neutral projected model onto the wire DTO verbatim."""
    return ConnectionProviderModelRead(
        id=model.id,
        name=model.name,
        description=model.description,
        context_window=model.context_window,
        supports_attachments=model.supports_attachments,
        supports_vision=model.supports_vision,
        supports_reasoning=model.supports_reasoning,
        operation=model.operation,
        operation_modes=(None if model.operation_modes is None else list(model.operation_modes)),
        input_modalities=(None if model.input_modalities is None else list(model.input_modalities)),
        output_modalities=(
            None if model.output_modalities is None else list(model.output_modalities)
        ),
    )


def _permitted_value(safe_config: Mapping[str, object], key: str) -> str | None:
    """Project one permitted safe-config value.

    The service boundary has validated every returned value against the
    established contracts (the read-boundary rule), so the permitted fields
    are mapped directly and unknown persisted keys are never projected. The
    isinstance narrowing expresses that validated guarantee.
    """
    value = safe_config.get(key)
    return value if isinstance(value, str) else None


def _to_wire(connection: Connection) -> ConnectionRead:
    """Map the domain Connection onto the wire DTO (safe configured-inventory fields only).

    The opaque ``auth_reference`` appears only as the presence boolean; no
    credential value, reference text, or runtime-URL assertion is ever
    carried, and the exposed state is configured inventory — never runtime
    Hub health, session READY, or active-run state.
    """
    return ConnectionRead(
        id=connection.id,
        workspace_id=connection.workspace_id,
        adapter_type=connection.adapter,
        name=connection.name,
        repository_base=_permitted_value(
            connection.safe_config, CONNECTION_REPOSITORY_BASE_CONFIG_KEY
        ),
        control_endpoint=_permitted_value(
            connection.safe_config, CONNECTION_CONTROL_ENDPOINT_CONFIG_KEY
        ),
        session_capacity=connection.session_capacity,
        enabled=connection.enabled,
        owner_editable=connection.owner_editable,
        retired=connection.retired,
        credential_configured=connection.auth_reference is not None,
        created_at=connection.created_at,
        updated_at=connection.updated_at,
    )
