"""Thin role-binding configuration transport (issue #162).

Public paths compose under the versioned ``/api/v1`` namespace (issue #369).

This router owns HTTP concerns only: authenticated Profile extraction (the
#52 dependency), request path/body parsing, delegation to the shared
Owner-authorized application service, and the domain-to-wire response
mapping. It owns no authorization policy, no configuration semantics, and no
persistence behavior — those belong to the service layer. Blocking database
work runs off the event loop (sync route handlers; the v1 persistence
surface is synchronous). The addressed errors are the typed application
vocabulary, mapped to HTTP by the application-level application-error
handler.
"""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from openorc.adapters.cline.runtime_config import RoleRuntimeConfiguration
from openorc.api.dependencies.application_errors import (
    DOCUMENTED_AUTH_401,
    DOCUMENTED_FORBIDDEN_403,
    DOCUMENTED_NOT_FOUND_404,
    DOCUMENTED_UNAVAILABLE_503,
)
from openorc.api.dependencies.authentication import authenticated_profile
from openorc.api.schemas.role_bindings import (
    RoleBindingConfigurationRead,
    RoleBindingConfigurationUpdate,
)
from openorc.config import Settings
from openorc.domain.connections import WorkflowRole, WorkflowRoleBinding
from openorc.domain.ownership import Profile
from openorc.persistence.pool import get_database_pool
from openorc.services.role_binding_configuration import (
    get_role_binding_configuration,
    set_role_binding_configuration,
)

router = APIRouter(tags=["role-bindings"])

AuthenticatedProfile = Annotated[Profile, Depends(authenticated_profile)]


@router.get(
    "/workspaces/{workspace_id}/role-bindings/{role}",
    response_model=RoleBindingConfigurationRead,
    operation_id="get_workspace_role_binding",
    responses={
        401: DOCUMENTED_AUTH_401,
        404: DOCUMENTED_NOT_FOUND_404,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def read_role_binding_configuration(
    workspace_id: UUID,
    role: WorkflowRole,
    request: Request,
    profile: AuthenticatedProfile,
) -> RoleBindingConfigurationRead:
    """Read one role binding's current runtime-session configuration."""
    settings: Settings = request.app.state.settings
    binding = get_role_binding_configuration(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        role=role,
    )
    return _to_wire(binding)


@router.put(
    "/workspaces/{workspace_id}/role-bindings/{role}",
    response_model=RoleBindingConfigurationRead,
    operation_id="replace_workspace_role_binding",
    responses={
        401: DOCUMENTED_AUTH_401,
        403: DOCUMENTED_FORBIDDEN_403,
        404: DOCUMENTED_NOT_FOUND_404,
        503: DOCUMENTED_UNAVAILABLE_503,
    },
)
def update_role_binding_configuration(
    workspace_id: UUID,
    role: WorkflowRole,
    payload: RoleBindingConfigurationUpdate,
    request: Request,
    profile: AuthenticatedProfile,
) -> RoleBindingConfigurationRead:
    """Replace one role binding's full runtime-session configuration.

    On a deployment that restricts role routing to the deployment operator's
    trusted provisioning, the routed Connection is locked to the current
    provisioned binding: creating a binding or changing its Connection is
    refused as forbidden, while updating the same binding's runtime
    configuration and role-prompt override (explicit resets included)
    remains available.
    """
    settings: Settings = request.app.state.settings
    result = set_role_binding_configuration(
        get_database_pool(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        role=role,
        connection_id=payload.connection_id,
        runtime_config=(
            # The typed model's own canonical serializer (issue #435) already
            # omits an unset reasoning effort, so absent/null preferences never
            # reach persistence as an explicit null and same-value writes stay
            # no-ops.
            None if payload.runtime_config is None else payload.runtime_config.model_dump()
        ),
        role_prompt_override=payload.role_prompt_override,
        routing_restricted=settings.restrict_owner_role_rerouting,
    )
    return _to_wire(result.binding)


def _to_wire(binding: WorkflowRoleBinding) -> RoleBindingConfigurationRead:
    """Map the domain binding onto the wire DTO (safe configuration fields only)."""
    return RoleBindingConfigurationRead(
        id=binding.id,
        workspace_id=binding.workspace_id,
        role=binding.role,
        connection_id=binding.connection_id,
        runtime_config=(
            None
            if binding.runtime_config is None
            else RoleRuntimeConfiguration.model_validate(dict(binding.runtime_config))
        ),
        role_prompt_override=binding.role_prompt_override,
        created_at=binding.created_at,
        updated_at=binding.updated_at,
    )
