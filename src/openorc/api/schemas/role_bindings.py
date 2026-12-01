"""Wire DTOs for the role-binding configuration surface (issue #162).

Thin transport models only: the Owner-authorized application service owns
every semantic rule (configuration authority, adapter compatibility,
ownership, same-value no-op, identity semantics) and these models never
duplicate service validation beyond parsing the declared shapes — the
``runtime_config`` field reuses the adapter-owned authoritative typed schema
(``RoleRuntimeConfiguration``, issue #433) so OpenAPI and every validation
layer share one definition instead of reimplementing field rules.
"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel

from openorc.adapters.cline.runtime_config import RoleRuntimeConfiguration
from openorc.domain.connections import WorkflowRole

__all__ = [
    "RoleBindingConfigurationRead",
    "RoleBindingConfigurationUpdate",
]


class RoleBindingConfigurationUpdate(BaseModel):
    """The full desired role-binding configuration record.

    Full-record replacement semantics: EVERY field is required in the
    request and carries the desired current value — omitting a field is a
    wire-validation error, never a silent clear, so existing configuration
    can never be erased through omitted write arguments. Explicit ``null``
    is the only reset value: ``runtime_config=null`` is the explicit
    unconfigured state (issue #433) and ``role_prompt_override=null`` is the
    reset to the shipped default. The runtime configuration is the
    adapter-specific nested shape owned by the concrete adapter's schema;
    the service authorizes the addressed Connection and validates adapter
    compatibility through the same authoritative contract.
    """

    connection_id: UUID
    runtime_config: RoleRuntimeConfiguration | None
    role_prompt_override: str | None


class RoleBindingConfigurationRead(BaseModel):
    """One role binding's durable configuration state.

    The ``runtime_config`` field keeps the authoritative typed
    ``RoleRuntimeConfiguration`` schema in the published OpenAPI surface; an
    unset reasoning effort is omitted from serialized responses by the nested
    model's own canonical serializer (issue #435), never by a response-level
    override that would degrade the typed schema.
    """

    id: UUID
    workspace_id: UUID
    role: WorkflowRole
    connection_id: UUID
    runtime_config: RoleRuntimeConfiguration | None
    role_prompt_override: str | None
    created_at: datetime
    updated_at: datetime
