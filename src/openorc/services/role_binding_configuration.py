"""Workflow role-binding configuration application service (issue #162).

The concrete per-role runtime-session configuration established by the
managed-Cline R3/R5 contract — the routed ``connection_id``, the Owner-supplied
adapter-specific ``runtime_config`` (issue #433), and the nullable
Owner-authored role-prompt Markdown override — as ownership-gated use cases
over the durable, typed columns on ``openorc.workflow_role_bindings``.

These are live Workspace configuration, not historical evidence and not
runtime-session state:

- Editing them never mutates an already-resident runtime incarnation and
  never rewrites an existing ``TaskAgentSession``, its admitted Connection
  boundary, or its historical effective configuration snapshot; later
  legitimate runtime construction or same-ID reconstruction resolves the
  then-current configuration. This module composes no session persistence
  at all.
- ``runtime_config`` is configuration authority only: it is ``None`` (the
  valid unconfigured state — such a binding cannot construct a session) or
  the adapter-specific nested configuration mapping. The shared service
  validates the canonical mapping form and delegates the concrete field
  rules to the addressed Connection's adapter-specific contract (v1: the
  authoritative Cline schema in ``openorc.adapters.cline.runtime_config``);
  no field rules are duplicated here, no live runtime access, native
  inventory membership, or inference readiness is required to save a
  selection, and an adapter without a runtime-configuration contract fails
  closed. OpenOrc never validates the configuration through any
  provider/model catalog, configured-provider enumeration, private runtime
  state, or required effective-identity readback, and no raw credentials or
  secret-bearing settings belong in it.
- ``role_prompt_override`` is ``None`` (use OpenOrc's current shipped default
  for the role) or the Owner's verbatim Markdown override — any non-NULL
  string, including an empty one, is an explicit override; Core does not
  parse, classify, or reason about its prose, and no shipped default is ever
  materialized into persistence.

Every public operation takes the authenticated Profile UUID from the #52
authentication boundary and composes ownership through the shared
Workspace-authorization resolvers — the only place Workspace ownership
policy is written — so authentication alone never establishes Workspace
access, and missing, foreign-Workspace, and non-owner subjects are uniformly
the same ``NotFoundError`` for reads and mutations alike. Database-only
validation and mutation compose inside one short ``composed_transaction``
(#51 external-I/O rule). A role-binding configuration change is an ordinary
Workspace configuration mutation: ownership-gated, account-barrier-gated,
same-value no-op, and audited (``WORKSPACE_CONFIGURATION_CHANGED``) only for
actual changes — with no active-Task admission lock, prompt-edit
prohibition, or shipped-default deployment gate introduced.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from uuid import UUID

from psycopg import errors as psycopg_errors

from openorc.adapters.cline.runtime_config import validate_role_runtime_config
from openorc.domain.connections import (
    AdapterType,
    ConnectionDomainError,
    WorkflowRole,
    WorkflowRoleBinding,
    canonical_runtime_config,
)
from openorc.observability import annotate_span, application_span
from openorc.persistence.connections import (
    create_role_binding_if_absent,
    get_connection_for_update,
    get_role_binding_for_update,
    set_role_binding,
)
from openorc.persistence.ownership import get_workspace
from openorc.persistence.pool import DatabasePool
from openorc.services import event_coordination
from openorc.services.connection_authority import (
    OWNER_CONFIGURATION_AUTHORITY,
    ConfigurationAuthority,
)
from openorc.services.errors import (
    AuthorizationError,
    ConflictError,
    InvalidCommandError,
    NotFoundError,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import (
    require_profile_workspace,
    require_workspace_role_binding,
)

__all__ = [
    "RoleBindingConfigurationUpdate",
    "get_role_binding_configuration",
    "provision_role_binding",
    "set_role_binding_configuration",
]

# Application-service span boundaries (issues #108/#109): every public
# use-case operation of this module opens one span at the established service
# boundary. Only safe vocabulary attributes are attachable, so the Owner's
# runtime configuration values and role-prompt prose have no supported path
# into telemetry.
_SERVICE_TRACER_SCOPE = "openorc.services.role_binding_configuration"
_GET_CONFIGURATION_SPAN_NAME = "role_binding_configuration.get_role_binding_configuration"
_SET_CONFIGURATION_SPAN_NAME = "role_binding_configuration.set_role_binding_configuration"
_PROVISION_SPAN_NAME = "role_binding_configuration.provision_role_binding"

# Fixed safe messages for the issue #483 deployment-controlled routing
# restrictions: the restriction fact only, never infrastructure identity.
_ROUTING_RESTRICTED_MESSAGE = (
    "role routing on this deployment is managed by the deployment operator's "
    "trusted provisioning; only the bound connection's runtime configuration "
    "and role prompt override may be changed"
)

# Fixed safe message for routing to a retired Connection (issue #486):
# retirement is permanent, so the row can never be assigned to a new role
# route. Existing bindings keep referencing the retired row as
# historical/current-but-ineligible configuration.
_RETIRED_ROUTE_TARGET_MESSAGE = (
    "the connection is permanently retired and cannot be assigned to a new role route"
)


@dataclass(frozen=True, slots=True)
class RoleBindingConfigurationUpdate:
    """The resulting role-binding configuration plus its change fact.

    ``changed`` is the statement-level durable-change fact (an actual
    creation or field change). It is the only audit-handoff input: the
    recorded event context carries the setting and role, never the
    configuration values.
    """

    binding: WorkflowRoleBinding
    changed: bool


def get_role_binding_configuration(
    pool: DatabasePool, *, profile_id: UUID, workspace_id: UUID, role: WorkflowRole
) -> WorkflowRoleBinding:
    """Read one role's current runtime-session configuration, failing closed.

    The shared ``require_workspace_role_binding`` resolver establishes the
    authenticated Profile's exact Workspace ownership before any subject
    resolution: authentication alone never grants Workspace access, and a
    missing or foreign-Workspace binding is uniformly ``NotFoundError``.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _GET_CONFIGURATION_SPAN_NAME) as span:
        _require_uuid_command(workspace_id, "workspace_id")
        _require_workflow_role(role)
        annotate_span(
            span,
            operation=_GET_CONFIGURATION_SPAN_NAME,
            workspace_id=str(workspace_id),
            workflow_role=role.value,
        )
        return require_workspace_role_binding(
            pool, profile_id=profile_id, workspace_id=workspace_id, role=role
        )


def set_role_binding_configuration(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    role: WorkflowRole,
    connection_id: UUID,
    runtime_config: object,
    role_prompt_override: str | None,
    authority: ConfigurationAuthority = OWNER_CONFIGURATION_AUTHORITY,
    routing_restricted: bool = False,
) -> RoleBindingConfigurationUpdate:
    """Replace one role binding's full runtime configuration, failing closed.

    The command is the full desired configuration record (whole-record
    semantics): ``runtime_config=None`` is the explicit unconfigured state
    and ``role_prompt_override=None`` is the explicit reset to the shipped
    default. The one-binding-per-``(Workspace, role)`` identity and upsert
    semantics are preserved — the conditional upsert keeps the binding's
    ``id``/``created_at`` across updates, treats an identical write as a
    no-op, and reports ``changed`` from the durable statement outcome. A
    missing or cross-Workspace Connection is the uniform ``NotFoundError``
    (classified from the pre-write Workspace-scoped read and the composite
    foreign key, never leaked).

    The addressed Connection is read under its row lock (issue #486), so the
    routing decision serializes against Connection retirement: a retired
    Connection is refused as a typed conflict and can never be assigned to a
    new role route.

    The canonical mapping form is validated at command shape; after the
    exact Workspace/Connection authorization, the concrete configuration is
    validated for compatibility through the addressed Connection's
    adapter-specific contract (issue #433) — v1: the authoritative Cline
    schema — and an adapter without a runtime-configuration contract fails
    closed.

    Configuration authority (issue #483): a deployment may restrict Owner
    role routing (``routing_restricted``) to the current trusted-provisioned
    binding. In that mode the routing check is serialized with the write —
    the existing binding is read under the row lock inside the same composed
    transaction — so a concurrent trusted reroute can never be overwritten:
    creating a binding and changing the routed Connection ID are the typed
    forbidden error, while updating the SAME binding's ``runtime_config``
    and ``role_prompt_override`` (explicit nulls included) remains the
    ordinary Owner operation. Trusted server-internal provisioning is not
    subject to the Owner restriction and composes the same shared write.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _SET_CONFIGURATION_SPAN_NAME) as span:
        # Command-shape validation runs INSIDE the use-case span and BEFORE
        # telemetry annotation, authorization, or persistence: malformed
        # caller-supplied values raise InvalidCommandError with their raw
        # values never entering telemetry.
        _require_uuid_command(workspace_id, "workspace_id")
        _require_uuid_command(connection_id, "connection_id")
        _require_workflow_role(role)
        canonical_config = _require_valid_configuration(runtime_config, role_prompt_override)
        annotate_span(
            span,
            operation=_SET_CONFIGURATION_SPAN_NAME,
            workspace_id=str(workspace_id),
            workflow_role=role.value,
        )
        with composed_transaction(pool) as transaction_pool:
            # The account-wide Owner-mutation barrier first (issue #97): the
            # Profile FOR KEY SHARE read is the first lock acquisition and
            # fails closed while an account deletion attempt is unresolved.
            require_account_operational(transaction_pool, profile_id=profile_id)
            require_profile_workspace(
                transaction_pool, profile_id=profile_id, workspace_id=workspace_id
            )
            # The exact Workspace/Connection authorization (issue #433): the
            # addressed Connection must exist within this Workspace before
            # its adapter-specific compatibility contract is consulted — a
            # missing or foreign Connection is the uniform NotFoundError.
            # The read is the deliberate row lock (issue #486): routing
            # serializes against Connection retirement on the same Connection
            # row lock retirement takes, so a route assignment can never
            # observe a non-retired target and then land on a row a
            # concurrent retirement just retired. Connection-before-binding
            # is the established lock order (the restricted-route check
            # already takes the binding lock after this read).
            connection = get_connection_for_update(transaction_pool, connection_id)
            if connection is None or connection.workspace_id != workspace_id:
                raise NotFoundError("the requested connection is not available in this workspace")
            if connection.retired:
                # A retired Connection is permanently decommissioned (issue
                # #486): it can never be assigned to a new role route. An
                # existing binding that already references it remains as
                # historical/current-but-ineligible configuration until
                # legitimately reassigned.
                raise ConflictError(_RETIRED_ROUTE_TARGET_MESSAGE)
            if routing_restricted and not authority.is_trusted:
                # The restricted route check, serialized with the write: the
                # binding row is locked inside this same transaction, so a
                # concurrent trusted reroute commits before this check reads
                # it (then this Owner write is honestly denied against the
                # new binding) and can never be overwritten by it.
                binding = get_role_binding_for_update(
                    transaction_pool, workspace_id=workspace_id, role=role
                )
                if binding is None or binding.connection_id != connection_id:
                    raise AuthorizationError(_ROUTING_RESTRICTED_MESSAGE)
            # The adapter-specific compatibility check returns the authoritative
            # canonical form (issue #435): an unset reasoning effort canonicalizes
            # to omission at this single boundary, so absent/null preferences
            # never reach persistence as an explicit null and same-value writes
            # stay no-ops regardless of the caller's serialization.
            validated_config = _validate_adapter_compatibility(connection.adapter, canonical_config)
            try:
                binding, changed = set_role_binding(
                    transaction_pool,
                    workspace_id=workspace_id,
                    role=role,
                    connection_id=connection_id,
                    runtime_config=validated_config,
                    role_prompt_override=role_prompt_override,
                )
            except psycopg_errors.ForeignKeyViolation as error:
                # The addressed Connection is missing or belongs to another
                # Workspace: the uniform fail-closed subject outcome, never a
                # probing oracle.
                raise NotFoundError(
                    "the requested connection is not available in this workspace"
                ) from error
            if changed:
                # An actual durable change only: identical writes record no
                # event, and the event insert commits (or rolls back) with the
                # canonical mutation as one transaction. The audit actor is
                # the authority's own provenance: trusted changes record the
                # OPENORC system actor, never the Workspace Owner.
                event_coordination.record_role_binding_configuration_changed_event(
                    transaction_pool,
                    workspace_id=workspace_id,
                    actor=(
                        event_coordination.openorc_actor()
                        if authority.is_trusted
                        else event_coordination.owner_actor(profile_id)
                    ),
                    role=role,
                )
    return RoleBindingConfigurationUpdate(binding=binding, changed=changed)


def provision_role_binding(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    role: WorkflowRole,
    connection_id: UUID,
    runtime_config: object,
    role_prompt_override: str | None,
) -> RoleBindingConfigurationUpdate:
    """Provision or reroute one role binding through trusted authority (issue #483).

    The server-internal lifecycle seam consumed by trusted deployment
    provisioning; it composes the trusted configuration authority by
    construction, and no HTTP payload or Owner identity reaches this path.

    - An ABSENT binding is created with the commanded configuration — with
      ``None`` ``runtime_config``/``role_prompt_override`` when the
      deployment provisions the bare route — through the conflict-safe
      insert-only primitive, so a concurrently established binding and its
      Owner-controlled configuration are never overwritten (a lost creation
      race reports ``changed=False`` and returns the standing binding).
    - An EXISTING binding is rerouted to the commanded Connection with BOTH
      Owner-controlled fields preserved verbatim from the row-locked read —
      never resetting unrelated role settings — and the preserved runtime
      configuration is re-validated against the addressed Connection's
      adapter contract so an incompatible reroute fails closed.

    The addressed Connection is read under its row lock (issue #486), so the
    routing decision serializes against Connection retirement: a retired
    Connection is refused as a typed conflict and can never be assigned to a
    new role route.

    The binding row is locked for the branch decision, serializing against
    concurrent Owner configuration writes in both directions. Task sessions
    and admitted bindings are never touched: rerouting is live Workspace
    configuration, not a session migration. Validation, transaction
    semantics, and audit (an actual change records the OPENORC system
    actor, never the Workspace Owner) reuse the shared configuration
    machinery — no second configuration engine.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _PROVISION_SPAN_NAME) as span:
        _require_uuid_command(workspace_id, "workspace_id")
        _require_uuid_command(connection_id, "connection_id")
        _require_workflow_role(role)
        canonical_config = _require_valid_configuration(runtime_config, role_prompt_override)
        annotate_span(
            span,
            operation=_PROVISION_SPAN_NAME,
            workspace_id=str(workspace_id),
            workflow_role=role.value,
        )
        with composed_transaction(pool) as transaction_pool:
            # The Workspace's own Owner identity gates the shared
            # account-deletion barrier — the identity gates the barrier, the
            # trusted authority is a separate explicit fact, and provisioning
            # fails closed while that account's deletion attempt is active.
            workspace = get_workspace(transaction_pool, workspace_id)
            if workspace is None:
                raise NotFoundError("the requested workspace is not available to this Profile")
            require_account_operational(transaction_pool, profile_id=workspace.owner_profile_id)
            # The exact Workspace/Connection scope: the addressed Connection
            # must exist within this Workspace, uniformly not-found otherwise.
            # The read is the deliberate row lock (issue #486): trusted
            # provisioning serializes against Connection retirement on the
            # same Connection row lock retirement takes, so a provisioned
            # route can never land on a row a concurrent retirement just
            # retired. Connection-before-binding is the established lock
            # order.
            connection = get_connection_for_update(transaction_pool, connection_id)
            if connection is None or connection.workspace_id != workspace_id:
                raise NotFoundError("the requested connection is not available in this workspace")
            if connection.retired:
                # A retired Connection is permanently decommissioned (issue
                # #486): trusted provisioning can never route a binding to it.
                raise ConflictError(_RETIRED_ROUTE_TARGET_MESSAGE)
            binding = get_role_binding_for_update(
                transaction_pool, workspace_id=workspace_id, role=role
            )
            if binding is None:
                # Initial provisioning: the conflict-safe insert-only
                # primitive — an absent row locks nothing, so a concurrently
                # established binding is never overwritten by this creation.
                binding, changed = create_role_binding_if_absent(
                    transaction_pool,
                    workspace_id=workspace_id,
                    role=role,
                    connection_id=connection_id,
                    runtime_config=_validate_adapter_compatibility(
                        connection.adapter, canonical_config
                    ),
                    role_prompt_override=role_prompt_override,
                )
            else:
                # Targeted reroute: preserve BOTH Owner-controlled fields
                # verbatim from the locked read, validate the preserved
                # configuration against the newly addressed Connection, and
                # write the whole record through the shared conditional
                # upsert (identical writes stay no-ops).
                binding, changed = set_role_binding(
                    transaction_pool,
                    workspace_id=workspace_id,
                    role=role,
                    connection_id=connection_id,
                    runtime_config=_validate_adapter_compatibility(
                        connection.adapter, binding.runtime_config
                    ),
                    role_prompt_override=binding.role_prompt_override,
                )
            if changed:
                event_coordination.record_role_binding_configuration_changed_event(
                    transaction_pool,
                    workspace_id=workspace_id,
                    actor=event_coordination.openorc_actor(),
                    role=role,
                )
    return RoleBindingConfigurationUpdate(binding=binding, changed=changed)


def _require_uuid_command(value: object, name: str) -> None:
    """Reject a malformed UUID argument before any authorization or write."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_workflow_role(role: object) -> WorkflowRole:
    """Reject a malformed workflow-role argument before any authorization."""
    if not isinstance(role, WorkflowRole):
        raise InvalidCommandError("workflow role must be the producer or reviewer role")
    return role


def _require_valid_configuration(
    runtime_config: object, role_prompt_override: object
) -> Mapping[str, object] | None:
    """Validate the configuration command shape before authorization/persistence.

    ``runtime_config`` is ``None`` (the explicit unconfigured state) or a
    canonical JSON object mapping. The role-prompt override is ``None``
    (shipped default) or any verbatim string — including an
    empty/whitespace-only one, which is a deliberate explicit override Core
    never interprets — and is validated independently of whether the runtime
    configuration is configured, so a configured runtime value can never
    carry an invalid override past command shape. The concrete adapter field
    rules are validated later, through the addressed Connection's
    adapter-specific contract.
    """
    canonical: Mapping[str, object] | None = None
    if runtime_config is not None:
        if not isinstance(runtime_config, Mapping):
            raise InvalidCommandError(
                "runtime_config must be None (unconfigured) or a canonical JSON object mapping"
            )
        try:
            canonical = canonical_runtime_config(runtime_config)
        except ConnectionDomainError as error:
            raise InvalidCommandError(
                "runtime_config must be None (unconfigured) or a canonical JSON object mapping"
            ) from error
    if role_prompt_override is not None and not isinstance(role_prompt_override, str):
        raise InvalidCommandError("the role-prompt override must be a string or null")
    return canonical


def _validate_adapter_compatibility(
    adapter: AdapterType, runtime_config: Mapping[str, object] | None
) -> Mapping[str, object] | None:
    """Validate runtime configuration compatibility through the adapter contract.

    The addressed Connection's adapter owns the authoritative typed
    configuration schema (issue #433). v1 has exactly the Cline contract; a
    configured value is validated through it and an adapter without a
    runtime-configuration contract fails closed — never silently accepted,
    never validated through invented generic field rules. The returned value
    is the adapter contract's authoritative canonical form (issue #435): the
    single point where an unset reasoning effort canonicalizes to omission
    before persistence.
    """
    if runtime_config is None:
        return None
    if adapter is AdapterType.CLINE:
        try:
            return validate_role_runtime_config(runtime_config)
        except ValueError as error:
            raise InvalidCommandError(str(error)) from error
    raise InvalidCommandError(
        "the addressed connection's adapter has no runtime configuration contract"
    )
