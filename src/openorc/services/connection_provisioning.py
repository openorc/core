"""Trusted server-internal Connection provisioning composition (issue #483).

The deployment-facing composition surface for wholly operator-configured
Workspaces: trusted deployment code provisions protected Connections,
maintains and rotates their credentials, reroutes role bindings, withdraws
them after deployment-specific resource cleanup, and coordinates the
guarded aggregate teardown — all through the ORDINARY shared configuration
services (one configuration engine), composed with
:data:`~openorc.services.connection_authority.TRUSTED_CONFIGURATION_AUTHORITY`.

The authority boundary is explicit and server-internal: no HTTP payload,
request parameter, or Owner identity selects it — only code that
deliberately imports this module (or the authority singleton) composes the
trusted path, and every validation, locking/transaction, Vault-atomicity,
restrictive historical-reference, and applicable audit semantic of the
shared services applies unchanged. Trusted audit facts are attributed to
the OPENORC system actor, never to the Workspace Owner.

What this module deliberately does NOT do: infrastructure provisioning,
static relay allocation, managed-resource identity, entitlement, lifecycle
coordination, and external-resource cleanup belong to the consuming
deployment. Withdrawal here is the OpenOrc-side configuration fact only —
disconnecting the Connection and removing the OpenOrc-owned Vault secret —
never a runtime or infrastructure call. Individual guarded deletion keeps
the shared restrictive historical-reference semantics (an unreferenced
Connection only); a used protected Connection is withdrawn here and removed
by the aggregate machinery the deployment coordinates.
"""

from __future__ import annotations

from uuid import UUID

from openorc.domain.connections import AdapterType, Connection
from openorc.domain.ownership import Workspace
from openorc.observability import annotate_span, application_span
from openorc.persistence.ownership import get_workspace
from openorc.persistence.pool import DatabasePool
from openorc.services import administrative_deletion, connection_configuration
from openorc.services.connection_authority import TRUSTED_CONFIGURATION_AUTHORITY
from openorc.services.errors import NotFoundError
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "delete_protected_connection",
    "delete_workspace_after_withdrawal",
    "provision_protected_connection",
    "replace_protected_connection",
    "retire_protected_connection",
    "rotate_protected_connection_credential",
    "setup_protected_connection_credential",
    "withdraw_protected_connection",
]

_SERVICE_TRACER_SCOPE = "openorc.services.connection_provisioning"


def _require_workspace_owner_profile_id(transaction_pool: DatabasePool, workspace_id: UUID) -> UUID:
    """Resolve the Workspace's own Owner identity for the shared barriers.

    The trusted composition has no authenticated caller: the Workspace's
    durable Owner Profile identity gates the shared account-deletion barrier
    and ownership composition inside the shared services — the identity
    gates the barrier, never the authority. A missing Workspace is the
    uniform not-found outcome.
    """
    workspace = get_workspace(transaction_pool, workspace_id)
    if workspace is None:
        raise NotFoundError("the requested workspace is not available to this Profile")
    return workspace.owner_profile_id


def provision_protected_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    name: str,
    repository_base: str | None = None,
    control_endpoint: str | None = None,
    session_capacity: int | None = None,
    enabled: bool = True,
) -> Connection:
    """Create one wholly operator-configured (protected) Connection.

    Composes the shared Owner creation service with the trusted authority:
    identical validation, capacity defaulting, safe-config contracts, and
    transaction semantics, with ``owner_editable=False`` persisted. The
    ordinary Owner path can never produce a protected Connection.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.provision_protected_connection"
    ) as span:
        annotate_span(span, operation="provision_protected_connection")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return connection_configuration.create_workspace_connection(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            adapter_type=AdapterType.CLINE,
            name=name,
            repository_base=repository_base,
            control_endpoint=control_endpoint,
            session_capacity=session_capacity,
            enabled=enabled,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
            owner_editable=False,
        )


def replace_protected_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
    name: str,
    repository_base: str | None,
    control_endpoint: str | None,
    session_capacity: int,
    enabled: bool,
) -> Connection:
    """Replace one protected Connection's full configuration through trusted authority.

    The same shared full-record replacement composition (validation, row
    lock, same-value no-op, audit-on-change) composed with the trusted
    authority, so a wholly operator-configured Connection can be maintained
    by the deployment. The audit fact records the OPENORC system actor.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.replace_protected_connection"
    ) as span:
        annotate_span(span, operation="replace_protected_connection")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return connection_configuration.replace_workspace_connection(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            name=name,
            repository_base=repository_base,
            control_endpoint=control_endpoint,
            session_capacity=session_capacity,
            enabled=enabled,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def setup_protected_connection_credential(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
    credential: str,
) -> Connection:
    """Configure one protected Connection's control credential through trusted authority.

    The shared #55 configure composition (validation before mutation, the
    row lock, Vault atomicity) with the trusted authority.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.setup_protected_connection_credential"
    ) as span:
        annotate_span(span, operation="setup_protected_connection_credential")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return connection_configuration.setup_connection_credential(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=credential,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def rotate_protected_connection_credential(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
    credential: str,
) -> Connection:
    """Rotate one protected Connection's control credential through trusted authority.

    The shared #55 rotate composition (in-place Vault update, stable opaque
    reference, fail-closed reference checks) with the trusted authority.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.rotate_protected_connection_credential"
    ) as span:
        annotate_span(span, operation="rotate_protected_connection_credential")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return connection_configuration.rotate_connection_credential(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            credential=credential,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def withdraw_protected_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
) -> Connection:
    """Withdraw one protected Connection after deployment-specific resource cleanup.

    The OpenOrc-side withdrawal fact: the shared administrative disconnect
    composition (row lock, Vault secret deletion, ``enabled = false`` with
    ``auth_reference = null``) composed with the trusted authority. The row
    identity is preserved and no runtime or infrastructure state is touched —
    the deployment owns its own external cleanup before composing this.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.withdraw_protected_connection"
    ) as span:
        annotate_span(span, operation="withdraw_protected_connection")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return administrative_deletion.disconnect_connection_credential(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def retire_protected_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
) -> Connection:
    """Permanently retire one protected Connection after external cleanup (issue #486).

    The explicit permanent-retirement operation of the trusted withdrawal
    lifecycle: the deployment composes this strictly after it has finished
    its own external cleanup for the Connection, and the shared retirement
    service (row lock, Vault secret deletion, ``enabled = false`` with
    ``auth_reference = null`` and ``retired = true``) establishes the
    permanent decommissioning fact under the trusted authority. The row's
    UUID, Workspace scope, protection flag, and historical role/session
    references are preserved; a retired Connection no longer blocks the
    aggregate deletion machinery (:func:`delete_workspace_after_withdrawal`
    and the account-deletion revocation), it can never be re-enabled,
    reconfigured, credentialed, or newly routed, and re-retiring the exact
    subject is an idempotent success. No runtime or infrastructure state is
    touched — the deployment owns its own external cleanup before composing
    this.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.retire_protected_connection"
    ) as span:
        annotate_span(span, operation="retire_protected_connection")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return administrative_deletion.retire_connection_record(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def delete_protected_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    connection_id: UUID,
) -> Connection:
    """Guarded-delete one UNREFERENCED protected Connection through trusted authority.

    The shared restrictive hard-delete composition — the historical-reference
    constraints still reject a Connection referenced by role bindings or
    historical TaskAgentSessions, and no historical Task purging is ever
    required. A used protected Connection is withdrawn through
    :func:`withdraw_protected_connection` and removed by the aggregate
    machinery (:func:`delete_workspace_after_withdrawal`).
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.delete_protected_connection"
    ) as span:
        annotate_span(span, operation="delete_protected_connection")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return administrative_deletion.delete_connection_record(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def delete_workspace_after_withdrawal(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
) -> Workspace:
    """Delete one Workspace containing withdrawn protected Connections.

    The coordinated aggregate teardown for wholly operator-configured
    Workspaces: the ordinary shared Workspace-deletion service (root lock,
    ordered aggregate deletion, credential cleanup) composed with the
    trusted authority, which waives ONLY the protected-Connection guard —
    the deployment composes this strictly after its own resource withdrawal
    and cleanup authorization. Every other semantic, including the
    restrictive reference behavior of individual Connection deletion, is
    unchanged.
    """
    with application_span(
        _SERVICE_TRACER_SCOPE, "connection_provisioning.delete_workspace_after_withdrawal"
    ) as span:
        annotate_span(span, operation="delete_workspace_after_withdrawal")
        with composed_transaction(pool) as transaction_pool:
            profile_id = _require_workspace_owner_profile_id(transaction_pool, workspace_id)
        return administrative_deletion.delete_workspace_record(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
