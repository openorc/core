"""Repositories for Connection and workflow role binding persistence.

Explicit SQL repositories over the ``openorc`` schema for Connection and
WorkflowRoleBinding (Phase 1, issue #20). Rows map to transport-independent
domain objects from :mod:`openorc.domain.connections`; instants returned from
Postgres are normalized to timezone-aware UTC at this boundary.

Violated database invariants surface as driver exceptions (for example
``psycopg.errors.UniqueViolation``, ``ForeignKeyViolation``, and
``CheckViolation``); translating them into typed application errors is a
service-layer concern, not a persistence one.

Credential ownership: these repositories never write or read raw OpenOrc-owned
credential material. OpenOrc-owned authentication is represented only through
the opaque nullable ``auth_reference`` boundary; runtime-owned provider/MCP/
tool credentials remain runtime-owned and are never modeled here.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from openorc.domain.connections import (
    AdapterType,
    Connection,
    WorkflowRole,
    WorkflowRoleBinding,
    canonical_runtime_config,
    canonical_safe_config,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.time import normalize_utc
from openorc.persistence.transactions import transaction

__all__ = [
    "create_connection",
    "create_role_binding_if_absent",
    "get_connection",
    "get_connection_for_update",
    "get_role_binding",
    "get_role_binding_for_update",
    "list_connection_bindings",
    "list_connections_for_update",
    "list_profile_connections_for_update",
    "list_workspace_connections",
    "list_workspace_connections_for_update",
    "retire_connection",
    "set_connection_auth_reference",
    "set_role_binding",
    "update_connection",
]

_CONNECTION_COLUMNS = (
    "id, workspace_id, adapter_type, name, safe_config, session_capacity, "
    "enabled, owner_editable, auth_reference, created_at, updated_at, retired"
)

# Qualified column list for join queries that alias openorc.connections as
# ``c`` (issue #97 locked profile-wide enumeration): unqualified names would
# be ambiguous against the joined workspaces table.
_CONNECTION_QUALIFIED_COLUMNS = (
    "c.id, c.workspace_id, c.adapter_type, c.name, c.safe_config, c.session_capacity, "
    "c.enabled, c.owner_editable, c.auth_reference, c.created_at, c.updated_at, c.retired"
)

_BINDING_COLUMNS = (
    "id, workspace_id, role, connection_id, runtime_config, "
    "role_prompt_override, created_at, updated_at"
)


def _connection_from_row(row: Sequence[Any]) -> Connection:
    return Connection(
        id=row[0],
        workspace_id=row[1],
        adapter=AdapterType(row[2]),
        name=row[3],
        safe_config=row[4],
        session_capacity=row[5],
        enabled=row[6],
        owner_editable=row[7],
        auth_reference=row[8],
        created_at=normalize_utc(row[9]),
        updated_at=normalize_utc(row[10]),
        retired=row[11],
    )


def create_connection(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    adapter: AdapterType,
    name: str,
    safe_config: Mapping[str, object] | None = None,
    session_capacity: int = 2,
    enabled: bool = True,
    owner_editable: bool = True,
    auth_reference: str | None = None,
) -> Connection:
    """Insert one Connection scoped to its Workspace.

    ``session_capacity`` is Owner-configured admission control. The default
    is 2 (issue #200): one shared Connection serves both Task roles, whose
    two #68 session reservations consume two slots. Explicit positive values,
    including 1 for a dedicated single-role Connection, pass through
    unchanged. ``auth_reference`` is the opaque OpenOrc-owned auth boundary.

    ``owner_editable`` is the runtime-neutral configuration-authority fact
    (issue #483): ordinary creations keep the established ``True`` default,
    and only trusted server-internal provisioning composes a protected
    (``False``) Connection through the shared service boundary — never a
    public write target afterwards. ``retired`` is never an insert argument:
    every creation relies on the durable ``false`` default (issue #486);
    retirement is the explicit dedicated primitive below.

    ``safe_config`` is canonicalized through the domain (canonical JSON-object
    semantics) and supplied to the driver as an explicit ``Jsonb`` adapter —
    psycopg 3 does not adapt plain mappings to jsonb without one.
    """
    config = canonical_safe_config({} if safe_config is None else safe_config)
    with transaction(pool) as conn:
        row = conn.execute(
            "insert into openorc.connections "
            "(workspace_id, adapter_type, name, safe_config, session_capacity, enabled, "
            "owner_editable, auth_reference) "
            "values (%s, %s, %s, %s, %s, %s, %s, %s) "
            f"returning {_CONNECTION_COLUMNS}",
            (
                workspace_id,
                adapter.value,
                name,
                Jsonb(dict(config)),
                session_capacity,
                enabled,
                owner_editable,
                auth_reference,
            ),
        ).fetchone()
    assert row is not None
    return _connection_from_row(row)


def get_connection(pool: DatabasePool, connection_id: UUID) -> Connection | None:
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_CONNECTION_COLUMNS} from openorc.connections where id = %s",
            (connection_id,),
        ).fetchone()
    return None if row is None else _connection_from_row(row)


def list_workspace_connections(pool: DatabasePool, *, workspace_id: UUID) -> list[Connection]:
    """List the Connections of one Workspace (Workspace Connection list path)."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_CONNECTION_COLUMNS} from openorc.connections "
            "where workspace_id = %s order by created_at, id",
            (workspace_id,),
        ).fetchall()
    return [_connection_from_row(row) for row in rows]


def list_workspace_connections_for_update(
    pool: DatabasePool, *, workspace_id: UUID
) -> list[Connection]:
    """Row-locked enumeration of one Workspace's Connections (issue #97).

    The deliberate ``SELECT ... FOR UPDATE`` in deterministic ``id`` order
    serializes administrative credential cleanup against concurrent
    configure/rotate (which lock the same rows through
    :func:`get_connection_for_update`): every Connection's current
    ``auth_reference`` is inspected under the same lock that guards the
    follow-up Vault mutation, so a concurrent rotation can neither install a
    secret the cleanup misses nor repoint a reference after it was read. The
    lock is held within the caller's composed transaction only.
    """
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_CONNECTION_COLUMNS} from openorc.connections "
            "where workspace_id = %s order by id for update",
            (workspace_id,),
        ).fetchall()
    return [_connection_from_row(row) for row in rows]


def list_profile_connections_for_update(
    pool: DatabasePool, *, owner_profile_id: UUID
) -> list[Connection]:
    """Row-locked enumeration of every Connection across a Profile's Workspaces.

    Account-deletion revocation enumerates the complete Workspace-owned
    Connection set of one Profile in one deterministic (``ORDER BY c.id``)
    ``SELECT ... FOR UPDATE OF c``: only the Connection rows are locked — the
    joined Workspace rows are deliberately NOT locked here (a Workspace root
    lock, where one is required, is always an explicit dedicated operation).
    Like the Workspace-scoped enumeration, this serializes cleanup against
    concurrent configure/rotate under the same row locks those flows use.
    """
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_CONNECTION_QUALIFIED_COLUMNS} from openorc.connections c "
            "join openorc.workspaces w on c.workspace_id = w.id "
            "where w.owner_profile_id = %s order by c.id for update of c",
            (owner_profile_id,),
        ).fetchall()
    return [_connection_from_row(row) for row in rows]


def update_connection(
    pool: DatabasePool,
    connection_id: UUID,
    *,
    name: str,
    safe_config: Mapping[str, object],
    session_capacity: int,
    enabled: bool,
    auth_reference: str | None,
) -> Connection | None:
    """Replace the mutable Owner configuration of one Connection.

    Identity, Workspace scope, and adapter type are never touched here.
    ``updated_at`` advances to the database clock. Returns ``None`` when the
    Connection does not exist.

    ``safe_config`` is canonicalized through the domain and supplied as an
    explicit ``Jsonb`` adapter, like every jsonb write at this boundary.
    """
    config = canonical_safe_config(safe_config)
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.connections "
            "set name = %s, safe_config = %s, session_capacity = %s, enabled = %s, "
            "auth_reference = %s, updated_at = now() "
            "where id = %s "
            f"returning {_CONNECTION_COLUMNS}",
            (
                name,
                Jsonb(dict(config)),
                session_capacity,
                enabled,
                auth_reference,
                connection_id,
            ),
        ).fetchone()
    return None if row is None else _connection_from_row(row)


def get_connection_for_update(pool: DatabasePool, connection_id: UUID) -> Connection | None:
    """Row-locked read of one Connection for credential compositions (issue #55).

    The deliberate ``SELECT ... FOR UPDATE`` serializes credential
    configure/rotate against concurrent configuration changes and disconnect:
    the composition's decision about the current ``auth_reference`` is made
    under the same lock that guards the follow-up write. The lock is held
    only within the caller's short transaction (inside
    ``composed_transaction``, the outer composition).
    """
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_CONNECTION_COLUMNS} from openorc.connections where id = %s for update",
            (connection_id,),
        ).fetchone()
    return None if row is None else _connection_from_row(row)


def list_connections_for_update(
    pool: DatabasePool, *, connection_ids: Sequence[UUID]
) -> list[Connection]:
    """Row-locked read of the given Connections in deterministic UUID order.

    Admission's serialization primitive (issue #68): the ``SELECT ... FOR
    UPDATE`` in ascending ``id`` order locks every distinct target Connection
    row before the caller counts active occupancy and reserves, so concurrent
    admissions for the same Connection serialize on the same row locks, and
    the ascending order is the deterministic lock order that avoids deadlock
    across multi-Connection admission. Rows that do not exist are simply
    absent from the result; classifying that absence (missing/cross-Workspace)
    is the caller's concern. The lock is held only within the caller's short
    transaction (inside ``composed_transaction``, the outer composition), and
    no external call may occur while it is held.
    """
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_CONNECTION_COLUMNS} from openorc.connections "
            "where id = any(%s) order by id for update",
            (list(connection_ids),),
        ).fetchall()
    return [_connection_from_row(row) for row in rows]


def set_connection_auth_reference(
    pool: DatabasePool, connection_id: UUID, *, auth_reference: str
) -> Connection | None:
    """Install one opaque v1 auth_reference on a Connection (issue #55).

    Credential compositions call this after the row-locked read, inside the
    same outer transaction, so the Vault secret created alongside cannot
    commit without the reference (and vice versa). ``updated_at`` advances to
    the database clock. Returns ``None`` when the Connection does not exist.
    """
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.connections "
            "set auth_reference = %s, updated_at = now() "
            "where id = %s "
            f"returning {_CONNECTION_COLUMNS}",
            (auth_reference, connection_id),
        ).fetchone()
    return None if row is None else _connection_from_row(row)


def retire_connection(pool: DatabasePool, connection_id: UUID) -> Connection | None:
    """Retire one Connection permanently (issue #486).

    The dedicated retirement primitive: one atomic configuration change
    setting ``enabled = false``, ``auth_reference = null``, and
    ``retired = true`` together, under the caller's row lock. A retired row
    stays permanently protected, disabled, and credential-free — the durable
    ``connections_retired_invariants`` constraint makes any later re-enable
    or credential install unrepresentable — while its UUID, Workspace scope,
    protection flag, and historical role/session references are preserved.
    This is the only writer of the ``retired`` column; no statement here or
    in application SQL ever writes it back to ``false``. Runtime-owned
    credentials and external state are never touched.

    Returns the retired Connection, or ``None`` when it does not exist.
    """
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.connections "
            "set enabled = false, auth_reference = null, retired = true, updated_at = now() "
            f"where id = %s returning {_CONNECTION_COLUMNS}",
            (connection_id,),
        ).fetchone()
    return None if row is None else _connection_from_row(row)


def set_role_binding(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    role: WorkflowRole,
    connection_id: UUID,
    runtime_config: Mapping[str, object] | None,
    role_prompt_override: str | None,
) -> tuple[WorkflowRoleBinding, bool]:
    """Write one role binding's complete runtime configuration (issue #162).

    Exactly one binding exists per ``(workspace_id, role)``. This one
    conditional upsert is the whole-record, atomic compare-and-set: an
    absent ``(workspace, role)`` creates the binding (``changed=True``); an
    existing binding is updated in place only when its configuration
    actually differs — when the stored configuration is identical, the row
    is locked but not updated (no RETURNING row is produced),
    ``updated_at`` is preserved, and the identical write reports
    ``changed=False``. Binding row identity (``id`` and ``created_at``) is
    always preserved — a configuration change, never historical replacement.
    The upsert cannot point a binding at another Workspace's Connection: the
    composite foreign key makes that a ForeignKeyViolation.

    ``runtime_config`` is the adapter-specific configuration the domain
    carries as an opaque canonical mapping (issue #433): ``None`` is the
    valid unconfigured state; a non-``None`` value is canonicalized through
    the domain and supplied as an explicit ``Jsonb`` adapter, like every
    jsonb write at this boundary. Concrete adapter field rules are validated
    by the owning adapter's schema at the service boundary, never duplicated
    as SQL field rules here.

    The ``changed`` fact comes from the statement outcome (whether a
    RETURNING row was produced), never from a prior read, so a concurrent
    identical creation that loses the upsert race reports ``changed=False``
    instead of emitting a phantom change. Row-wise ``IS DISTINCT FROM``
    treats NULLs and JSONB values correctly, so the unconfigured state is a
    first-class no-op value.
    """
    config = None if runtime_config is None else canonical_runtime_config(runtime_config)
    with transaction(pool) as conn:
        row = conn.execute(
            "insert into openorc.workflow_role_bindings "
            "(workspace_id, role, connection_id, runtime_config, role_prompt_override) "
            "values (%s, %s, %s, %s, %s) "
            "on conflict (workspace_id, role) do update "
            "set connection_id = excluded.connection_id, "
            "runtime_config = excluded.runtime_config, "
            "role_prompt_override = excluded.role_prompt_override, "
            "updated_at = now() "
            "where (openorc.workflow_role_bindings.connection_id, "
            "openorc.workflow_role_bindings.runtime_config, "
            "openorc.workflow_role_bindings.role_prompt_override) "
            "is distinct from (excluded.connection_id, excluded.runtime_config, "
            "excluded.role_prompt_override) "
            f"returning {_BINDING_COLUMNS}",
            (
                workspace_id,
                role.value,
                connection_id,
                None if config is None else Jsonb(dict(config)),
                role_prompt_override,
            ),
        ).fetchone()
        if row is None:
            # Identical stored configuration: the row was locked but not
            # updated, so no RETURNING row was produced. The current row is
            # the honest result of this no-op write.
            row = conn.execute(
                f"select {_BINDING_COLUMNS} from openorc.workflow_role_bindings "
                "where workspace_id = %s and role = %s",
                (workspace_id, role.value),
            ).fetchone()
            changed = False
        else:
            changed = True
    assert row is not None
    return _binding_from_row(row), changed


def get_role_binding(
    pool: DatabasePool, *, workspace_id: UUID, role: WorkflowRole
) -> WorkflowRoleBinding | None:
    """Return the single binding for one workflow role in one Workspace."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_BINDING_COLUMNS} from openorc.workflow_role_bindings "
            "where workspace_id = %s and role = %s",
            (workspace_id, role.value),
        ).fetchone()
    return None if row is None else _binding_from_row(row)


def get_role_binding_for_update(
    pool: DatabasePool, *, workspace_id: UUID, role: WorkflowRole
) -> WorkflowRoleBinding | None:
    """Row-locked read of one (Workspace, role) binding (issue #483).

    The deliberate ``SELECT ... FOR UPDATE`` serializes the restricted-mode
    Owner route check and the trusted provisioning lifecycle against each
    other and against concurrent configuration writes: the composition's
    routing decision (which Connection a binding points at, whether the
    binding exists at all) is made under the same lock that guards the
    follow-up write. An absent binding locks nothing — callers whose
    write must be conflict-safe against a concurrent creation use
    :func:`create_role_binding_if_absent` instead of relying on the absent-row
    read. The lock is held only within the caller's short transaction.
    """
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_BINDING_COLUMNS} from openorc.workflow_role_bindings "
            "where workspace_id = %s and role = %s for update",
            (workspace_id, role.value),
        ).fetchone()
    return None if row is None else _binding_from_row(row)


def create_role_binding_if_absent(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    role: WorkflowRole,
    connection_id: UUID,
    runtime_config: Mapping[str, object] | None,
    role_prompt_override: str | None,
) -> tuple[WorkflowRoleBinding, bool]:
    """Create one (Workspace, role) binding only when absent (issue #483).

    The conflict-safe trusted-provisioning insert: an ``INSERT ... ON
    CONFLICT DO NOTHING`` never overwrites an already-established binding or
    its Owner-controlled configuration. ``changed=True`` reports this
    statement's own creation; when the binding already existed (created
    concurrently or beforehand), the existing row is re-read and returned
    with ``changed=False`` — the caller never manufactures a replacement
    configuration from a lost race. The composite foreign key still makes a
    foreign-Workspace Connection a ``ForeignKeyViolation``. Like every jsonb
    write at this boundary, a non-``None`` ``runtime_config`` is canonicalized
    through the domain and supplied as an explicit ``Jsonb`` adapter.
    """
    config = None if runtime_config is None else canonical_runtime_config(runtime_config)
    with transaction(pool) as conn:
        row = conn.execute(
            "insert into openorc.workflow_role_bindings "
            "(workspace_id, role, connection_id, runtime_config, role_prompt_override) "
            "values (%s, %s, %s, %s, %s) "
            "on conflict (workspace_id, role) do nothing "
            f"returning {_BINDING_COLUMNS}",
            (
                workspace_id,
                role.value,
                connection_id,
                None if config is None else Jsonb(dict(config)),
                role_prompt_override,
            ),
        ).fetchone()
        if row is not None:
            return _binding_from_row(row), True
        # The binding already exists: re-read it and report the honest
        # no-change fact — the concurrent or prior binding stands.
        existing = conn.execute(
            f"select {_BINDING_COLUMNS} from openorc.workflow_role_bindings "
            "where workspace_id = %s and role = %s",
            (workspace_id, role.value),
        ).fetchone()
    assert existing is not None
    return _binding_from_row(existing), False


def list_connection_bindings(
    pool: DatabasePool, *, connection_id: UUID
) -> list[WorkflowRoleBinding]:
    """List the workflow role bindings that point at one Connection."""
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_BINDING_COLUMNS} from openorc.workflow_role_bindings "
            "where connection_id = %s order by created_at, id",
            (connection_id,),
        ).fetchall()
    return [_binding_from_row(row) for row in rows]


def _binding_from_row(row: Sequence[Any]) -> WorkflowRoleBinding:
    return WorkflowRoleBinding(
        id=row[0],
        workspace_id=row[1],
        role=WorkflowRole(row[2]),
        connection_id=row[3],
        runtime_config=row[4],
        role_prompt_override=row[5],
        created_at=normalize_utc(row[6]),
        updated_at=normalize_utc(row[7]),
    )
