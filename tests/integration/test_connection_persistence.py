"""Integration-marked persistence tests for Connection/role bindings (issue #20).

These tests apply the committed Supabase migrations within the explicitly
supplied non-production Supabase branch database and prove the durable
Connection/WorkflowRoleBinding invariants directly: Workspace ownership,
scope-consistent bindings, one binding per role (with mutable repointing),
Producer/Reviewer sharing or separating Connections, Connection-scoped
Owner-configured capacity, and the #188 observation-retirement roundtrip
(retired Connection-level provider/model observations absent, endpoint-bearing
safe_config preserved). They are excluded from the ordinary deterministic
baseline by the repository pytest configuration.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \\
      .venv/bin/python -m pytest -m integration tests/integration/test_connection_persistence.py

The suite consumes the database it is given and never provisions one.
Provisioning and teardown of the target sit outside the test suite and outside
agent responsibility: in the normal Owner local-development flow the target is
the ephemeral non-production Supabase branch that the Owner-only
``devserver.sh`` command creates and later deletes (agents never invoke it).
The supplied database must already be migrated (the invoking tooling applies
the committed migrations); the session fixture only validates that, and the
suite skips cleanly when ``OPENORC_TEST_DATABASE_URL`` is absent.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any, cast

import pytest
from psycopg import Connection
from psycopg.errors import CheckViolation, ForeignKeyViolation, UniqueViolation
from psycopg.types.json import Jsonb

from openorc.domain.connections import AdapterType, WorkflowRole
from openorc.persistence import connections as connection_repositories
from openorc.persistence import deletion as deletion_repositories
from openorc.persistence.pool import DatabasePool

# Every test in this module requires the explicitly supplied non-production
# branch database. The marker excludes the module from ordinary DB-free runs
# (pyproject addopts "-m 'not integration'") and lets integration runs select
# it explicitly with "-m integration".
pytestmark = pytest.mark.integration


def _insert_profile(conn: Connection[Any]) -> uuid.UUID:
    profile_id = uuid.uuid4()
    # profiles.id references auth.users (id) ON DELETE CASCADE — the single
    # sanctioned Supabase Auth boundary (issue #27): every Profile needs its
    # backing Auth user row. The inserts roll back with the test transaction.
    conn.execute("insert into auth.users (id) values (%s)", (profile_id,))
    conn.execute("insert into openorc.profiles (id) values (%s)", (profile_id,))
    return profile_id


def _insert_workspace(conn: Connection[Any], owner_profile_id: uuid.UUID) -> uuid.UUID:
    workspace_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workspaces (id, owner_profile_id, name) values (%s, %s, %s)",
        (workspace_id, owner_profile_id, "workspace"),
    )
    return workspace_id


def _insert_connection(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    name: str = "primary cline hub",
    session_capacity: int = 1,
    enabled: bool = True,
    safe_config: dict[str, Any] | None = None,
    auth_reference: str | None = None,
) -> uuid.UUID:
    connection_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.connections "
        "(id, workspace_id, adapter_type, name, safe_config, session_capacity, enabled, "
        "auth_reference) "
        "values (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            connection_id,
            workspace_id,
            "cline",
            name,
            Jsonb({} if safe_config is None else safe_config),
            session_capacity,
            enabled,
            auth_reference,
        ),
    )
    return connection_id


def _insert_binding(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    role: str,
    connection_id: uuid.UUID,
    runtime_config: dict[str, object] | None = None,
    role_prompt_override: str | None = None,
) -> uuid.UUID:
    binding_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workflow_role_bindings "
        "(id, workspace_id, role, connection_id, runtime_config, "
        "role_prompt_override) values (%s, %s, %s, %s, %s, %s)",
        (
            binding_id,
            workspace_id,
            role,
            connection_id,
            Jsonb(runtime_config) if runtime_config is not None else None,
            role_prompt_override,
        ),
    )
    return binding_id


class _SingleConnectionPool:
    """Minimal DatabasePool adapter sharing the test connection and transaction."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Any:
            yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("the test fixture owns the connection lifetime")


def test_connection_requires_existing_workspace(conn: Connection[Any]) -> None:
    with pytest.raises(ForeignKeyViolation):
        _insert_connection(conn, workspace_id=uuid.uuid4())


def test_connection_defaults_encode_owner_admission_and_eligibility(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    row = conn.execute(
        "insert into openorc.connections (workspace_id, adapter_type, name) "
        "values (%s, %s, %s) returning session_capacity, enabled, owner_editable, "
        "safe_config, auth_reference",
        (workspace_id, "cline", "defaulted connection"),
    ).fetchone()

    assert row is not None
    session_capacity, enabled, owner_editable, safe_config, auth_reference = row
    # Final-schema default 2 (issue #200): one shared Connection serves a
    # Task's Producer and Reviewer sessions, which consume two #68 admission
    # slots. Explicit positive values, including 1, remain accepted.
    assert session_capacity == 2
    # Owner-controlled eligibility defaults to permitted; it never encodes
    # runtime reachability or health.
    assert enabled is True
    # Configuration authority (issue #483): every row — existing and new —
    # defaults to the established owner-editable bring-your-own behavior.
    assert owner_editable is True
    assert safe_config == {}
    # NULL auth_reference: no OpenOrc-owned auth reference is configured.
    assert auth_reference is None


def test_session_capacity_must_be_positive(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    with pytest.raises(CheckViolation):
        _insert_connection(conn, workspace_id=workspace_id, session_capacity=0)


def test_adapter_type_check_rejects_unknown_runtime(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    with pytest.raises(CheckViolation):
        conn.execute(
            "insert into openorc.connections (workspace_id, adapter_type, name) "
            "values (%s, %s, %s)",
            (workspace_id, "unknown-runtime", "unknown runtime"),
        )


def test_role_check_rejects_unknown_role(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)

    with pytest.raises(CheckViolation):
        _insert_binding(
            conn, workspace_id=workspace_id, role="navigator", connection_id=connection_id
        )


def test_blank_connection_name_is_rejected(conn: Connection[Any]) -> None:
    # The durable check mirrors the domain's nonblank-name rule: a blank
    # (empty or whitespace-only) name can never be committed.
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    with pytest.raises(CheckViolation):
        _insert_connection(conn, workspace_id=workspace_id, name="   ")


def test_blank_auth_reference_is_rejected(conn: Connection[Any]) -> None:
    # auth_reference is NULL (none configured) or nonblank; a blank string
    # would blur the NULL sentinel and can never be committed.
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    with pytest.raises(CheckViolation):
        _insert_connection(conn, workspace_id=workspace_id, auth_reference="   ")


def test_safe_config_must_be_a_json_object(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)

    with pytest.raises(CheckViolation):
        conn.execute(
            "insert into openorc.connections "
            "(id, workspace_id, adapter_type, name, safe_config) "
            "values (%s, %s, %s, %s, '[]'::jsonb)",
            (uuid.uuid4(), workspace_id, "cline", "non-object config"),
        )


def test_binding_cannot_reference_another_workspaces_connection(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_one = _insert_workspace(conn, profile_id)
    workspace_two = _insert_workspace(conn, profile_id)
    connection_in_one = _insert_connection(conn, workspace_id=workspace_one)

    # The composite (connection_id, workspace_id) foreign key makes direct
    # scope disagreement with the bound Connection's Workspace impossible.
    # The constraint is DEFERRABLE INITIALLY DEFERRED (issue #27 deletion
    # semantics); force the pending check at the assertion point inside a
    # savepoint.
    with pytest.raises(ForeignKeyViolation), conn.transaction():
        _insert_binding(
            conn,
            workspace_id=workspace_two,
            role="producer",
            connection_id=connection_in_one,
        )
        conn.execute(
            "set constraints "
            "openorc.workflow_role_bindings_connection_id_workspace_id_fkey immediate"
        )


def test_one_binding_per_role_per_workspace(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_one = _insert_connection(conn, workspace_id=workspace_id)
    connection_two = _insert_connection(conn, workspace_id=workspace_id)

    _insert_binding(conn, workspace_id=workspace_id, role="producer", connection_id=connection_one)

    # One configured runtime binding per role in v1: no pools, no failover.
    with pytest.raises(UniqueViolation):
        _insert_binding(
            conn, workspace_id=workspace_id, role="producer", connection_id=connection_two
        )


def test_same_role_in_another_workspace_is_independent(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_one = _insert_workspace(conn, profile_id)
    workspace_two = _insert_workspace(conn, profile_id)
    connection_one = _insert_connection(conn, workspace_id=workspace_one)
    connection_two = _insert_connection(conn, workspace_id=workspace_two)

    producer_one = _insert_binding(
        conn, workspace_id=workspace_one, role="producer", connection_id=connection_one
    )
    producer_two = _insert_binding(
        conn, workspace_id=workspace_two, role="producer", connection_id=connection_two
    )
    assert producer_one != producer_two


def test_producer_and_reviewer_may_share_one_connection(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)

    producer_id = _insert_binding(
        conn, workspace_id=workspace_id, role="producer", connection_id=connection_id
    )
    reviewer_id = _insert_binding(
        conn, workspace_id=workspace_id, role="reviewer", connection_id=connection_id
    )

    assert producer_id != reviewer_id
    rows = conn.execute(
        "select role from openorc.workflow_role_bindings where connection_id = %s order by role",
        (connection_id,),
    ).fetchall()
    assert [row[0] for row in rows] == ["producer", "reviewer"]


def test_producer_and_reviewer_may_use_separate_connections(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    producer_connection = _insert_connection(conn, workspace_id=workspace_id)
    reviewer_connection = _insert_connection(conn, workspace_id=workspace_id)

    _insert_binding(
        conn, workspace_id=workspace_id, role="producer", connection_id=producer_connection
    )
    _insert_binding(
        conn, workspace_id=workspace_id, role="reviewer", connection_id=reviewer_connection
    )

    rows = conn.execute(
        "select connection_id from openorc.workflow_role_bindings where workspace_id = %s "
        "order by role",
        (workspace_id,),
    ).fetchall()
    assert rows[0][0] != rows[1][0]
    assert {rows[0][0], rows[1][0]} == {producer_connection, reviewer_connection}


def test_capacity_is_connection_scoped_and_owner_configured(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id, session_capacity=4)

    # Capacity lives on the Connection; the binding tables carry none.
    tables = conn.execute(
        "select table_name from information_schema.columns "
        "where table_schema = 'openorc' and column_name = 'session_capacity'"
    ).fetchall()
    assert [table[0] for table in tables] == ["connections"]

    row = conn.execute(
        "select session_capacity from openorc.connections where id = %s", (connection_id,)
    ).fetchone()
    assert row is not None
    # Owner-configured admission control, scoped to the Connection — never
    # discovered from the runtime.
    assert row[0] == 4


def test_observation_retirement_roundtrip_preserves_connection_and_session_contracts(
    conn: Connection[Any],
) -> None:
    """The targeted #188 real-Postgres migration/roundtrip check: after the
    full committed migration chain, the retired Connection-level observations
    are gone, a legacy-shaped endpoint-bearing Connection roundtrips through
    repository update and disconnect preserving identity, scope, capacity,
    credential reference, and safe_config, the role binding survives, and
    TaskAgentSession runtime-reported provenance remains untouched."""
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    repository_base = "/srv/openorc/repositories"
    control_endpoint = "ws://127.0.0.1:25463/hub"
    safe_config = {"repository_base": repository_base, "control_endpoint": control_endpoint}
    connection_id = _insert_connection(
        conn,
        workspace_id=workspace_id,
        session_capacity=2,
        safe_config=safe_config,
        auth_reference="vault://openorc/connection-auth/abc",
    )
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    # The retired Connection-level observation columns are absent from the
    # final migrated schema — and only from it: session-level provenance
    # columns on task_agent_sessions are deliberately untouched.
    connection_columns = conn.execute(
        "select column_name from information_schema.columns "
        "where table_schema = 'openorc' and table_name = 'connections' "
        "order by column_name"
    ).fetchall()
    assert [column[0] for column in connection_columns] == [
        "adapter_type",
        "auth_reference",
        "created_at",
        "enabled",
        "id",
        "name",
        "owner_editable",
        "retired",
        "safe_config",
        "session_capacity",
        "updated_at",
        "workspace_id",
    ]
    session_provenance_columns = conn.execute(
        "select column_name from information_schema.columns "
        "where table_schema = 'openorc' and table_name = 'task_agent_sessions' "
        "and column_name in ('reported_provider', 'reported_model', "
        "'reported_runtime_version')"
    ).fetchall()
    assert len(session_provenance_columns) == 3

    loaded = connection_repositories.get_connection(pool, connection_id)
    assert loaded is not None
    assert loaded.workspace_id == workspace_id
    assert loaded.adapter == AdapterType("cline")
    assert loaded.session_capacity == 2
    assert loaded.auth_reference == "vault://openorc/connection-auth/abc"
    assert dict(loaded.safe_config) == safe_config

    # A role binding survives alongside the Connection configuration.
    binding, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "configured-provider", "model": "configured-model"}},
        role_prompt_override=None,
    )
    assert binding.connection_id == connection_id

    # A whole-record configuration update preserves row identity and the
    # untouched facts (Workspace scope, auth_reference) while advancing the
    # Owner-configured fields — legacy rows gain no invented endpoint values.
    updated = connection_repositories.update_connection(
        pool,
        connection_id,
        name="renamed hub",
        safe_config=safe_config,
        session_capacity=3,
        enabled=True,
        auth_reference="vault://openorc/connection-auth/abc",
    )
    assert updated is not None
    assert updated.id == connection_id
    assert updated.name == "renamed hub"
    assert updated.session_capacity == 3
    assert updated.auth_reference == "vault://openorc/connection-auth/abc"
    assert dict(updated.safe_config) == safe_config

    # Disconnect is the revoke configuration change: eligibility and the
    # credential reference move together while everything else is preserved.
    disconnected = deletion_repositories.disconnect_connection(pool, connection_id)
    assert disconnected is not None
    assert disconnected.id == connection_id
    assert disconnected.enabled is False
    assert disconnected.auth_reference is None
    assert disconnected.session_capacity == 3
    assert dict(disconnected.safe_config) == safe_config

    # The binding still references the same Connection row.
    binding_count = conn.execute(
        "select count(*) from openorc.workflow_role_bindings "
        "where workspace_id = %s and role = 'producer' and connection_id = %s",
        (workspace_id, connection_id),
    ).fetchone()
    assert binding_count is not None
    assert binding_count[0] == 1


def test_repository_upsert_repoints_binding_and_preserves_identity(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_one = _insert_connection(conn, workspace_id=workspace_id)
    connection_two = _insert_connection(conn, workspace_id=workspace_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    original, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_one,
        runtime_config=None,
        role_prompt_override=None,
    )
    repointed, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_two,
        runtime_config=None,
        role_prompt_override=None,
    )

    # A workflow role binding is mutable configuration: the same
    # (workspace, role) is repointed, keeping exactly one binding whose
    # identity and creation instant are preserved.
    assert repointed.id == original.id
    assert repointed.created_at == original.created_at
    assert repointed.connection_id == connection_two
    count = conn.execute(
        "select count(*) from openorc.workflow_role_bindings where workspace_id = %s and role = %s",
        (workspace_id, "producer"),
    ).fetchone()
    assert count is not None
    assert count[0] == 1


def test_direct_duplicate_insert_still_raises_unique_violation(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override=None,
    )

    # The database invariant is proven separately from repository upsert
    # behavior: a direct duplicate insert bypassing the repository raises.
    with pytest.raises(UniqueViolation):
        _insert_binding(
            conn, workspace_id=workspace_id, role="reviewer", connection_id=connection_id
        )


def test_connection_round_trip_through_persistence_layer(conn: Connection[Any]) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    created = connection_repositories.create_connection(
        pool,
        workspace_id=workspace_id,
        adapter=AdapterType("cline"),
        name="round-trip hub",
        safe_config={"base_url": "https://hub.example.com"},
        session_capacity=2,
        enabled=True,
        auth_reference="vault://openorc/connection-auth/round-trip",
    )

    assert connection_repositories.get_connection(pool, created.id) == created
    assert connection_repositories.list_workspace_connections(pool, workspace_id=workspace_id) == [
        created
    ]

    updated = connection_repositories.update_connection(
        pool,
        created.id,
        name="renamed hub",
        safe_config={},
        session_capacity=5,
        enabled=False,
        auth_reference=None,
    )
    assert updated is not None
    assert updated.id == created.id
    assert updated.name == "renamed hub"
    assert updated.session_capacity == 5
    assert updated.enabled is False
    assert updated.auth_reference is None

    producer, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=created.id,
        runtime_config=None,
        role_prompt_override=None,
    )
    reviewer, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=created.id,
        runtime_config=None,
        role_prompt_override=None,
    )
    assert (
        connection_repositories.get_role_binding(
            pool, workspace_id=workspace_id, role=WorkflowRole.PRODUCER
        )
        == producer
    )
    assert producer != reviewer
    bindings = connection_repositories.list_connection_bindings(pool, connection_id=created.id)
    assert {binding.role for binding in bindings} == {WorkflowRole.PRODUCER, WorkflowRole.REVIEWER}

    # Instants crossing the boundary are timezone-aware and UTC-normalized.
    created_at = created.created_at
    assert isinstance(created_at, datetime)
    assert created_at.tzinfo is not None
    assert created_at.utcoffset() == timedelta(0)


# --- concrete per-role runtime session configuration (issue #162) -------------


def test_binding_configuration_defaults_to_unconfigured(conn: Connection[Any]) -> None:
    # Existing/legacy bindings migrate as entirely unconfigured: the additive
    # columns carry no invented default provider/model and no prompt prose.
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    binding_id = _insert_binding(
        conn, workspace_id=workspace_id, role="producer", connection_id=connection_id
    )

    row = conn.execute(
        "select runtime_config, role_prompt_override "
        "from openorc.workflow_role_bindings where id = %s",
        (binding_id,),
    ).fetchone()

    assert row is not None
    assert row == (None, None)


def test_binding_configuration_round_trip_through_the_repository(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    binding, changed = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}},
        role_prompt_override="# Override 第二段落",
    )
    assert changed is True
    loaded = connection_repositories.get_role_binding(
        pool, workspace_id=workspace_id, role=WorkflowRole.PRODUCER
    )
    assert loaded is not None
    assert loaded.id == binding.id
    # Opaque Owner-supplied values round-trip verbatim: no vocabulary, no
    # normalization, no catalog validation.
    assert loaded.runtime_config == {
        "cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}
    }
    assert loaded.role_prompt_override == "# Override 第二段落"

    # An empty string is a verbatim explicit override, not the NULL default.
    empty, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override="",
    )
    assert empty.role_prompt_override == ""

    # Resetting to the entirely unconfigured state is a legitimate change.
    cleared, changed = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override=None,
    )
    assert changed is True
    assert cleared.id == binding.id
    assert cleared.created_at == binding.created_at
    assert cleared.runtime_config is None
    assert cleared.role_prompt_override is None


def test_binding_identity_preserved_across_configuration_update(
    conn: Connection[Any],
) -> None:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    original, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override=None,
    )
    reconfigured, changed = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override="/# Override",
    )

    assert changed is True
    # A configuration change, never historical replacement: one binding row
    # whose identity and creation instant are preserved; updated_at advances.
    assert reconfigured.id == original.id
    assert reconfigured.created_at == original.created_at
    assert reconfigured.updated_at >= original.updated_at
    count = conn.execute(
        "select count(*) from openorc.workflow_role_bindings where workspace_id = %s and role = %s",
        (workspace_id, "producer"),
    ).fetchone()
    assert count is not None
    assert count[0] == 1


def test_identical_configuration_rewrite_is_a_no_op(conn: Connection[Any]) -> None:
    # The statement-level change detection: an identical whole-record write
    # is locked-but-not-updated — updated_at is preserved, changed is False,
    # and exactly one row remains. This is the durable path a concurrent
    # identical creation takes when it loses the upsert race: it can never
    # fabricate a second change or duplicate the audit handoff.
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    first, changed = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override="/# Override",
    )
    assert changed is True

    second, changed = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override="/# Override",
    )

    assert changed is False
    assert second.id == first.id
    assert second.created_at == first.created_at
    assert second.updated_at == first.updated_at
    assert second.runtime_config == {"cline": {"provider": "provider-id-1", "model": "model-id-x"}}
    count = conn.execute(
        "select count(*) from openorc.workflow_role_bindings where workspace_id = %s and role = %s",
        (workspace_id, "reviewer"),
    ).fetchone()
    assert count is not None
    assert count[0] == 1


# --- configuration authority (issue #483) --------------------------------------


def test_protected_connection_round_trip_and_aggregate_deletion(
    conn: Connection[Any],
) -> None:
    """The representative #483 real-Postgres case: a wholly operator-configured
    Connection roundtrips with its protection fact, is referenced by a role
    binding, individual hard-deletion stays restricted, and the normal ordered
    Workspace aggregate deletion removes it without any Task purging."""
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    protected = connection_repositories.create_connection(
        pool,
        workspace_id=workspace_id,
        adapter=AdapterType("cline"),
        name="operator hub",
        safe_config={"repository_base": "/srv/openorc"},
        session_capacity=2,
        enabled=True,
        owner_editable=False,
    )
    loaded = connection_repositories.get_connection(pool, protected.id)
    assert loaded is not None
    assert loaded.owner_editable is False

    # The protected Connection is in ordinary use: a role binding routes to it.
    binding, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=protected.id,
        runtime_config=None,
        role_prompt_override=None,
    )
    assert binding.connection_id == protected.id

    # Individual hard deletion stays deliberately restrictive: a referenced
    # Connection is rejected even through the trusted path — history is never
    # cascaded away, and no Task purging is ever required. The expected
    # violation runs inside its own savepoint so the aborted statement never
    # poisons the surrounding test transaction.
    with pytest.raises(ForeignKeyViolation), conn.transaction():
        deletion_repositories.delete_connection(pool, protected.id)

    # The normal ordered Workspace aggregate machinery removes the binding and
    # the protected Connection together — the trusted post-withdrawal path.
    deleted_workspace = deletion_repositories.delete_workspace(pool, workspace_id)
    assert deleted_workspace is not None
    remaining = conn.execute(
        "select count(*) from openorc.connections where workspace_id = %s",
        (workspace_id,),
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 0
    remaining_bindings = conn.execute(
        "select count(*) from openorc.workflow_role_bindings where workspace_id = %s",
        (workspace_id,),
    )
    assert remaining_bindings is not None


def test_retired_connection_round_trip_and_invariants(conn: Connection[Any]) -> None:
    """The representative #486 real-Postgres case: trusted retirement of a
    referenced protected Connection preserves the row identity and its
    historical references, establishes the retired fact with its
    permanently-protected/disabled/credential-free invariants durably
    enforced, and the aggregate machinery can still remove the Workspace."""
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    pool = cast(DatabasePool, _SingleConnectionPool(conn))

    protected = connection_repositories.create_connection(
        pool,
        workspace_id=workspace_id,
        adapter=AdapterType("cline"),
        name="operator hub",
        safe_config={"repository_base": "/srv/openorc"},
        session_capacity=2,
        enabled=True,
        owner_editable=False,
    )
    # The protected Connection is in ordinary use: a role binding routes to it.
    binding, _ = connection_repositories.set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=protected.id,
        runtime_config=None,
        role_prompt_override=None,
    )
    assert binding.connection_id == protected.id

    # Trusted retirement: enabled=false, auth_reference=null, retired=true in
    # one atomic configuration change; the UUID, Workspace scope, protection
    # flag, and the historical role binding all survive.
    retired = connection_repositories.retire_connection(pool, protected.id)
    assert retired is not None
    assert retired.id == protected.id
    assert retired.workspace_id == workspace_id
    assert retired.retired is True
    assert retired.enabled is False
    assert retired.auth_reference is None
    assert retired.owner_editable is False
    binding_count = conn.execute(
        "select count(*) from openorc.workflow_role_bindings "
        "where workspace_id = %s and role = 'producer' and connection_id = %s",
        (workspace_id, protected.id),
    ).fetchone()
    assert binding_count is not None
    assert binding_count[0] == 1

    # Re-enablement is unrepresentable: the durable invariant constraint
    # rejects any later write that would make a retired row eligible again.
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            "update openorc.connections set enabled = true where id = %s",
            (protected.id,),
        )
    # Credential installation is equally unrepresentable.
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            "update openorc.connections set auth_reference = %s where id = %s",
            ("vault://openorc/connection-auth/abc", protected.id),
        )
    # Retirement applies only to protected subjects: an Owner-editable
    # Connection can never carry the retired fact.
    ordinary = connection_repositories.create_connection(
        pool,
        workspace_id=workspace_id,
        adapter=AdapterType("cline"),
        name="owner hub",
        session_capacity=2,
        enabled=True,
    )
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            "update openorc.connections set retired = true where id = %s",
            (ordinary.id,),
        )
    # The failed statements rolled back to savepoints: the durable state is
    # exactly the retired protected row and the untouched ordinary row.
    states = conn.execute(
        "select id, retired, enabled, auth_reference from openorc.connections "
        "where workspace_id = %s order by name",
        (workspace_id,),
    ).fetchall()
    assert [(row[1], row[2], row[3]) for row in states] == [
        (True, False, None),
        (False, True, None),
    ]

    # The aggregate machinery removes the Workspace including the retired
    # protected row — retirement released its protection against aggregate
    # deletion without any historical Task purging.
    deleted_workspace = deletion_repositories.delete_workspace(pool, workspace_id)
    assert deleted_workspace is not None
    remaining = conn.execute(
        "select count(*) from openorc.connections where workspace_id = %s",
        (workspace_id,),
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 0
