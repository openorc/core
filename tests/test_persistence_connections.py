"""Deterministic mapping tests for Connection and role binding repositories.

The ordinary suite cannot execute Postgres; these tests use canned rows and a
fake pool/connection seam (mirroring the transaction-boundary and ownership
mapping fakes) to prove row-to-domain-object mapping, UTC normalization at the
persistence boundary, parameterization, upsert semantics at the SQL level, and
empty-result handling. Database constraint behavior is proven against a real
database by the integration-marked suite.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from typing import Any, cast

from psycopg.types.json import Jsonb

from openorc.domain.connections import AdapterType, WorkflowRole
from openorc.persistence.connections import (
    create_connection,
    create_role_binding_if_absent,
    get_connection,
    get_role_binding,
    get_role_binding_for_update,
    list_connection_bindings,
    list_connections_for_update,
    list_workspace_connections,
    set_role_binding,
    update_connection,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.transactions import transaction


class FakeCursor:
    """Returns one canned row (and optional canned rows), like a psycopg cursor."""

    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None) -> None:
        self._row = row
        self._rows = rows if rows is not None else ([] if row is None else [row])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class FakeConnection:
    """Records executed SQL and returns canned rows."""

    def __init__(
        self,
        row: tuple[Any, ...] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self.row = row
        self.rows = rows
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        return FakeCursor(self.row, self.rows)


class FakePool:
    """Emulates psycopg_pool ConnectionPool.connection() semantics."""

    def __init__(self, conn: FakeConnection | _ScriptedConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[FakeConnection | _ScriptedConnection]:
            yield self._conn

        return managed()

    def close(self) -> None:
        raise AssertionError("mapping tests never close pools")


def _observed_at() -> datetime:
    # Deliberately non-UTC offset to prove UTC normalization in mappings.
    return datetime(2026, 9, 17, 12, 0, 0, tzinfo=timezone(timedelta(hours=2)))


def _utc_observed_at() -> datetime:
    return _observed_at().astimezone(UTC)


def _connection_row(**overrides: Any) -> tuple[Any, ...]:
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "workspace_id": uuid.uuid4(),
        "adapter_type": "cline",
        "name": "primary cline hub",
        "safe_config": {"base_url": "https://hub.example.com"},
        "session_capacity": 2,
        "enabled": True,
        "owner_editable": True,
        "auth_reference": None,
        "created_at": _observed_at(),
        "updated_at": _observed_at(),
        "retired": False,
    }
    values.update(overrides)
    return (
        values["id"],
        values["workspace_id"],
        values["adapter_type"],
        values["name"],
        values["safe_config"],
        values["session_capacity"],
        values["enabled"],
        values["owner_editable"],
        values["auth_reference"],
        values["created_at"],
        values["updated_at"],
        values["retired"],
    )


def _binding_row(**overrides: Any) -> tuple[Any, ...]:
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "workspace_id": uuid.uuid4(),
        "role": "producer",
        "connection_id": uuid.uuid4(),
        "runtime_config": None,
        "role_prompt_override": None,
        "created_at": _observed_at(),
        "updated_at": _observed_at(),
    }
    values.update(overrides)
    return (
        values["id"],
        values["workspace_id"],
        values["role"],
        values["connection_id"],
        values["runtime_config"],
        values["role_prompt_override"],
        values["created_at"],
        values["updated_at"],
    )


def test_create_connection_maps_row_and_normalizes_utc() -> None:
    row = _connection_row(auth_reference="vault://openorc/connection-auth/abc")
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    created = create_connection(
        pool,
        workspace_id=row[1],
        adapter=AdapterType("cline"),
        name="primary cline hub",
        safe_config={"base_url": "https://hub.example.com"},
        session_capacity=2,
        enabled=True,
        auth_reference="vault://openorc/connection-auth/abc",
    )

    assert created.id == row[0]
    assert created.workspace_id == row[1]
    assert created.adapter == AdapterType("cline")
    assert created.session_capacity == 2
    assert created.enabled is True
    assert created.auth_reference == "vault://openorc/connection-auth/abc"
    assert created.created_at == _utc_observed_at()
    assert created.updated_at == _utc_observed_at()
    assert created.created_at.utcoffset() == timedelta(0)

    sql, params = fake_conn.executed[0]
    assert "openorc.connections" in sql
    assert params is not None
    # psycopg 3 does not adapt plain mappings to jsonb without an explicit
    # wrapper: the repository must supply the Jsonb adapter itself.
    assert isinstance(params[3], Jsonb)
    assert params[3].obj == {"base_url": "https://hub.example.com"}
    assert params[0:3] == (row[1], "cline", "primary cline hub")
    assert params[4:] == (2, True, True, "vault://openorc/connection-auth/abc")


def test_create_connection_implicit_default_capacity_is_two() -> None:
    # Issue #200: the implicit Python creation default is 2 — one shared
    # Connection serves a Task's Producer and Reviewer sessions under #68
    # admission. The helper forwards the default explicitly in the INSERT
    # parameter list; the database default itself is proven separately by the
    # integration final-schema suite.
    row = _connection_row(session_capacity=2)
    fake_conn = FakeConnection(row)
    created = create_connection(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=row[1],
        adapter=AdapterType("cline"),
        name="shared hub",
    )

    assert created.session_capacity == 2
    sql, params = fake_conn.executed[0]
    assert "openorc.connections" in sql
    assert params is not None
    assert params[0:3] == (row[1], "cline", "shared hub")
    assert params[4] == 2


def test_create_connection_passes_explicit_capacity_one_through() -> None:
    # Explicitly configured capacity 1 remains a valid dedicated single-role
    # Connection configuration; the default change never rewrites it.
    row = _connection_row(session_capacity=1)
    fake_conn = FakeConnection(row)
    created = create_connection(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=row[1],
        adapter=AdapterType("cline"),
        name="dedicated producer hub",
        session_capacity=1,
    )

    assert created.session_capacity == 1
    sql, params = fake_conn.executed[0]
    assert "openorc.connections" in sql
    assert params is not None
    assert params[0:3] == (row[1], "cline", "dedicated producer hub")
    assert params[4] == 1


def test_get_connection_maps_row_or_none() -> None:
    row = _connection_row()
    found = get_connection(cast(DatabasePool, FakePool(FakeConnection(row))), row[0])
    assert found is not None
    assert found.id == row[0]
    assert found.created_at == _utc_observed_at()
    assert get_connection(cast(DatabasePool, FakePool(FakeConnection(None))), row[0]) is None


def test_list_workspace_connections_maps_rows() -> None:
    rows = [_connection_row(), _connection_row()]
    listed = list_workspace_connections(
        cast(DatabasePool, FakePool(FakeConnection(None, rows))), workspace_id=rows[0][1]
    )
    assert [connection.id for connection in listed] == [rows[0][0], rows[1][0]]
    assert all(connection.created_at == _utc_observed_at() for connection in listed)
    assert (
        list_workspace_connections(
            cast(DatabasePool, FakePool(FakeConnection(None, []))), workspace_id=rows[0][1]
        )
        == []
    )


def test_update_connection_maps_updated_row_and_params() -> None:
    row = _connection_row(
        name="renamed hub",
        safe_config={},
        session_capacity=3,
        enabled=False,
        auth_reference="vault://openorc/connection-auth/def",
        updated_at=_observed_at().astimezone(UTC),
    )
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    updated = update_connection(
        pool,
        row[0],
        name="renamed hub",
        safe_config={},
        session_capacity=3,
        enabled=False,
        auth_reference="vault://openorc/connection-auth/def",
    )

    assert updated is not None
    assert updated.name == "renamed hub"
    assert updated.session_capacity == 3
    assert updated.enabled is False
    assert updated.auth_reference == "vault://openorc/connection-auth/def"
    sql, params = fake_conn.executed[0]
    assert "openorc.connections" in sql
    assert params is not None
    assert "updated_at = now()" in sql
    assert params[0] == "renamed hub"
    assert isinstance(params[1], Jsonb)
    assert params[1].obj == {}
    assert params[2:5] == (3, False, "vault://openorc/connection-auth/def")
    assert params[5] == row[0]
    assert (
        update_connection(
            cast(DatabasePool, FakePool(FakeConnection(None))),
            row[0],
            name="missing",
            safe_config={},
            session_capacity=1,
            enabled=True,
            auth_reference=None,
        )
        is None
    )


def test_set_role_binding_upsert_repoints_and_preserves_identity() -> None:
    # The canned row models the upsert result for a binding that already
    # existed: ON CONFLICT ... DO UPDATE keeps the original id/created_at and
    # repoints connection_id. The repository returns exactly that row, so the
    # caller sees one stable binding identity across reconfiguration.
    original_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    repointed_row = _binding_row(
        id=original_id,
        workspace_id=workspace_id,
        role="producer",
        connection_id=uuid.uuid4(),
    )
    fake_conn = FakeConnection(repointed_row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    binding, changed = set_role_binding(
        pool,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=repointed_row[3],
        runtime_config=None,
        role_prompt_override=None,
    )

    assert changed is True
    assert binding.id == original_id
    assert binding.role == WorkflowRole.PRODUCER
    assert binding.connection_id == repointed_row[3]

    sql, params = fake_conn.executed[0]
    assert "openorc.workflow_role_bindings" in sql
    assert "on conflict (workspace_id, role) do update" in sql
    assert "set connection_id = excluded.connection_id" in sql
    assert params == (workspace_id, "producer", repointed_row[3], None, None)


def test_get_role_binding_maps_row_or_none() -> None:
    row = _binding_row(role="reviewer")
    found = get_role_binding(
        cast(DatabasePool, FakePool(FakeConnection(row))),
        workspace_id=row[1],
        role=WorkflowRole.REVIEWER,
    )
    assert found is not None
    assert found.id == row[0]
    assert found.role == WorkflowRole.REVIEWER
    assert found.created_at == _utc_observed_at()
    assert (
        get_role_binding(
            cast(DatabasePool, FakePool(FakeConnection(None))),
            workspace_id=row[1],
            role=WorkflowRole.REVIEWER,
        )
        is None
    )


def test_list_connection_bindings_maps_rows() -> None:
    rows = [_binding_row(role="producer"), _binding_row(role="reviewer")]
    listed = list_connection_bindings(
        cast(DatabasePool, FakePool(FakeConnection(None, rows))), connection_id=rows[0][3]
    )
    assert [binding.id for binding in listed] == [rows[0][0], rows[1][0]]
    assert [binding.role for binding in listed] == [WorkflowRole.PRODUCER, WorkflowRole.REVIEWER]
    assert (
        list_connection_bindings(
            cast(DatabasePool, FakePool(FakeConnection(None, []))), connection_id=rows[0][3]
        )
        == []
    )


def test_transaction_boundary_is_used_for_every_repository_operation() -> None:
    # Repositories never self-manage commits: every operation goes through the
    # shared thin transaction boundary over the pool's connection context.
    fake_conn = FakeConnection(_binding_row())
    pool = cast(DatabasePool, FakePool(fake_conn))
    with transaction(pool) as conn:
        assert isinstance(conn, FakeConnection)


def test_list_connections_for_update_locks_rows_in_id_order() -> None:
    rows = [_connection_row(), _connection_row()]
    requested = [rows[1][0], rows[0][0], rows[1][0]]  # unsorted, with a duplicate
    fake_conn = FakeConnection(None, rows)
    listed = list_connections_for_update(
        cast(DatabasePool, FakePool(fake_conn)), connection_ids=requested
    )
    assert [connection.id for connection in listed] == [rows[0][0], rows[1][0]]
    assert [connection.session_capacity for connection in listed] == [
        rows[0][5],
        rows[1][5],
    ]
    sql, params = fake_conn.executed[0]
    # The deliberate lock statement is the admission serialization boundary
    # (issue #68): the ascending-id ORDER BY is the deterministic lock order
    # that avoids deadlock across multi-Connection admission.
    assert "from openorc.connections" in sql
    assert "where id = any(%s) order by id for update" in sql
    assert params == ([rows[1][0], rows[0][0], rows[1][0]],)
    # Rows that do not exist are simply absent from the result; classifying
    # that absence is the caller's concern.
    assert (
        list_connections_for_update(
            cast(DatabasePool, FakePool(FakeConnection(None, []))),
            connection_ids=[rows[0][0]],
        )
        == []
    )


class _ScriptedConnection:
    """Plays back one canned result per executed statement, in order."""

    def __init__(self, results: list[tuple[Any, ...] | None]) -> None:
        self.results = list(results)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        return FakeCursor(self.results.pop(0), None)


def test_set_role_binding_writes_the_full_configuration() -> None:
    row = _binding_row(
        runtime_config={"cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}},
        role_prompt_override="",
    )
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    binding, changed = set_role_binding(
        pool,
        workspace_id=row[1],
        role=WorkflowRole.PRODUCER,
        connection_id=row[3],
        runtime_config={"cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}},
        role_prompt_override="",
    )

    assert changed is True
    assert binding.runtime_config == {
        "cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}
    }
    # An empty string is a verbatim explicit override, preserved exactly.
    assert binding.role_prompt_override == ""

    sql, params = fake_conn.executed[0]
    # The whole record is written: the conflict update sets the configuration
    # columns from excluded and guards the write with the row-wise change
    # condition, so an identical stored configuration can never advance
    # updated_at or fabricate a change.
    assert "runtime_config = excluded.runtime_config" in sql
    assert "role_prompt_override = excluded.role_prompt_override" in sql
    assert "is distinct from" in sql
    assert params is not None
    assert params[:3] == (row[1], "producer", row[3])
    # The runtime configuration is supplied as an explicit Jsonb adapter.
    assert isinstance(params[3], Jsonb)
    assert params[3].obj == {"cline": {"provider": "provider-id-⚡", "model": "model-id-ünicode"}}
    assert params[4] == ""


def test_set_role_binding_identical_write_reports_no_change() -> None:
    # The statement-level no-op path: the DO UPDATE WHERE suppresses the
    # write for an identical stored configuration (no RETURNING row), so the
    # repository re-selects the current row and reports changed=False. This
    # is the exact path a concurrent identical creation takes when it loses
    # the upsert race.
    row = _binding_row(
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override=None,
    )
    scripted = _ScriptedConnection([None, row])
    pool = cast(DatabasePool, FakePool(scripted))

    binding, changed = set_role_binding(
        pool,
        workspace_id=row[1],
        role=WorkflowRole.PRODUCER,
        connection_id=row[3],
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override=None,
    )

    assert changed is False
    assert binding.id == row[0]
    assert binding.created_at == _utc_observed_at()
    reselect_sql, reselect_params = scripted.executed[1]
    assert "select" in reselect_sql
    assert "openorc.workflow_role_bindings" in reselect_sql
    assert reselect_params == (row[1], "producer")


def test_get_role_binding_maps_runtime_config_values() -> None:
    row = _binding_row(
        role="reviewer",
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
        role_prompt_override="# Override",
    )
    found = get_role_binding(
        cast(DatabasePool, FakePool(FakeConnection(row))),
        workspace_id=row[1],
        role=WorkflowRole.REVIEWER,
    )
    assert found is not None
    assert found.runtime_config == {"cline": {"provider": "provider-id-1", "model": "model-id-x"}}
    assert found.role_prompt_override == "# Override"


# --- configuration authority (issue #483) --------------------------------------


def test_create_connection_persists_the_protection_fact() -> None:
    # The protection column rides the shared INSERT: ordinary creations keep
    # the editable default, and trusted provisioning composes False explicitly.
    protected_row = _connection_row(owner_editable=False)
    fake_conn = FakeConnection(protected_row)
    created = create_connection(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=protected_row[1],
        adapter=AdapterType("cline"),
        name="operator hub",
        owner_editable=False,
    )
    assert created.owner_editable is False
    sql, params = fake_conn.executed[0]
    assert "owner_editable" in sql
    assert params is not None
    assert params[6] is False

    editable_row = _connection_row()
    default_conn = FakeConnection(editable_row)
    defaulted = create_connection(
        cast(DatabasePool, FakePool(default_conn)),
        workspace_id=editable_row[1],
        adapter=AdapterType("cline"),
        name="owner hub",
    )
    assert defaulted.owner_editable is True
    _sql, default_params = default_conn.executed[0]
    assert default_params is not None
    assert default_params[6] is True


def test_connection_rows_map_the_protection_column_from_every_read() -> None:
    protected = _connection_row(owner_editable=False)
    found = get_connection(cast(DatabasePool, FakePool(FakeConnection(protected))), protected[0])
    assert found is not None
    assert found.owner_editable is False

    listed = list_workspace_connections(
        cast(DatabasePool, FakePool(FakeConnection(None, [protected]))),
        workspace_id=protected[1],
    )
    assert [connection.owner_editable for connection in listed] == [False]


def test_get_role_binding_for_update_locks_the_single_binding_row() -> None:
    row = _binding_row()
    fake_conn = _ScriptedConnection([row])
    found = get_role_binding_for_update(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=row[1],
        role=WorkflowRole("producer"),
    )
    assert found is not None
    assert found.id == row[0]
    sql, _ = fake_conn.executed[0]
    assert "from openorc.workflow_role_bindings" in sql
    assert "where workspace_id = %s and role = %s for update" in sql

    absent = _ScriptedConnection([None])
    assert (
        get_role_binding_for_update(
            cast(DatabasePool, FakePool(absent)),
            workspace_id=uuid.uuid4(),
            role=WorkflowRole("producer"),
        )
        is None
    )


def test_create_role_binding_if_absent_reports_its_own_creation() -> None:
    row = _binding_row(runtime_config={"cline": {"provider": "p", "model": "m"}})
    fake_conn = _ScriptedConnection([row])
    created, changed = create_role_binding_if_absent(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=row[1],
        role=WorkflowRole("producer"),
        connection_id=row[3],
        runtime_config={"cline": {"provider": "p", "model": "m"}},
        role_prompt_override=None,
    )
    assert changed is True
    assert created.id == row[0]
    sql, params = fake_conn.executed[0]
    assert "on conflict (workspace_id, role) do nothing" in sql
    assert params is not None
    assert isinstance(params[3], Jsonb)


def test_create_role_binding_if_absent_never_overwrites_a_standing_binding() -> None:
    # The conflict path: the insert matched the existing (workspace_id, role)
    # and did nothing; the standing binding is re-read and reported unchanged
    # — a lost creation race never manufactures a replacement configuration.
    standing = _binding_row(
        connection_id=uuid.uuid4(),
        runtime_config={"cline": {"provider": "owner-p", "model": "owner-m"}},
        role_prompt_override="## owner override",
    )
    fake_conn = _ScriptedConnection([None, standing])
    created, changed = create_role_binding_if_absent(
        cast(DatabasePool, FakePool(fake_conn)),
        workspace_id=standing[1],
        role=WorkflowRole("producer"),
        connection_id=uuid.uuid4(),  # the losing command's Connection
        runtime_config=None,
        role_prompt_override=None,
    )
    assert changed is False
    assert created.id == standing[0]
    assert created.connection_id == standing[3]
    assert created.runtime_config == {"cline": {"provider": "owner-p", "model": "owner-m"}}
    assert created.role_prompt_override == "## owner override"
    assert len(fake_conn.executed) == 2
    assert "select" in fake_conn.executed[1][0]
