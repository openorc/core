"""Deterministic tests for the administrative deletion services (issue #97).

The ordinary suite cannot execute Postgres: canned rows and a scripted fake
connection seam prove the fail-closed authorization composition (the
account-wide Owner-mutation barrier read first, then the #53 Workspace gate),
the atomic disconnect/hard-delete/purge/aggregate-deletion flows at the SQL
level, the Workspace-root lock ordering that keeps a child Connection from
entering the aggregate after the cleanup set is established, the typed
translation of the Phase 1 restrictive primitives, and that these paths make
zero GitHub/runtime adapter calls. Durable cascade/constraint behavior is
proven against a real Supabase branch by the integration-marked suite.
"""

from __future__ import annotations

import inspect
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from psycopg.errors import ForeignKeyViolation

from openorc.observability import CONNECTION_ID, OPERATION, WORKSPACE_ID, injected_tracer_source
from openorc.persistence import runtime_control_secrets
from openorc.persistence.pool import DatabasePool
from openorc.services import administrative_deletion
from openorc.services import mcp_event_subscriptions as _subscription_service_module
from openorc.services.connection_authority import TRUSTED_CONFIGURATION_AUTHORITY
from openorc.services.errors import AuthorizationError, ConflictError, NotFoundError
from openorc.services.mcp_event_subscriptions import (
    cleanup_workspace_subscription_secrets as _real_cleanup_workspace_subscription_secrets,
)
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 9, 22, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _record_subscription_cleanup(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """Record the #544 subscription-cleanup seams instead of scripting their
    durable SQL into every aggregate-deletion sequence (the real lifecycle
    is proven by the integration suite and the subscription service tests)."""
    import openorc.services.mcp_event_subscriptions as subscription_service

    calls: dict[str, list[Any]] = {"workspace": [], "task": []}

    def fake_workspace_cleanup(pool: Any, *, workspace_id: Any) -> int:
        calls["workspace"].append(workspace_id)
        return 0

    def fake_task_cleanup(pool: Any, *, task_id: Any) -> int:
        calls["task"].append(task_id)
        return 0

    monkeypatch.setattr(
        subscription_service,
        "cleanup_workspace_subscription_secrets",
        fake_workspace_cleanup,
    )
    monkeypatch.setattr(
        subscription_service,
        "cleanup_task_subscription_secrets",
        fake_task_cleanup,
    )
    return calls


_CREDENTIAL = "s3cr3t-credential-value"


class FakeCursor:
    """Returns one canned row (or canned rows), like a psycopg cursor."""

    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None = None):
        self._row = row
        self._rows = rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        if self._rows is None:
            return [] if self._row is None else [self._row]
        return self._rows


class ScriptedConnection:
    """Plays back canned statement results in order, recording executed SQL."""

    def __init__(self, results: list[tuple[Any, ...] | None | list[Any] | Exception]) -> None:
        self.results = list(results)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self.transaction_depth = 0

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        if isinstance(result, list):
            return FakeCursor(None, result)
        return FakeCursor(result)  # type: ignore[arg-type]

    @contextmanager
    def transaction(self) -> Iterator[None]:
        # Supports composed_transaction's outer transaction entry and the
        # nested repository scopes under it.
        self.transaction_depth += 1
        try:
            yield
        finally:
            self.transaction_depth -= 1


class FakePool:
    """Emulates psycopg_pool ConnectionPool.connection() semantics."""

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            yield self._conn

        return managed()

    def close(self) -> None:
        raise AssertionError("administrative deletion tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


def _guard_operational_row() -> tuple[Any, ...]:
    # The barrier read (issue #97) composes first in every flow: an
    # operational account carries the all-NULL attempt-state tuple.
    return (None, None, None)


def _ws_row(owner_profile_id: Any, workspace_id: Any = None) -> tuple[Any, ...]:
    return (
        workspace_id if workspace_id is not None else uuid.uuid4(),
        owner_profile_id,
        "platform",
        _OBSERVED,
        _OBSERVED,
        5,
        "",
        None,
    )


def _connection_row(
    workspace_id: Any,
    *,
    auth_reference: str | None = None,
    enabled: bool = True,
    owner_editable: bool = True,
    retired: bool = False,
) -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        workspace_id,
        "cline",
        "runtime",
        {},
        1,
        enabled,
        owner_editable,
        auth_reference,
        _OBSERVED,
        _OBSERVED,
        retired,
    )


def _project_row(workspace_id: Any) -> tuple[Any, ...]:
    return (uuid.uuid4(), workspace_id, "platform", _OBSERVED, _OBSERVED)


def _repository_row(workspace_id: Any, project_id: Any) -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        project_id,
        workspace_id,
        424242,
        "owner",
        "repo",
        "https://github.com/owner/repo",
        False,
        "main",
        _OBSERVED,
        _OBSERVED,
        None,
    )


def _task_row(workspace_id: Any, *, archived: bool) -> tuple[Any, ...]:
    return task_row(
        id=uuid.uuid4(),
        workspace_id=workspace_id,
        repository_id=uuid.uuid4(),
        github_issue_id=991001,
        github_issue_number=42,
        status="completed" if archived else "ready_to_plan",
        archived_at=_OBSERVED if archived else None,
        canonical_feature_branch="feature-branch",
        state_token=uuid.uuid4(),
        current_plan_revision_id=uuid.uuid4(),
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def test_disconnect_removes_the_vault_secret_and_disconnects_atomically() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    locked = _connection_row(workspace_id, auth_reference=reference)
    disconnected = _connection_row(workspace_id, auth_reference=None, enabled=False)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            (1,),
            disconnected,
        ]
    )

    result = administrative_deletion.disconnect_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
    )

    assert result.auth_reference is None
    assert result.enabled is False
    # One composed transaction: barrier read, ownership gate, row-locked
    # read, Vault secret deletion, then the disconnect mutation.
    sqls = [sql for sql, _ in conn.executed]
    assert "for key share" in sqls[0]
    assert "from openorc.workspaces where id = %s" in sqls[1]
    assert "from openorc.connections" in sqls[2] and "for update" in sqls[2]
    vault_sql, vault_params = conn.executed[3]
    assert vault_sql == "delete from vault.secrets where id = %s returning 1"
    assert vault_params == (secret_id,)
    disconnect_sql, disconnect_params = conn.executed[4]
    assert "update openorc.connections" in disconnect_sql
    assert "set enabled = false, auth_reference = null" in disconnect_sql
    assert disconnect_params == (locked[0],)


def test_disconnect_without_a_credential_disconnects_without_touching_vault() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id, auth_reference=None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            _connection_row(workspace_id, auth_reference=None, enabled=False),
        ]
    )

    result = administrative_deletion.disconnect_connection_credential(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
    )

    assert result.enabled is False
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert len(conn.executed) == 4


def test_disconnect_fails_closed_on_an_unrecognized_reference() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id, auth_reference="vault://openorc/connection-auth/abc")
    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), locked])

    with pytest.raises(ConflictError):
        administrative_deletion.disconnect_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
        )

    # Nothing was written: the unreconcilable reference aborts the cleanup.
    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_disconnect_fails_closed_on_a_dangling_reference() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
    )
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            None,  # Vault delete matched zero rows: dangling pointer.
        ]
    )

    with pytest.raises(ConflictError):
        administrative_deletion.disconnect_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
        )

    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_disconnect_fails_closed_for_missing_and_cross_workspace_connections() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()

    missing = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), None])
    with pytest.raises(NotFoundError):
        administrative_deletion.disconnect_connection_credential(
            _pool(missing),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=uuid.uuid4(),
        )
    assert len(missing.executed) == 3

    other = _connection_row(uuid.uuid4())
    cross = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), other])
    with pytest.raises(NotFoundError):
        administrative_deletion.disconnect_connection_credential(
            _pool(cross),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=other[0],
        )
    assert len(cross.executed) == 3


def test_hard_delete_runs_the_credential_cleanup_before_the_delete() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    locked = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(secret_id),
    )
    deleted = _connection_row(workspace_id, auth_reference=None, enabled=False)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            (1,),
            deleted,
            None,  # the forced-immediate constraint check statement
        ]
    )

    result = administrative_deletion.delete_connection_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=locked[0],
    )

    assert result.id == deleted[0]
    sqls = [sql for sql, _ in conn.executed]
    vault_index = next(index for index, sql in enumerate(sqls) if "vault.secrets" in sql)
    delete_index = next(
        index for index, sql in enumerate(sqls) if "delete from openorc.connections" in sql
    )
    assert vault_index < delete_index


def test_hard_delete_rejects_a_referenced_connection_preserving_history() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            ForeignKeyViolation("referenced"),
        ]
    )

    with pytest.raises(ConflictError, match="historical workflow state"):
        administrative_deletion.delete_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
        )


def test_purge_archived_task_record_purges_only_an_archived_attempt() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task = _task_row(workspace_id, archived=True)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id, workspace_id),
            task,  # require_workspace_task resolution
            task,  # purge's row-locked read
            None,  # current-pointer clear
            None,  # delete
        ]
    )

    purged = administrative_deletion.purge_archived_task_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        task_id=task[0],
    )

    assert purged.id == task[0]
    sqls = [sql for sql, _ in conn.executed]
    assert "for key share" in sqls[0]
    assert any("update openorc.tasks" in sql and "current_plan_revision_id" in sql for sql in sqls)
    assert any("delete from openorc.tasks" in sql for sql in sqls)
    # Internal-state deletion only: no GitHub/runtime statements exist.
    assert all("vault" not in sql for sql, _ in conn.executed)


def test_purge_rejects_a_current_task_as_a_conflict() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task = _task_row(workspace_id, archived=False)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id, workspace_id),
            task,
            task,  # purge's locked read sees a current (non-archived) Task
        ]
    )

    with pytest.raises(ConflictError, match="not archived"):
        administrative_deletion.purge_archived_task_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task[0],
        )


def test_purge_resolution_fails_closed_uniformly() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task = _task_row(workspace_id, archived=True)

    missing = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), None])
    with pytest.raises(NotFoundError):
        administrative_deletion.purge_archived_task_record(
            _pool(missing),
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task[0],
        )
    assert len(missing.executed) == 3

    other_task = _task_row(uuid.uuid4(), archived=True)
    cross = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), other_task])
    with pytest.raises(NotFoundError):
        administrative_deletion.purge_archived_task_record(
            _pool(cross),
            profile_id=profile_id,
            workspace_id=workspace_id,
            task_id=task[0],
        )


def test_delete_repository_record_scopes_to_the_authorized_workspace() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    repository = _repository_row(workspace_id, uuid.uuid4())
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id, workspace_id),
            repository,
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            repository,  # aggregate: repository delete returning
        ]
    )

    deleted = administrative_deletion.delete_repository_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        repository_id=repository[0],
    )

    assert deleted.id == repository[0]
    assert all("vault" not in sql for sql, _ in conn.executed)

    other_repository = _repository_row(uuid.uuid4(), uuid.uuid4())
    cross = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), other_repository])
    with pytest.raises(NotFoundError):
        administrative_deletion.delete_repository_record(
            _pool(cross),
            profile_id=profile_id,
            workspace_id=workspace_id,
            repository_id=repository[0],
        )


def test_delete_project_record_scopes_to_the_authorized_workspace() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    project = _project_row(workspace_id)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id, workspace_id),
            project,
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: repositories delete
            project,  # aggregate: project delete returning
        ]
    )

    deleted = administrative_deletion.delete_project_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        project_id=project[0],
    )

    assert deleted.id == project[0]
    assert all("vault" not in sql for sql, _ in conn.executed)

    other = _project_row(uuid.uuid4())
    cross = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), other])
    with pytest.raises(NotFoundError):
        administrative_deletion.delete_project_record(
            _pool(cross),
            profile_id=profile_id,
            workspace_id=workspace_id,
            project_id=project[0],
        )


def test_delete_workspace_record_cleans_every_referenced_vault_secret() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_a = uuid.uuid4()
    connection_a = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(secret_a),
    )
    connection_b = _connection_row(workspace_id, auth_reference=None)
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    deleted_workspace = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,  # Workspace root lock (re-validated under the lock)
            [connection_a, connection_b],  # locked enumeration (fetchall)
            (1,),  # Vault secret delete for connection_a
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: role bindings delete
            None,  # aggregate: connections delete
            None,  # aggregate: github installations delete (issue #57)
            deleted_workspace,  # aggregate: workspaces delete returning
        ]
    )

    deleted = administrative_deletion.delete_workspace_record(
        _pool(conn), profile_id=profile_id, workspace_id=workspace_id
    )

    assert deleted.id == workspace_id
    sqls = [sql for sql, _ in conn.executed]
    root_lock_index = next(
        index
        for index, sql in enumerate(sqls)
        if "from openorc.workspaces where id = %s for update" in sql
    )
    enumeration_index = next(
        index
        for index, sql in enumerate(sqls)
        if "from openorc.connections" in sql and "for update" in sql
    )
    vault_index = next(index for index, sql in enumerate(sqls) if "vault.secrets" in sql)
    aggregate_index = next(
        index for index, sql in enumerate(sqls) if "delete from openorc.workspaces" in sql
    )
    # The Workspace root is locked before the Connection enumeration, and the
    # referenced secret is cleaned before the aggregate delete.
    assert root_lock_index < enumeration_index < vault_index < aggregate_index
    vault_calls = [params for sql, params in conn.executed if "vault.secrets" in sql]
    assert vault_calls == [(secret_a,)]


def test_delete_workspace_with_zero_connections_still_locks_the_root() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    deleted_workspace = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,  # Workspace root lock
            [],  # zero Connections in the aggregate
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: role bindings delete
            None,  # aggregate: connections delete
            None,  # aggregate: github installations delete (issue #57)
            deleted_workspace,  # aggregate: workspaces delete returning
        ]
    )

    deleted = administrative_deletion.delete_workspace_record(
        _pool(conn), profile_id=profile_id, workspace_id=workspace_id
    )

    assert deleted.id == workspace_id
    sqls = [sql for sql, _ in conn.executed]
    root_lock_index = next(
        index
        for index, sql in enumerate(sqls)
        if "from openorc.workspaces where id = %s for update" in sql
    )
    aggregate_index = next(
        index for index, sql in enumerate(sqls) if "delete from openorc.workspaces" in sql
    )
    # Even with zero Connections the root lock precedes the aggregate delete:
    # a concurrent child INSERT cannot enter the aggregate after cleanup.
    assert root_lock_index < aggregate_index
    assert all("vault" not in sql for sql, _ in conn.executed)


def test_delete_workspace_resolution_fails_closed_uniformly() -> None:
    profile_id = uuid.uuid4()

    missing = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), None])
    with pytest.raises(NotFoundError):
        administrative_deletion.delete_workspace_record(
            _pool(missing), profile_id=profile_id, workspace_id=uuid.uuid4()
        )

    other_workspace = (uuid.uuid4(), uuid.uuid4(), "platform", _OBSERVED, _OBSERVED, 5, "", None)
    cross = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), other_workspace])
    with pytest.raises(NotFoundError):
        administrative_deletion.delete_workspace_record(
            _pool(cross), profile_id=profile_id, workspace_id=other_workspace[0]
        )


def test_every_deletion_flow_composes_the_account_barrier_first() -> None:
    # The Profile FOR KEY SHARE read is the FIRST lock acquisition of every
    # guarded mutation, before any subject-row lock (issue #97 ordering rule).
    source = inspect.getsource(administrative_deletion)
    for operation in (
        "disconnect_connection_credential",
        "delete_connection_record",
        "purge_archived_task_record",
        "delete_repository_record",
        "delete_project_record",
        "delete_workspace_record",
    ):
        operation_source = source.split(f"def {operation}(", 1)[1].split("\ndef ", 1)[0]
        first_guard = operation_source.index("require_account_operational(")
        subject_call = (
            operation_source.index("require_profile_workspace(")
            if "require_profile_workspace" in operation_source
            else -1
        )
        if subject_call == -1:
            subject_call = operation_source.index("require_workspace_")
        assert first_guard < subject_call


def test_aggregate_deletion_paths_import_no_github_or_runtime_adapters() -> None:
    # Zero GitHub/runtime adapter calls: the module importing no adapter is
    # the structural guarantee that ordinary aggregate deletion makes none.
    source = inspect.getsource(administrative_deletion)
    assert "openorc.adapters" not in source


def test_disconnect_opens_one_service_span_with_safe_attributes() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    locked = _connection_row(workspace_id)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            locked,
            _connection_row(workspace_id, auth_reference=None, enabled=False),
        ]
    )

    with injected_tracer_source(lambda name: provider.get_tracer(name)):
        administrative_deletion.disconnect_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=locked[0],
        )

    (exported,) = exporter.get_finished_spans()
    assert exported.name == "administrative_deletion.disconnect_connection_credential"
    attributes = exported.attributes
    assert attributes is not None
    assert attributes[OPERATION] == "administrative_deletion.disconnect_connection_credential"
    assert attributes[WORKSPACE_ID] == str(workspace_id)
    assert attributes[CONNECTION_ID] == str(locked[0])


def test_delete_workspace_opens_one_service_span_with_safe_attributes() -> None:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [],
            None,
            None,
            None,
            None,
            None,
            workspace_row,
        ]
    )

    with injected_tracer_source(lambda name: provider.get_tracer(name)):
        administrative_deletion.delete_workspace_record(
            _pool(conn), profile_id=profile_id, workspace_id=workspace_id
        )

    (exported,) = exporter.get_finished_spans()
    assert exported.name == "administrative_deletion.delete_workspace_record"
    attributes = exported.attributes
    assert attributes is not None
    assert attributes[OPERATION] == "administrative_deletion.delete_workspace_record"
    assert attributes[WORKSPACE_ID] == str(workspace_id)


# --- configuration authority (issue #483) --------------------------------------


_PROTECTED_MESSAGE = (
    "the connection is operator-configured and protected from workspace-owner modification"
)
_PROTECTED_WORKSPACE_MESSAGE = (
    "the workspace contains operator-protected connections; coordinate their "
    "withdrawal through the deployment's trusted cleanup path before deleting "
    "the workspace"
)


def test_disconnect_and_hard_delete_reject_a_protected_connection_before_any_effect() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    protected = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
        owner_editable=False,
    )

    disconnect_conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), protected])
    with pytest.raises(AuthorizationError) as disconnect_error:
        administrative_deletion.disconnect_connection_credential(
            _pool(disconnect_conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=protected[0],
        )
    assert str(disconnect_error.value) == _PROTECTED_MESSAGE
    assert len(disconnect_conn.executed) == 3
    assert all("vault.secrets" not in sql for sql, _ in disconnect_conn.executed)
    assert all("update openorc.connections" not in sql for sql, _ in disconnect_conn.executed)

    delete_conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), protected])
    with pytest.raises(AuthorizationError) as delete_error:
        administrative_deletion.delete_connection_record(
            _pool(delete_conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=protected[0],
        )
    assert str(delete_error.value) == _PROTECTED_MESSAGE
    assert len(delete_conn.executed) == 3
    assert all("vault.secrets" not in sql for sql, _ in delete_conn.executed)
    assert all("delete from openorc.connections" not in sql for sql, _ in delete_conn.executed)


def test_trusted_authority_withdraws_and_guard_deletes_a_protected_connection() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    protected = _connection_row(workspace_id, auth_reference=reference, owner_editable=False)
    withdrawn = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False
    )
    # The hard-delete primitive returns the deleted row: same identity.
    withdrawn = (protected[0],) + withdrawn[1:]

    withdraw_conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            protected,
            (1,),
            withdrawn,
        ]
    )
    result = administrative_deletion.disconnect_connection_credential(
        _pool(withdraw_conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=protected[0],
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )
    assert result.auth_reference is None
    assert result.enabled is False
    assert result.owner_editable is False
    vault_sql, vault_params = withdraw_conn.executed[3]
    assert vault_sql == "delete from vault.secrets where id = %s returning 1"
    assert vault_params == (secret_id,)

    delete_conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            protected,
            (1,),
            withdrawn,
            None,  # the forced-immediate constraint check statement
        ]
    )
    deleted = administrative_deletion.delete_connection_record(
        _pool(delete_conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=protected[0],
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )
    assert deleted.id == protected[0]
    # The restrictive historical-reference constraints still force immediate:
    # guarded trusted deletion removes only an unreferenced Connection.
    delete_sql, _ = delete_conn.executed[4]
    assert "delete from openorc.connections" in delete_sql
    assert "set constraints" in delete_conn.executed[5][0]


def test_workspace_deletion_fails_closed_on_a_protected_connection() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    protected = _connection_row(workspace_id, owner_editable=False)
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [protected],  # locked enumeration: one protected Connection
        ]
    )

    with pytest.raises(ConflictError) as exc_info:
        administrative_deletion.delete_workspace_record(
            _pool(conn), profile_id=profile_id, workspace_id=workspace_id
        )

    assert str(exc_info.value) == _PROTECTED_WORKSPACE_MESSAGE
    # Fail closed before any Vault effect or destructive write.
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("delete from openorc" not in sql for sql, _ in conn.executed)


def test_trusted_authority_deletes_a_workspace_containing_protected_connections() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    protected = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
        owner_editable=False,
    )
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    deleted_workspace = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [protected],
            (1,),  # Vault secret delete for the protected Connection
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: role bindings delete
            None,  # aggregate: connections delete
            None,  # aggregate: github installations delete
            deleted_workspace,
        ]
    )

    deleted = administrative_deletion.delete_workspace_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )

    assert deleted.id == workspace_id
    # Only the protection guard was waived: the ordinary ordered aggregate
    # machinery (root lock, cleanup, ordered deletes) ran unchanged.
    sqls = [sql for sql, _ in conn.executed]
    root_lock_index = next(
        index for index, sql in enumerate(sqls) if "for update" in sql and "workspaces" in sql
    )
    aggregate_index = next(
        index for index, sql in enumerate(sqls) if "delete from openorc.workspaces" in sql
    )
    assert root_lock_index < aggregate_index


# --- connection retirement (issue #486) -----------------------------------------


_RETIRED_MESSAGE = "the connection is permanently retired and cannot be modified or reused"
_RETIREMENT_TRUSTED_ONLY_MESSAGE = (
    "connection retirement is performed only by the deployment's trusted configuration authority"
)


def test_trusted_retirement_removes_the_vault_secret_and_retires_atomically() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    secret_id = uuid.uuid4()
    reference = runtime_control_secrets.encode_connection_auth_reference(secret_id)
    protected = _connection_row(workspace_id, auth_reference=reference, owner_editable=False)
    retired = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False, retired=True
    )
    # The retirement primitive returns the retired row: same identity.
    retired = (protected[0],) + retired[1:]

    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            protected,
            (1,),  # Vault secret delete for the referenced credential
            retired,
        ]
    )
    result = administrative_deletion.retire_connection_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=protected[0],
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )

    assert result.id == protected[0]
    assert result.workspace_id == workspace_id
    assert result.retired is True
    assert result.enabled is False
    assert result.auth_reference is None
    assert result.owner_editable is False
    vault_sql, vault_params = conn.executed[3]
    assert vault_sql == "delete from vault.secrets where id = %s returning 1"
    assert vault_params == (secret_id,)
    retire_sql, retire_params = conn.executed[4]
    assert "update openorc.connections" in retire_sql
    assert "retired = true" in retire_sql
    assert "enabled = false" in retire_sql
    assert "auth_reference = null" in retire_sql
    assert retire_params == (protected[0],)
    # No historical-reference or session deletion of any kind.
    assert all("workflow_role_bindings" not in sql for sql, _ in conn.executed)
    assert all("task_agent_sessions" not in sql for sql, _ in conn.executed)


def test_retirement_of_an_already_retired_subject_is_an_idempotent_success() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False, retired=True
    )
    connection_id = retired[0]

    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), retired])
    result = administrative_deletion.retire_connection_record(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        connection_id=connection_id,
        authority=TRUSTED_CONFIGURATION_AUTHORITY,
    )

    assert result.id == connection_id
    assert result.retired is True
    # The locked read is the honest idempotent result: no Vault effect and no
    # further persistence mutation.
    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_retirement_refuses_a_non_protected_subject_before_any_effect() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    ordinary = _connection_row(workspace_id)

    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), ordinary])
    with pytest.raises(ConflictError, match="operator-configured connection can be retired"):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=ordinary[0],
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )

    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_retirement_refuses_every_non_trusted_authority_before_any_effect() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    protected = _connection_row(workspace_id, owner_editable=False)

    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), protected])
    with pytest.raises(AuthorizationError, match="trusted configuration authority"):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=protected[0],
        )

    assert len(conn.executed) == 3
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_retirement_fails_closed_on_an_unrecognized_or_dangling_reference() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    malformed = _connection_row(
        workspace_id, auth_reference="not-a-v1-reference", owner_editable=False
    )

    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), malformed])
    with pytest.raises(ConflictError, match="not a recognized v1 reference"):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=malformed[0],
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
    # Fail closed: no retirement write, nothing partial commits.
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)

    secret_id = uuid.uuid4()
    dangling = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(secret_id),
        owner_editable=False,
    )
    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), dangling, None])
    with pytest.raises(ConflictError, match="does not point at an existing secret"):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=dangling[0],
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_retirement_fails_closed_for_missing_and_cross_workspace_connections() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()

    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), None])
    with pytest.raises(NotFoundError):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=uuid.uuid4(),
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )

    foreign = _connection_row(uuid.uuid4(), owner_editable=False)
    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), foreign])
    with pytest.raises(NotFoundError):
        administrative_deletion.retire_connection_record(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=foreign[0],
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )


def test_disconnect_refuses_a_retired_connection_after_the_protection_guard() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False, retired=True
    )

    # The established protected-connection authority guard answers an
    # unauthorized Owner disconnect first (issue #483 ordering preserved).
    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), retired])
    with pytest.raises(AuthorizationError) as owner_error:
        administrative_deletion.disconnect_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=retired[0],
        )
    assert str(owner_error.value) == _PROTECTED_MESSAGE
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)

    # Retirement supersedes disconnect even for the trusted configuration
    # authority: the idempotent retirement operation is the only re-entry.
    conn = ScriptedConnection([_guard_operational_row(), _ws_row(profile_id), retired])
    with pytest.raises(ConflictError) as trusted_error:
        administrative_deletion.disconnect_connection_credential(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=retired[0],
            authority=TRUSTED_CONFIGURATION_AUTHORITY,
        )
    assert str(trusted_error.value) == _RETIRED_MESSAGE
    assert all("update openorc.connections" not in sql for sql, _ in conn.executed)


def test_workspace_deletion_allows_a_retired_protected_connection() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False, retired=True
    )
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    deleted_workspace = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [retired],
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: role bindings delete
            None,  # aggregate: connections delete
            None,  # aggregate: github installations delete
            deleted_workspace,
        ]
    )

    deleted = administrative_deletion.delete_workspace_record(
        _pool(conn), profile_id=profile_id, workspace_id=workspace_id
    )

    assert deleted.id == workspace_id
    # A retired protected Connection no longer blocks the ordinary aggregate
    # machinery (issue #486): no typed protection conflict was raised, and
    # the ordered deletion ran unchanged. The retired row carries no
    # credential, so no Vault effect exists at all.
    assert all("vault" not in sql for sql, _ in conn.executed)
    sqls = [sql for sql, _ in conn.executed]
    assert any("delete from openorc.workspaces" in sql for sql in sqls)


def test_workspace_deletion_still_blocks_mixed_retired_and_non_retired_protected() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    retired = _connection_row(
        workspace_id, auth_reference=None, enabled=False, owner_editable=False, retired=True
    )
    active_protected = _connection_row(
        workspace_id,
        auth_reference=runtime_control_secrets.encode_connection_auth_reference(uuid.uuid4()),
        owner_editable=False,
    )
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [retired, active_protected],
        ]
    )

    with pytest.raises(ConflictError) as exc_info:
        administrative_deletion.delete_workspace_record(
            _pool(conn), profile_id=profile_id, workspace_id=workspace_id
        )

    assert str(exc_info.value) == _PROTECTED_WORKSPACE_MESSAGE
    # Fail closed before any Vault effect or destructive write.
    assert all("vault" not in sql for sql, _ in conn.executed)
    assert all("delete from openorc" not in sql for sql, _ in conn.executed)


def test_workspace_record_deletion_composes_the_subscription_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #544 subscription secrets are cleaned up inside the aggregate
    composition, before the Workspace cascade (issue #544): the real cleanup
    seam runs here with no subscriptions present, ordered before the
    aggregate delete."""
    subscription_service = _subscription_service_module

    # The autouse fixture stubs the cleanup seam for the sequence-scripted
    # tests; this test restores the real seam and records its enumeration
    # one level down instead.
    monkeypatch.setattr(
        subscription_service,
        "cleanup_workspace_subscription_secrets",
        _real_cleanup_workspace_subscription_secrets,
    )
    enumerated: list[Any] = []

    real_list_for_workspace = subscription_service.list_for_workspace

    def recording_list_for_workspace(pool: Any, *, workspace_id: Any) -> list[Any]:
        enumerated.append(workspace_id)
        return real_list_for_workspace(pool, workspace_id=workspace_id)

    monkeypatch.setattr(subscription_service, "list_for_workspace", recording_list_for_workspace)

    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    workspace_row = (workspace_id, profile_id, "platform", _OBSERVED, _OBSERVED, 5, "", None)
    conn = ScriptedConnection(
        [
            _guard_operational_row(),
            _ws_row(profile_id),
            workspace_row,
            [],  # zero Connections in the aggregate
            [],  # zero MCP event subscriptions to clean (issue #544 seam)
            None,  # aggregate: tasks pointer clear
            None,  # aggregate: tasks delete
            None,  # aggregate: role bindings delete
            None,  # aggregate: connections delete
            None,  # aggregate: github installations delete (issue #57)
            workspace_row,  # aggregate: workspaces delete returning
        ]
    )

    administrative_deletion.delete_workspace_record(
        _pool(conn), profile_id=profile_id, workspace_id=workspace_id
    )

    assert enumerated == [workspace_id]
    sqls = [sql for sql, _ in conn.executed]
    cleanup_index = next(
        index for index, sql in enumerate(sqls) if "from openorc.mcp_event_subscriptions" in sql
    )
    aggregate_index = next(
        index for index, sql in enumerate(sqls) if "delete from openorc.workspaces" in sql
    )
    assert cleanup_index < aggregate_index
