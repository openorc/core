"""Deterministic tests for the role-binding configuration service (issue #162).

The ordinary suite cannot execute Postgres: canned rows and a scripted fake
connection seam prove the ownership-gated configuration flows — ownership
established by the shared Workspace resolvers for reads and mutations alike
(uniform fail-closed not-found for missing/foreign Workspaces), the
statement-level change fact, the audit coordination (a
``WORKSPACE_CONFIGURATION_CHANGED`` event carrying setting+role context only,
recorded inside the same composed transaction for actual changes including
initial creation, and never for a no-op), the runtime_config command
validation before persistence (canonical mapping form at command shape, the
adapter-specific contract after the exact Workspace/Connection authorization),
the verbatim role-prompt override (any non-NULL string, including empty,
stored verbatim; explicit reset to NULL), and the non-interference contract:
no statement touches ``task_agent_sessions``, so a configuration edit can
never rewrite an initialized ``TaskAgentSession`` or its historical effective
snapshot. Database constraints and the real all-or-nothing rollback are
proven by the integration-marked suite.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from psycopg import errors as psycopg_errors

from openorc.domain.connections import WorkflowRole
from openorc.persistence.pool import DatabasePool
from openorc.services import role_binding_configuration
from openorc.services.errors import (
    AuthorizationError,
    ConflictError,
    InvalidCommandError,
    NotFoundError,
)

_OBSERVED = datetime(2026, 10, 9, 12, 0, 0, tzinfo=UTC)

# The account-deletion Owner-mutation barrier (issue #97) composes as the
# FIRST database read of the mutation flow; the scripted result row for an
# operational account carries the all-NULL attempt-state tuple. The read
# flow composes no barrier.
_GUARD_OPERATIONAL_ROW = (None, None, None)

# The adapter-specific runtime configuration of the sole v1 adapter (the
# authoritative Cline shape; issue #433).
_CLINE_CONFIG = {"cline": {"provider": "provider-id-1", "model": "model-id-x"}}


class FakeCursor:
    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self._row = row

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row


class ScriptedConnection:
    """Plays back canned statement results in order, recording executed SQL."""

    def __init__(self, results: list[tuple[Any, ...] | None | Exception]) -> None:
        self.results = list(results)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return FakeCursor(result)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        # Supports composed_transaction's outer transaction entry and the
        # nested repository scopes under it.
        yield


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
        raise AssertionError("configuration tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


def _ws_row(owner_profile_id: Any) -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        owner_profile_id,
        "platform",
        _OBSERVED,
        _OBSERVED,
        5,
        "",
        None,
    )


def _connection_row(*, workspace_id: Any, retired: bool = False) -> tuple[Any, ...]:
    """A canned Connection row (the #433 adapter-compatibility read)."""
    return (
        uuid.uuid4(),
        workspace_id,
        "cline",
        "Primary Cline",
        {},
        2,
        True,
        True,
        None,
        _OBSERVED,
        _OBSERVED,
        retired,
    )


def _binding_row(
    *,
    workspace_id: Any,
    role: str = "producer",
    connection_id: Any = None,
    runtime_config: dict[str, Any] | None = None,
    role_prompt_override: str | None = None,
    binding_id: Any = None,
) -> tuple[Any, ...]:
    return (
        binding_id or uuid.uuid4(),
        workspace_id,
        role,
        connection_id or uuid.uuid4(),
        runtime_config,
        role_prompt_override,
        _OBSERVED,
        _OBSERVED,
    )


def _event_row(
    *,
    actor_type: str = "owner",
    actor_id: str | None,
    context: dict[str, object] | None = None,
) -> tuple[Any, ...]:
    """A canned ``record_workflow_event`` INSERT ... RETURNING row."""
    return (
        uuid.uuid4(),
        uuid.uuid4(),
        None,
        "workspace_configuration_changed",
        actor_type,
        actor_id,
        "workspace",
        uuid.uuid4(),
        context or {},
        _OBSERVED,
    )


def test_get_role_binding_configuration_is_ownership_gated() -> None:
    profile_id = uuid.uuid4()
    workspace = _ws_row(profile_id)
    workspace_id = workspace[0]
    binding = _binding_row(workspace_id=workspace_id, role="producer")

    loaded = role_binding_configuration.get_role_binding_configuration(
        _pool(ScriptedConnection([workspace, binding])),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
    )
    assert loaded.id == binding[0]
    assert loaded.runtime_config is None
    assert loaded.role_prompt_override is None

    # Authentication does not establish Workspace access: another Profile's
    # Workspace (foreign-owned and missing alike) is uniformly not found.
    with pytest.raises(NotFoundError):
        role_binding_configuration.get_role_binding_configuration(
            _pool(ScriptedConnection([_ws_row(uuid.uuid4())])),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
        )

    # A missing binding is uniformly not found (never invented).
    with pytest.raises(NotFoundError):
        role_binding_configuration.get_role_binding_configuration(
            _pool(ScriptedConnection([_ws_row(profile_id), None])),
            profile_id=profile_id,
            workspace_id=uuid.uuid4(),
            role=WorkflowRole.REVIEWER,
        )


def test_set_role_binding_configuration_creates_and_records_the_change() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    created = _binding_row(
        workspace_id=workspace_id,
        role="producer",
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="/# Producer override",
    )
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            created,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="/# Producer override",
    )

    assert result.changed is True
    assert result.binding.id == created[0]
    assert result.binding.runtime_config == _CLINE_CONFIG
    assert result.binding.role_prompt_override == "/# Producer override"

    upsert_sql, upsert_params = conn.executed[3]
    assert "insert into openorc.workflow_role_bindings" in upsert_sql
    assert upsert_params is not None
    assert upsert_params[:3] == (workspace_id, "producer", connection_id)
    assert upsert_params[3].obj == _CLINE_CONFIG
    assert upsert_params[4] == "/# Producer override"

    # Initial creation is an actual change: the coordinated event rides the
    # same composed transaction. Workspace-scoped, subject the Workspace,
    # OWNER actor carrying the authenticated Profile UUID, context only the
    # setting and role.
    event_sql, event_params = conn.executed[4]
    assert "insert into openorc.workflow_events" in event_sql
    assert event_params is not None
    assert event_params[0] == workspace_id
    assert event_params[1] is None
    assert event_params[2] == "workspace_configuration_changed"
    assert event_params[3] == "owner"
    assert event_params[4] == str(profile_id)
    assert event_params[5] == "workspace"
    assert event_params[6] == workspace_id
    assert event_params[7].obj == {
        "setting": "workflow_role_binding",
        "role": "producer",
    }

    # The Owner's runtime configuration values and role-prompt prose are
    # never copied into the event: no value appears in the event statement
    # or its parameters.
    event_sql, event_params = conn.executed[4]
    assert "provider-id-1" not in event_sql
    assert "/# Producer override" not in event_sql
    assert "provider-id-1" not in repr(event_params)
    assert "/# Producer override" not in repr(event_params)


def test_set_role_binding_configuration_updates_in_place_and_can_clear() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    updated = _binding_row(
        binding_id=uuid.uuid4(),
        workspace_id=workspace_id,
        role="reviewer",
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
    )
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            updated,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
    )

    assert result.changed is True
    # The full record is written; a None override is the explicit reset (the
    # shipped default resumes on the next runtime construction).
    assert result.binding.runtime_config == _CLINE_CONFIG
    assert result.binding.role_prompt_override is None
    _upsert_sql, upsert_params = conn.executed[3]
    assert upsert_params is not None
    assert upsert_params[-1] is None
    _sql, event_params = conn.executed[4]
    assert event_params is not None
    assert event_params[7].obj == {
        "setting": "workflow_role_binding",
        "role": "reviewer",
    }


def test_set_role_binding_configuration_explicit_null_is_the_unconfigured_state() -> None:
    # Whole-record semantics (issue #433): runtime_config=None in a PUT is
    # the explicit unconfigured state, persisted as SQL NULL. Such a binding
    # remains valid configuration state that cannot construct a session.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    updated = _binding_row(
        binding_id=uuid.uuid4(),
        workspace_id=workspace_id,
        role="producer",
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override="# Producer override",
    )
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            updated,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=None,
        role_prompt_override="# Producer override",
    )

    assert result.changed is True
    assert result.binding.runtime_config is None
    _upsert_sql, upsert_params = conn.executed[3]
    assert upsert_params is not None
    assert upsert_params[3] is None


def test_set_role_binding_configuration_round_trips_independent_reasoning_effort() -> None:
    # The optional reasoning-effort preference (issue #435) rides the same
    # #433 whole-record flow: the effort round-trips with the pair, an unset
    # (null) effort canonicalizes to the pair-only omission, and a same-value
    # write with an explicit null effort stays a no-op against a pair-only
    # stored configuration.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    producer_config = {
        "cline": {
            "provider": "provider-id-1",
            "model": "model-id-x",
            "reasoning_effort": "high",
        }
    }
    created = _binding_row(
        workspace_id=workspace_id,
        role="producer",
        connection_id=connection_id,
        runtime_config=dict(producer_config),
    )
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            created,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=dict(producer_config),
        role_prompt_override=None,
    )

    assert result.changed is True
    assert result.binding.runtime_config == producer_config
    # The canonical mapping stores the selected effort with the pair.
    _sql, upsert_params = conn.executed[3]
    assert upsert_params is not None
    assert upsert_params[3].obj == producer_config

    # An identical re-write is the canonical no-op: same-value writes stay
    # no-ops and no event is recorded.
    replay = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            None,  # suppressed upsert: the stored configuration is identical
            created,
        ]
    )
    replayed = role_binding_configuration.set_role_binding_configuration(
        _pool(replay),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=dict(producer_config),
        role_prompt_override=None,
    )
    assert replayed.changed is False
    assert all("insert into openorc.workflow_events" not in sql for sql, _ in replay.executed)

    # An explicit null effort over a pair-only stored configuration is also
    # the canonical no-op: absent and null are equivalent (issue #435).
    pair_only = _binding_row(
        workspace_id=workspace_id,
        role="producer",
        connection_id=connection_id,
        runtime_config={"cline": {"provider": "provider-id-1", "model": "model-id-x"}},
    )
    unset = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            None,  # suppressed upsert: null canonicalizes to the stored omission
            pair_only,
        ]
    )
    cleared = role_binding_configuration.set_role_binding_configuration(
        _pool(unset),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config={
            "cline": {
                "provider": "provider-id-1",
                "model": "model-id-x",
                "reasoning_effort": None,
            }
        },
        role_prompt_override=None,
    )
    assert cleared.changed is False
    assert cleared.binding.runtime_config == {
        "cline": {"provider": "provider-id-1", "model": "model-id-x"}
    }


def test_set_role_binding_configuration_identical_write_is_a_no_op() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    current = _binding_row(
        workspace_id=workspace_id,
        role="producer",
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="   ",
    )
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            None,  # suppressed upsert: the stored configuration is identical
            current,  # the re-selected current row
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="   ",
    )

    assert result.changed is False
    assert result.binding.id == current[0]
    assert result.binding.updated_at == current[7]
    # A no-op write records no event and attempts no event insert.
    assert len(conn.executed) == 5
    assert all("insert into openorc.workflow_events" not in sql for sql, _ in conn.executed)
    # The reported state comes from the honest re-select, not from the
    # suppressed upsert.
    assert "select" in conn.executed[4][0]


def test_set_role_binding_configuration_rejects_invalid_commands() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    conn = ScriptedConnection([])

    def update(**overrides: Any) -> None:
        command: dict[str, Any] = {
            "profile_id": profile_id,
            "workspace_id": workspace_id,
            "role": WorkflowRole.PRODUCER,
            "connection_id": uuid.uuid4(),
            "runtime_config": None,
            "role_prompt_override": None,
        }
        command.update(overrides)
        role_binding_configuration.set_role_binding_configuration(_pool(conn), **command)

    # The runtime configuration is None (unconfigured) or a canonical JSON
    # object mapping.
    with pytest.raises(InvalidCommandError):
        update(runtime_config="cline")
    with pytest.raises(InvalidCommandError):
        update(runtime_config=1)
    with pytest.raises(InvalidCommandError):
        update(runtime_config=["cline"])
    with pytest.raises(InvalidCommandError):
        update(runtime_config={1: "x"})  # type: ignore[dict-item]
    with pytest.raises(InvalidCommandError):
        update(runtime_config={"cline": {"provider": "p", "model": "m"}, "bad": object()})  # type: ignore[dict-item]
    # The override is a string or null; any other type is not a command —
    # validated independently of whether the runtime configuration is
    # configured (review of #434), so a configured runtime value can never
    # carry an invalid override past command shape.
    with pytest.raises(InvalidCommandError):
        update(role_prompt_override=123)
    with pytest.raises(InvalidCommandError):
        update(runtime_config=dict(_CLINE_CONFIG), role_prompt_override=123)
    with pytest.raises(InvalidCommandError):
        update(runtime_config=dict(_CLINE_CONFIG), role_prompt_override=["# not prose"])
    # Malformed identities and roles are invalid commands, never a
    # best-effort interpretation.
    with pytest.raises(InvalidCommandError):
        update(connection_id="not-a-uuid")  # type: ignore[arg-type]
    with pytest.raises(InvalidCommandError):
        update(role="navigator")  # type: ignore[arg-type]

    # Invalid commands never reach authorization or persistence.
    assert conn.executed == []


def test_set_role_binding_configuration_rejects_incompatible_adapter_configuration() -> None:
    # The concrete field rules are validated through the addressed
    # Connection's adapter-specific contract AFTER the exact
    # Workspace/Connection authorization (issue #433): the canonical mapping
    # form passes command shape, and the Cline schema rejects incomplete
    # pairs, blank members, and unknown fields before any persistence.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    for bad in (
        {"cline": {"provider": "provider-id-only"}},
        {"cline": {"model": "model-id-only"}},
        {"cline": {"provider": "   ", "model": "model-id-x"}},
        {"cline": {"provider": 1, "model": "model-id-x"}},
        {"cline": {"provider": "p", "model": "m", "extra": 1}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": "ultra"}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": 1}},
        {"cline": {"provider": "p", "model": "m"}, "unknown": {}},
        {"other": {"provider": "p", "model": "m"}},
        {},
    ):
        scripted = ScriptedConnection(
            [
                _GUARD_OPERATIONAL_ROW,
                _ws_row(profile_id),
                _connection_row(workspace_id=workspace_id),
            ]
        )
        with pytest.raises(InvalidCommandError):
            role_binding_configuration.set_role_binding_configuration(
                _pool(scripted),
                profile_id=profile_id,
                workspace_id=workspace_id,
                role=WorkflowRole.PRODUCER,
                connection_id=uuid.uuid4(),
                runtime_config=bad,
                role_prompt_override=None,
            )

        # The rejections happened after the authorized Workspace/Connection
        # read and before any binding write or event.
        assert len(scripted.executed) == 3
        assert all(
            "insert into openorc.workflow_role_bindings" not in sql for sql, _ in scripted.executed
        )
        assert all("insert into openorc.workflow_events" not in sql for sql, _ in scripted.executed)


def test_set_role_binding_configuration_fails_closed_for_foreign_connections() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=uuid.uuid4()),  # a foreign Workspace's Connection
            psycopg_errors.ForeignKeyViolation("foreign key violation"),
        ]
    )

    with pytest.raises(NotFoundError):
        role_binding_configuration.set_role_binding_configuration(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=uuid.uuid4(),
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )

    # The barriers ran and the cross-Workspace Connection was classified into
    # the uniform not-found outcome: no probing oracle, no event.
    assert len(conn.executed) == 3
    assert all("insert into openorc.workflow_events" not in sql for sql, _ in conn.executed)

    # A composite-foreign-key rejection from the upsert itself (a raced
    # Connection change) classifies identically.
    raced = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            psycopg_errors.ForeignKeyViolation("foreign key violation"),
        ]
    )
    with pytest.raises(NotFoundError):
        role_binding_configuration.set_role_binding_configuration(
            _pool(raced),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=uuid.uuid4(),
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )
    assert len(raced.executed) == 4


def test_set_role_binding_configuration_fails_closed_for_non_owners() -> None:
    profile_id = uuid.uuid4()
    conn = ScriptedConnection([_GUARD_OPERATIONAL_ROW, _ws_row(uuid.uuid4())])

    with pytest.raises(NotFoundError):
        role_binding_configuration.set_role_binding_configuration(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=uuid.uuid4(),
            role=WorkflowRole.PRODUCER,
            connection_id=uuid.uuid4(),
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )

    # The barrier and ownership-gate reads ran: neither the write nor any
    # event insert.
    assert len(conn.executed) == 2
    assert all("insert into openorc.workflow_events" not in sql for sql, _ in conn.executed)


def test_set_role_binding_configuration_event_failure_rolls_back() -> None:
    """A failed event insertion propagates — the change never stands alone."""
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    updated = _binding_row(workspace_id=workspace_id, role="producer")
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            updated,
            RuntimeError("event insertion failed"),
        ]
    )

    with pytest.raises(RuntimeError, match="event insertion failed"):
        role_binding_configuration.set_role_binding_configuration(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=uuid.uuid4(),
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )

    assert "insert into openorc.workflow_events" in conn.executed[4][0]


def test_configuration_edits_never_touch_task_agent_sessions() -> None:
    # The non-interference contract (issue #162): a role-binding
    # configuration edit is live Workspace configuration. It can never
    # rewrite an initialized TaskAgentSession, its admitted Connection
    # boundary, or its historical effective configuration snapshot — the
    # whole composed flow contains no task_agent_sessions statement.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    updated = _binding_row(workspace_id=workspace_id, role="producer")
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            updated,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    role_binding_configuration.set_role_binding_configuration(
        _pool(conn),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=uuid.uuid4(),
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
    )

    for sql, _params in conn.executed:
        assert "task_agent_sessions" not in sql


# --- configuration authority (issue #483) --------------------------------------


def test_set_role_binding_configuration_rejects_restricted_routing_changes() -> None:
    # Restricted routing (issue #483): creating a binding and changing the
    # routed Connection are forbidden; the route check is serialized with
    # the write through the row-locked binding read.
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    provisioned_connection_id = uuid.uuid4()
    other_connection_id = uuid.uuid4()

    # No binding exists: Owner creation is forbidden, nothing is written.
    absent = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            None,  # row-locked binding read: absent
        ]
    )
    with pytest.raises(AuthorizationError) as absent_error:
        role_binding_configuration.set_role_binding_configuration(
            _pool(absent),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=provisioned_connection_id,
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
            routing_restricted=True,
        )
    assert "role routing" in str(absent_error.value)
    assert len(absent.executed) == 4
    assert all(
        "insert into openorc.workflow_role_bindings" not in sql for sql, _ in absent.executed
    )

    # A binding routed elsewhere: changing its Connection is forbidden.
    foreign_routed = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            _binding_row(
                workspace_id=workspace_id,
                connection_id=provisioned_connection_id,
                runtime_config=dict(_CLINE_CONFIG),
                role_prompt_override="## kept",
            ),
        ]
    )
    with pytest.raises(AuthorizationError):
        role_binding_configuration.set_role_binding_configuration(
            _pool(foreign_routed),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=other_connection_id,
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
            routing_restricted=True,
        )
    assert all(
        "insert into openorc.workflow_role_bindings" not in sql
        for sql, _ in foreign_routed.executed
    )


def test_set_role_binding_configuration_allows_a_same_route_restricted_put() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    provisioned_connection_id = uuid.uuid4()
    updated = _binding_row(
        workspace_id=workspace_id,
        connection_id=provisioned_connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
    )
    allowed = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            _connection_row(workspace_id=workspace_id),
            _binding_row(
                workspace_id=workspace_id,
                connection_id=provisioned_connection_id,
                runtime_config=dict(_CLINE_CONFIG),
                role_prompt_override="## kept",
            ),
            updated,
            _event_row(actor_id=str(profile_id)),
        ]
    )

    result = role_binding_configuration.set_role_binding_configuration(
        _pool(allowed),
        profile_id=profile_id,
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=provisioned_connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
        routing_restricted=True,
    )

    assert result.changed is True
    upsert_sql, upsert_params = allowed.executed[4]
    assert "insert into openorc.workflow_role_bindings" in upsert_sql
    assert upsert_params is not None
    assert upsert_params[0] == workspace_id
    assert upsert_params[2] == provisioned_connection_id
    assert upsert_params[4] is None  # explicit reset rides the same-route PUT
    # The row-locked route read serialized with the write.
    route_sql = allowed.executed[3][0]
    assert "from openorc.workflow_role_bindings" in route_sql and "for update" in route_sql


def test_provision_role_binding_creates_an_absent_binding_with_openorc_audit() -> None:
    workspace_owner = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    created = _binding_row(
        workspace_id=workspace_id,
        role="reviewer",
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
    )
    conn = ScriptedConnection(
        [
            _ws_row(workspace_owner),  # the Workspace's own Owner identity
            _GUARD_OPERATIONAL_ROW,
            _connection_row(workspace_id=workspace_id),
            None,  # row-locked binding read: absent
            created,  # conflict-safe insert returning its own creation
            _event_row(actor_type="openorc", actor_id=None),
        ]
    )

    result = role_binding_configuration.provision_role_binding(
        _pool(conn),
        workspace_id=workspace_id,
        role=WorkflowRole.REVIEWER,
        connection_id=connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override=None,
    )

    assert result.changed is True
    insert_sql, insert_params = conn.executed[4]
    assert "on conflict (workspace_id, role) do nothing" in insert_sql
    assert insert_params is not None
    assert insert_params[:3] == (workspace_id, "reviewer", connection_id)
    event_sql, event_params = conn.executed[5]
    assert "insert into openorc.workflow_events" in event_sql
    assert event_params is not None
    assert event_params[3] == "openorc"
    assert event_params[4] is None
    assert str(workspace_owner) not in repr(event_params)


def test_provision_role_binding_reroutes_preserving_the_owner_fields() -> None:
    workspace_owner = uuid.uuid4()
    workspace_id = uuid.uuid4()
    old_connection_id = uuid.uuid4()
    new_connection_id = uuid.uuid4()
    existing = _binding_row(
        workspace_id=workspace_id,
        connection_id=old_connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="## kept verbatim",
    )
    rerouted = _binding_row(
        workspace_id=workspace_id,
        connection_id=new_connection_id,
        runtime_config=dict(_CLINE_CONFIG),
        role_prompt_override="## kept verbatim",
    )
    conn = ScriptedConnection(
        [
            _ws_row(workspace_owner),
            _GUARD_OPERATIONAL_ROW,
            _connection_row(workspace_id=workspace_id),
            existing,  # row-locked binding read: present
            rerouted,
            _event_row(actor_type="openorc", actor_id=None),
        ]
    )

    result = role_binding_configuration.provision_role_binding(
        _pool(conn),
        workspace_id=workspace_id,
        role=WorkflowRole.PRODUCER,
        connection_id=new_connection_id,
        runtime_config=None,
        role_prompt_override=None,
    )

    assert result.changed is True
    assert result.binding.connection_id == new_connection_id
    # BOTH Owner-controlled fields are preserved verbatim from the locked
    # read; the commanded None values are never a reset through this path.
    _upsert_sql, upsert_params = conn.executed[4]
    assert upsert_params is not None
    assert upsert_params[2] == new_connection_id
    assert upsert_params[3].obj == _CLINE_CONFIG
    assert upsert_params[4] == "## kept verbatim"
    event_sql, event_params = conn.executed[5]
    assert "insert into openorc.workflow_events" in event_sql
    assert event_params is not None
    assert event_params[3] == "openorc"
    assert event_params[4] is None


# --- connection retirement (issue #486) -----------------------------------------


def test_set_role_binding_configuration_refuses_a_retired_route_target() -> None:
    profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    retired = _connection_row(workspace_id=workspace_id, retired=True)
    conn = ScriptedConnection(
        [
            _GUARD_OPERATIONAL_ROW,
            _ws_row(profile_id),
            retired,
        ]
    )

    with pytest.raises(ConflictError, match="permanently retired"):
        role_binding_configuration.set_role_binding_configuration(
            _pool(conn),
            profile_id=profile_id,
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=connection_id,
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )

    # The target read is the deliberate Connection row lock (issue #486):
    # routing serializes against retirement on the same row lock retirement
    # takes, so a route assignment can never land on a concurrently retired
    # row. No binding write can follow the refusal.
    read_sql, _ = conn.executed[2]
    assert "openorc.connections" in read_sql
    assert "for update" in read_sql
    assert all("workflow_role_bindings" not in sql or "select" in sql for sql, _ in conn.executed)


def test_provision_role_binding_refuses_a_retired_route_target() -> None:
    workspace_owner = uuid.uuid4()
    workspace_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    retired = _connection_row(workspace_id=workspace_id, retired=True)
    conn = ScriptedConnection(
        [
            _ws_row(workspace_owner),  # the Workspace's own Owner identity
            _GUARD_OPERATIONAL_ROW,
            retired,
        ]
    )

    with pytest.raises(ConflictError, match="permanently retired"):
        role_binding_configuration.provision_role_binding(
            _pool(conn),
            workspace_id=workspace_id,
            role=WorkflowRole.PRODUCER,
            connection_id=connection_id,
            runtime_config=dict(_CLINE_CONFIG),
            role_prompt_override=None,
        )

    # Trusted provisioning serializes against retirement on the same
    # Connection row lock, and no binding insert can follow the refusal.
    read_sql, _ = conn.executed[2]
    assert "openorc.connections" in read_sql
    assert "for update" in read_sql
    assert all("insert into openorc.workflow_role_bindings" not in sql for sql, _ in conn.executed)
