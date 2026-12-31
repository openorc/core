"""Deterministic tests for the TaskAgentSession runtime establishment,
readiness, and lifecycle services (issue #130).

Scripted ``AgentRuntimeAdapter`` doubles stand in for the runtime exactly as
the issue requires (fake-runtime integration coverage belongs to #69), and a
scripted fake connection seam proves the phase composition against canned
rows: the exact admitted-binding validation (idempotent READY, continuity and
terminal conflicts, disabled Connection, uniform not-found), the ONE logical
readiness handshake with the composed canonical #66 initialization, known
failure versus uncertain outcome, the recovery-required condition after known
external readiness, the conditional-write rejection classifications, the two
lifecycle records (genuine loss and explicit end), snapshot hygiene, and that
no database transaction is held across the runtime call. Durable concurrency
semantics of the underlying persistence primitives are already proven by the
existing TaskAgentSession integration suite and are not duplicated here.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from openorc.adapters.agent_runtime.contract import AgentRuntimeAdapter
from openorc.adapters.agent_runtime.detached import AgentTurnAdmission
from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeConfigurationRejectedError,
    AgentRuntimeDeliveryUncertainError,
    AgentRuntimeProtocolFailureError,
    AgentRuntimeTimeoutError,
    AgentRuntimeTransportError,
    AgentRuntimeUnavailableError,
    AgentSessionNotFoundError,
)
from openorc.adapters.agent_runtime.results import (
    AgentSessionAllocation,
    AgentSessionCreated,
    AgentSessionCreationRequest,
)
from openorc.adapters.cline import (
    ClineAdapter,
    ClineConstructionContext,
    ClineConstructionContextResolver,
    ClineSessionIdentity,
)
from openorc.adapters.cline.runtime_config import ClineRuntimeConfiguration
from openorc.adapters.cline.values import ClineStartResult
from openorc.domain.connections import WorkflowRole, WorkflowRoleBinding
from openorc.domain.detached_turns import TaskDetachedTurnReceiptStatus
from openorc.domain.operational_failures import OriginalAttemptKind
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.observability import (
    TASK_ID,
    WORKFLOW_ROLE,
    WORKSPACE_ID,
    admission_diagnostic_context_snapshot,
    injected_tracer_source,
)
from openorc.persistence.pool import DatabasePool
from openorc.protocol.initialization_assets import compose_initialization
from openorc.services.cline_construction import DurableClineConstructionContextResolver
from openorc.services.errors import (
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationRejectedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    ObservationRegistrationRefusedError,
)
from openorc.services.session_runtime import (
    ConnectionNotEstablishableError,
    SessionContinuityConflictError,
    SessionEstablishmentRecoveryRequiredError,
    SessionTerminalConflictError,
    dispatch_task_agent_session_establishment,
    end_task_agent_session,
    establish_task_agent_session,
    record_task_agent_session_lost,
)
from openorc.services.task_queue_wake import TaskQueueWakeSubmissionOutcome
from tests.fakes.agent_runtime import FakeAgentRuntimeAdapter, session_ready_candidate
from tests.fakes.cline_sdk_backend import FakeClineSdkBackend
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 9, 28, 12, 0, 0, tzinfo=UTC)
_BARRIER_ROW = (None, None, None)  # account-operational barrier: no attempt state

# One canned statement outcome: a row tuple, a row list, None (empty result),
# or an exception instance the seam raises instead of returning.
_CannedResult = tuple[Any, ...] | list[tuple[Any, ...]] | None | Exception


class FakeCursor:
    """Returns one canned result, like a psycopg cursor (row or row list)."""

    def __init__(self, result: tuple[Any, ...] | list[tuple[Any, ...]] | None) -> None:
        self._result = result

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._result is None:
            return None
        if isinstance(self._result, list):
            return self._result[0] if self._result else None
        return self._result

    def fetchall(self) -> list[tuple[Any, ...]]:
        if self._result is None:
            return []
        if isinstance(self._result, list):
            return list(self._result)
        return [self._result]


class ScriptedConnection:
    """Plays back canned statement results in order, recording executed SQL
    and the connection/transaction lifecycle."""

    def __init__(self, results: Sequence[_CannedResult]) -> None:
        self.results: list[_CannedResult] = list(results)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self.lifecycle: list[str] = []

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
        self.lifecycle.append("tx_enter")
        try:
            yield
        finally:
            self.lifecycle.append("tx_exit")


class FakePool:
    """Emulates psycopg_pool ConnectionPool.connection() semantics."""

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        conn = self._conn

        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            conn.lifecycle.append("pool_enter")
            try:
                yield conn
            finally:
                conn.lifecycle.append("pool_exit")

        return managed()

    def close(self) -> None:
        raise AssertionError("session runtime service tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


class ScriptedAgentRuntimeAdapter(AgentRuntimeAdapter):
    """A scripted ``AgentRuntimeAdapter`` double: it records every
    ``create_session`` invocation, replays queued results or normalized
    exceptions exactly once per call, and never performs any other runtime
    operation — establishment must not need one."""

    def __init__(self, outcomes: list[Any], *, lifecycle: list[str] | None = None) -> None:
        self._outcomes = list(outcomes)
        self.calls: list[AgentSessionCreationRequest] = []
        self.lifecycle = lifecycle if lifecycle is not None else []

    def create_session(self, request: AgentSessionCreationRequest) -> AgentSessionCreated:
        self.calls.append(request)
        self.lifecycle.append("create_session")
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        assert isinstance(outcome, AgentSessionCreated)
        return outcome

    def send(self, session_id: str, message: str, *, expected_family: str | None = None) -> Any:
        raise AssertionError("establishment never performs a second ordinary send")


def _ws_row(workspace_id: Any, owner_profile_id: Any, *, guidance: str = "") -> tuple[Any, ...]:
    return (
        workspace_id,
        owner_profile_id,
        "platform",
        _OBSERVED,
        _OBSERVED,
        5,
        guidance,
        None,
    )


def _task_row(workspace_id: Any) -> tuple[Any, ...]:
    return task_row(
        id=uuid.uuid4(),
        workspace_id=workspace_id,
        repository_id=uuid.uuid4(),
        github_issue_id=42,
        github_issue_number=42,
        status="ready_to_plan",
        state_token=uuid.uuid4(),
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _connection_row(
    workspace_id: Any,
    connection_id: Any,
    *,
    enabled: bool = True,
    safe_config: Any = None,
    retired: bool = False,
) -> tuple[Any, ...]:
    return (
        connection_id,
        workspace_id,
        "cline",
        "primary cline hub",
        {} if safe_config is None else safe_config,
        1,
        enabled,
        True,
        None,
        _OBSERVED,
        _OBSERVED,
        retired,
    )


def _session_row(
    workspace_id: Any,
    task_id: Any,
    role: str,
    connection_id: Any,
    *,
    row_id: Any = None,
    lifecycle_status: str = "connecting",
    external_session_id: str | None = None,
    initialized_at: Any = None,
    snapshot: Any = None,
    ended_at: Any = None,
    reported_provider: str | None = None,
    reported_model: str | None = None,
    reported_runtime_version: str | None = None,
) -> tuple[Any, ...]:
    return (
        row_id if row_id is not None else uuid.uuid4(),
        workspace_id,
        task_id,
        role,
        connection_id,
        external_session_id,
        lifecycle_status,
        snapshot if snapshot is not None else ({} if external_session_id is not None else None),
        reported_provider,
        reported_model,
        reported_runtime_version,
        initialized_at,
        ended_at if ended_at is not None else (_OBSERVED if lifecycle_status == "ended" else None),
        _OBSERVED,
        _OBSERVED,
        None,
        None,
    )


# Phase 1 (five reads): workspace, account barrier, task, binding, admitted
# Connection. The #376 configured pair is carried IN as the composition
# selection — never re-read here.
_PHASE1_LIFECYCLE = ["pool_enter", "pool_exit"] * 5
_FINALIZE_LIFECYCLE = [
    "pool_enter",
    "tx_enter",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_exit",
    "pool_exit",
]


def _establish_results(
    workspace_id: Any,
    owner_profile_id: Any,
    task_id: Any,
    connection_id: Any,
    *,
    binding_row: tuple[Any, ...],
    connection_row: tuple[Any, ...],
    guidance: str = "",
    finalize_results: list[_CannedResult] | None = None,
) -> ScriptedConnection:
    """Canned establish reads: the Phase-1 validation sequence (no role-route
    read since #189 and no second #376 pair read since the selection is
    carried in), then the optional finalize-phase sequence (workspace,
    barrier, initialize write).

    The #433 adapter-specific runtime configuration arrives as the
    composition selection (``establish_task_agent_session(...,
    runtime_config=...)``) — the exact configuration the construction context
    was built with — so establishment never re-reads the mutable route.
    """
    results: list[_CannedResult] = [
        _ws_row(workspace_id, owner_profile_id, guidance=guidance),
        _BARRIER_ROW,
        _task_row(workspace_id),
        binding_row,
        connection_row,
    ]
    if finalize_results is not None:
        results.extend(finalize_results)
    return ScriptedConnection(results)


def _establish_adapter(
    conn_lifecycle: list[str],
    *,
    external_session_id: str = "ext-1",
) -> ScriptedAgentRuntimeAdapter:
    return ScriptedAgentRuntimeAdapter(
        [
            AgentSessionCreated(
                external_session_id=external_session_id,
                reported_provider="fake-provider",
                reported_model="fake-model",
                reported_runtime_version="fake-1.2.3",
            )
        ],
        lifecycle=conn_lifecycle,
    )


def _establish_kwargs(
    workspace_id: Any,
    task_id: Any,
    *,
    effective_configuration: Any = None,
    runtime_config: dict[str, object] | None = None,
) -> dict[str, Any]:
    return {
        "workspace_id": workspace_id,
        "task_id": task_id,
        "role": WorkflowRole.PRODUCER,
        "effective_configuration": (
            {} if effective_configuration is None else effective_configuration
        ),
        "runtime_config": runtime_config,
    }


def _initialize_updates(conn: ScriptedConnection) -> list[tuple[str, tuple[Any, ...] | None]]:
    return [
        (sql, params)
        for sql, params in conn.executed
        if "update openorc.task_agent_sessions set external_session_id" in sql
    ]


def test_successful_establishment_finalizes_ready_exactly_once() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Keep changes minimal and documented."
    assembled_snapshot = {
        "adapter": "cline",
        "configuration": {"hub_url_label": "primary", "max_turns": 40},
    }
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
        snapshot=assembled_snapshot,
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(
            workspace_id, connection_id, safe_config=assembled_snapshot["configuration"]
        ),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = _establish_adapter(conn.lifecycle)

    session = establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(
            workspace_id, task_id, effective_configuration=assembled_snapshot["configuration"]
        ),
    )

    # The exact binding finalized READY with the exact external identity and
    # the provenance reported by the ready-session result.
    assert session.id == ready_row[0]
    assert session.connection_id == connection_id
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "ext-1"
    assert session.initialized_at == _OBSERVED
    assert session.effective_config_snapshot == assembled_snapshot
    assert session.reported_provider == "fake-provider"
    assert session.reported_model == "fake-model"
    assert session.reported_runtime_version == "fake-1.2.3"

    # Exactly ONE runtime invocation: the #67 readiness handshake, carrying
    # the exact Task/role identity and the canonical #66 initialization
    # composed with the Workspace guidance. No second ordinary send.
    assert len(adapter.calls) == 1
    request = adapter.calls[0]
    assert request.workspace_id == workspace_id
    assert request.task_id == task_id
    assert request.role is WorkflowRole.PRODUCER
    assert request.initialization == compose_initialization("producer", guidance)

    # The durable finalize wrote exactly the created identity, the deliberate
    # non-secret snapshot, and the reported provenance.
    updates = _initialize_updates(conn)
    assert len(updates) == 1
    update_params = updates[0][1]
    assert update_params is not None
    assert update_params[0] == "ext-1"
    assert update_params[1].obj == assembled_snapshot
    assert update_params[2] == "fake-provider"
    assert update_params[3] == "fake-model"
    assert update_params[4] == "fake-1.2.3"
    assert update_params[5] == task_id
    assert update_params[6] == "producer"

    # No database transaction was held across the runtime call: the
    # create_session invocation sits strictly between the closed Phase-1
    # reads and the finalize transaction's connection checkout.
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"] + _FINALIZE_LIFECYCLE


def test_establishment_through_the_reusable_fake_agent_runtime() -> None:
    """The #69 fake runtime drives the genuine establish seam: the real #67
    create-session readiness contract finalizes a seeded CONNECTING binding
    READY with the external identity the fake itself returned."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance composed upstream into the initialization."
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="fake-session-1",
        initialized_at=_OBSERVED,
        snapshot={"adapter": "cline", "configuration": {}},
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config={}),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = FakeAgentRuntimeAdapter(
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
        lifecycle=conn.lifecycle,
    )
    adapter.queue_creation(session_ready_candidate())

    session = establish_task_agent_session(
        _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
    )

    # The genuine CONNECTING binding finalized READY with the exact external
    # identity the fake runtime established and returned; the identity was
    # never installed manually.
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "fake-session-1"
    assert adapter.created_session_ids() == ("fake-session-1",)
    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    assert update_params[0] == "fake-session-1"
    assert update_params[2] == "fake-provider"
    assert update_params[3] == "fake-model"
    assert update_params[4] == "fake-1.2.3"

    # The fake received the exact #67 creation request: the same Task/role
    # identity and the canonical #66 initialization composed with the
    # Workspace guidance, delivered verbatim and never re-authored.
    assert len(adapter.creation_requests()) == 1
    request = adapter.creation_requests()[0]
    assert request.workspace_id == workspace_id
    assert request.task_id == task_id
    assert request.role is WorkflowRole.PRODUCER
    assert request.initialization == compose_initialization("producer", guidance)

    # Same seam shape as the ordinary establishment: no database transaction
    # is held across the runtime call.
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"] + _FINALIZE_LIFECYCLE


def test_effective_config_snapshot_excludes_secret_prompt_guidance_material() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance prose that must never be persisted."
    safe_config = {"hub_url_label": "primary", "max_turns": 40}
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
        snapshot={"adapter": "cline", "configuration": safe_config},
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config=safe_config),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = _establish_adapter(conn.lifecycle)

    establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(workspace_id, task_id, effective_configuration=safe_config),
    )

    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    persisted = json.dumps(update_params[1].obj)
    # The snapshot is exactly the deliberate assembly: the adapter type and
    # the demonstrated non-secret Owner safe_config. Nothing else enters it —
    # no initialization Markdown, rendered schemas, Workspace guidance,
    # control/prompt bodies, transcripts, or credential material.
    assert update_params[1].obj == {"adapter": "cline", "configuration": safe_config}
    assert guidance not in persisted
    assert compose_initialization("producer", guidance) not in persisted
    assert "auth_reference" not in persisted
    assert "token" not in persisted


def test_already_ready_binding_is_idempotent_without_runtime_call() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-existing",
        initialized_at=_OBSERVED,
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=ready_row,
        connection_row=_connection_row(workspace_id, connection_id),
    )
    adapter = _establish_adapter(conn.lifecycle)

    session = establish_task_agent_session(
        _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
    )

    assert session.id == ready_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "ext-existing"
    assert adapter.calls == []
    # Exact already-READY binding: no runtime call, no Connection read, and
    # no durable write happened at all.
    assert len(conn.executed) == 4
    assert not any("update openorc.task_agent_sessions" in sql for sql, _ in conn.executed)
    assert conn.lifecycle == ["pool_enter", "pool_exit"] * 4


def test_role_route_change_does_not_block_establishment_of_the_admitted_binding() -> None:
    """Regression (issue #189): a role-binding change to another Connection
    applies to FUTURE Task admissions only. An already-admitted CONNECTING
    binding completes establishment against its persisted admitted
    Connection even when the current route points elsewhere — the binding is
    never invalidated and never silently re-pointed to the new route."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    bound_connection, repointed_connection = sorted((uuid.uuid4(), uuid.uuid4()))
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        bound_connection,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        bound_connection,
        binding_row=_session_row(workspace_id, task_id, "producer", bound_connection),
        connection_row=_connection_row(workspace_id, bound_connection),
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = _establish_adapter(conn.lifecycle)

    session = establish_task_agent_session(
        _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
    )

    # The admitted binding was established against its own Connection: the
    # runtime handshake happened exactly once and READY was finalized.
    assert len(adapter.calls) == 1
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "ext-1"
    assert session.connection_id == bound_connection
    finalize_updates = [
        sql for sql, _ in conn.executed if "update openorc.task_agent_sessions" in sql
    ]
    assert len(finalize_updates) == 1
    # The repointed route never gated the establishment and the binding was
    # never re-pointed: establishment never reads the mutable route at all —
    # the #376 configured pair is carried in as the composition selection —
    # so a changed route is purely future admission state (issue #189).
    route_reads = [sql for sql, _ in conn.executed if "workflow_role_bindings" in sql]
    assert route_reads == []


def test_role_route_change_leaves_already_ready_establishment_idempotent() -> None:
    """Regression (issue #189): returning an already-READY binding
    idempotently stays a success after the role route changed — the admitted
    Task/role/Connection binding is not invalidated by the new route."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    bound_connection, repointed_connection = sorted((uuid.uuid4(), uuid.uuid4()))
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        bound_connection,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        bound_connection,
        binding_row=ready_row,
        connection_row=_connection_row(workspace_id, bound_connection),
    )
    adapter = _establish_adapter(conn.lifecycle)

    session = establish_task_agent_session(
        _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
    )

    # Idempotent success with no runtime call, no Connection read, and no
    # durable write; a newly admitted Task would follow the new route
    # instead (proven by the admission suite).
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.connection_id == bound_connection
    assert adapter.calls == []
    assert len(conn.executed) == 4
    assert not any("update openorc.task_agent_sessions" in sql for sql, _ in conn.executed)


@pytest.mark.parametrize("terminal_status", ["lost", "ended"])
def test_terminal_binding_is_a_conflict_and_never_replaced(terminal_status: str) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(
            workspace_id,
            task_id,
            "producer",
            connection_id,
            lifecycle_status=terminal_status,
            external_session_id="ext-historical",
            initialized_at=_OBSERVED,
        ),
        connection_row=_connection_row(workspace_id, connection_id),
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(SessionTerminalConflictError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert adapter.calls == []
    assert len(conn.executed) == 4


def test_disabled_connection_fails_closed_before_any_runtime_call() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, enabled=False),
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(ConnectionNotEstablishableError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert adapter.calls == []
    assert len(conn.executed) == 5


@pytest.mark.parametrize(
    "failure",
    [
        AgentRuntimeUnavailableError("runtime unreachable"),
        AgentRuntimeConfigurationRejectedError("configuration rejected"),
        AgentRuntimeTransportError("response not extractable"),
        AgentRuntimeProtocolFailureError("readiness response failed the protocol contract"),
    ],
)
def test_known_creation_failure_leaves_binding_connecting(failure: Exception) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
    )
    adapter = ScriptedAgentRuntimeAdapter([failure], lifecycle=conn.lifecycle)

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    # A known failure is deliberately distinct from uncertainty.
    assert not isinstance(excinfo.value, ExternalOperationUncertainError)
    assert len(adapter.calls) == 1
    # The binding was never finalized: no READY write and no lifecycle change.
    assert not any("update openorc.task_agent_sessions" in sql for sql, _ in conn.executed)
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"]


@pytest.mark.parametrize(
    "uncertain",
    [
        AgentRuntimeTimeoutError("creation exceeded its deadline"),
        AgentRuntimeDeliveryUncertainError("delivery became unclassifiable"),
    ],
)
def test_uncertain_creation_outcome_remains_connecting_and_is_not_replayed(
    uncertain: Exception,
) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
    )
    adapter = ScriptedAgentRuntimeAdapter([uncertain], lifecycle=conn.lifecycle)

    with pytest.raises(ExternalOperationUncertainError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    # No blind replay: exactly one creation attempt, no finalize write, and
    # the binding stays CONNECTING.
    assert len(adapter.calls) == 1
    assert not any("update openorc.task_agent_sessions" in sql for sql, _ in conn.executed)
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"]


def test_persistence_failure_after_known_readiness_is_recovery_required() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
        finalize_results=[
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            RuntimeError("driver failure during the READY write"),
        ],
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(SessionEstablishmentRecoveryRequiredError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    # The known external readiness is never denied and never replayed: the
    # create_session handshake happened exactly once, no second create.
    assert len(adapter.calls) == 1


def _reloaded_row(
    workspace_id: Any,
    task_id: Any,
    connection_id: Any,
    *,
    row_id: Any = None,
    lifecycle_status: str,
    external_session_id: str | None = None,
) -> tuple[Any, ...]:
    return _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        row_id=row_id,
        lifecycle_status=lifecycle_status,
        external_session_id=external_session_id,
        initialized_at=_OBSERVED if external_session_id is not None else None,
    )


def test_conditional_write_rejection_same_ready_identity_is_idempotent() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    reloaded_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
        finalize_results=[
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            None,
            reloaded_row,
        ],
    )
    adapter = _establish_adapter(conn.lifecycle)

    session = establish_task_agent_session(
        _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
    )

    # A concurrent finalization of the SAME exact identity won the conditional
    # write: idempotent success, no rewrite, no second runtime call.
    assert session.id == reloaded_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "ext-1"
    assert len(adapter.calls) == 1


@pytest.mark.parametrize(
    "reloaded_status, reloaded_external_id, expected_error",
    [
        pytest.param(
            "ready", "ext-other", SessionContinuityConflictError, id="different-ready-identity"
        ),
        pytest.param("lost", "ext-1", SessionTerminalConflictError, id="lost-is-terminal"),
        pytest.param("ended", None, SessionTerminalConflictError, id="ended-is-terminal"),
        pytest.param(
            "connecting", None, ConflictError, id="unexpected-connecting-state-fails-closed"
        ),
    ],
)
def test_conditional_write_rejection_is_classified_from_the_reloaded_binding(
    reloaded_status: str,
    reloaded_external_id: str | None,
    expected_error: type[Exception],
) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    reloaded_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status=reloaded_status,
        external_session_id=reloaded_external_id,
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
        finalize_results=[
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            None,
            reloaded_row,
        ],
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(expected_error):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    # The rejection classification never re-invokes the runtime.
    assert len(adapter.calls) == 1


def test_conditional_write_rejection_missing_or_mis_scoped_fails_closed() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    # The reload reports a binding of a different Workspace: the uniform
    # not-found outcome, never a stale pre-image returned as fact.
    mis_scoped_row = _session_row(uuid.uuid4(), uuid.uuid4(), "producer", uuid.uuid4())
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
        finalize_results=[
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            None,
            mis_scoped_row,
        ],
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(NotFoundError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert len(adapter.calls) == 1


def test_conditional_write_rejection_with_missing_reload_fails_closed() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id),
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, None, None],
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(NotFoundError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert len(adapter.calls) == 1


@pytest.mark.parametrize(
    "case",
    ["missing-workspace", "missing-task", "missing-binding", "missing-connection"],
)
def test_establish_scope_gaps_fail_closed_with_uniform_not_found(case: str) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding_row = _session_row(workspace_id, task_id, "producer", connection_id)
    by_case: dict[str, list[_CannedResult]] = {
        "missing-workspace": [None],
        "missing-task": [_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, None],
        "missing-binding": [
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            _task_row(workspace_id),
            None,
        ],
        "missing-connection": [
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            _task_row(workspace_id),
            binding_row,
            None,
        ],
    }
    conn = ScriptedConnection(by_case[case])
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(NotFoundError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert adapter.calls == []


def test_establish_cross_workspace_task_or_binding_fails_closed() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    # The binding's durable scope disagrees with the addressed Workspace:
    # uniform not-found, never a cross-Workspace oracle.
    foreign_binding = _session_row(uuid.uuid4(), uuid.uuid4(), "producer", connection_id)
    conn = ScriptedConnection(
        [
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            _task_row(workspace_id),
            foreign_binding,
        ]
    )
    adapter = _establish_adapter(conn.lifecycle)

    with pytest.raises(NotFoundError):
        establish_task_agent_session(
            _pool(conn), adapter, **_establish_kwargs(workspace_id, task_id)
        )

    assert adapter.calls == []


_LOSS_LIFECYCLE = [
    "pool_enter",
    "tx_enter",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_enter",
    "tx_exit",
    "tx_exit",
    "pool_exit",
]


def _loss_results(
    workspace_id: Any,
    owner_profile_id: Any,
    task_id: Any,
    *,
    binding_row: tuple[Any, ...],
    write_results: list[_CannedResult] | None = None,
) -> ScriptedConnection:
    results: list[_CannedResult] = [
        _ws_row(workspace_id, owner_profile_id),
        # The per-Workspace task-arbitration advisory lock (issue #76): a
        # capacity-releasing lifecycle transition composes the boundary.
        (True,),
        _task_row(workspace_id),
        binding_row,
    ]
    if write_results is not None:
        results.extend(write_results)
    return ScriptedConnection(results)


def _loss_kwargs(workspace_id: Any, task_id: Any) -> dict[str, Any]:
    return {
        "workspace_id": workspace_id,
        "task_id": task_id,
        "role": WorkflowRole.PRODUCER,
        "evidence": AgentSessionNotFoundError("the exact addressed session is gone"),
    }


def _lost_updates(conn: ScriptedConnection) -> list[tuple[str, tuple[Any, ...] | None]]:
    return [
        (sql, params)
        for sql, params in conn.executed
        if "update openorc.task_agent_sessions set lifecycle_status = 'lost'" in sql
    ]


def test_genuine_loss_records_lost_on_the_same_binding() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        row_id=binding_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        row_id=binding_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[lost_row],
    )

    session = record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))

    # LOST is lifecycle history on the SAME binding: same identity, same
    # Connection, initialization facts preserved, no successor session.
    assert session.id == ready_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.LOST
    assert session.external_session_id == "ext-1"
    assert session.connection_id == connection_id
    assert len(_lost_updates(conn)) == 1
    assert conn.lifecycle == _LOSS_LIFECYCLE


def test_loss_on_already_lost_binding_is_idempotent() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(workspace_id, owner_profile_id, task_id, binding_row=lost_row)

    session = record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))

    assert session.id == lost_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.LOST
    assert _lost_updates(conn) == []


@pytest.mark.parametrize("unready_status", ["connecting", "ended"])
def test_loss_on_connecting_or_ended_binding_is_a_conflict(unready_status: str) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=_session_row(
            workspace_id, task_id, "producer", connection_id, lifecycle_status=unready_status
        ),
    )

    with pytest.raises(ConflictError):
        record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))

    assert _lost_updates(conn) == []


def test_loss_concurrent_transition_reloads_and_classifies() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    # A concurrent transition committed between the classification read and
    # the conditional write; the reload reports the binding already LOST.
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[None, lost_row],
    )

    session = record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))

    assert session.lifecycle_status is TaskSessionLifecycleStatus.LOST
    assert len(_lost_updates(conn)) == 1


def test_loss_concurrent_non_loss_transition_fails_closed() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    # The concurrent transition ended the binding: the stale loss record is
    # rejected, never applied to newer state.
    ended_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ended",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[None, ended_row],
    )

    with pytest.raises(ConflictError):
        record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))

    assert len(_lost_updates(conn)) == 1


@pytest.mark.parametrize(
    "non_loss_evidence",
    [
        AgentRuntimeUnavailableError("runtime unreachable"),
        AgentRuntimeTimeoutError("operation timed out"),
        AgentRuntimeConfigurationRejectedError("configuration rejected"),
        "not-an-exception",
        None,
    ],
)
def test_non_loss_evidence_is_an_invalid_command_without_database_access(
    non_loss_evidence: Any,
) -> None:
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    conn = ScriptedConnection([])

    with pytest.raises(InvalidCommandError):
        record_task_agent_session_lost(
            _pool(conn),
            workspace_id=workspace_id,
            task_id=task_id,
            role=WorkflowRole.PRODUCER,
            evidence=non_loss_evidence,
        )

    # Unavailability never became loss and no database access happened.
    assert conn.executed == []


@pytest.mark.parametrize("case", ["missing-workspace", "missing-task", "missing-binding"])
def test_loss_scope_gaps_fail_closed_with_uniform_not_found(case: str) -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    by_case: dict[str, list[_CannedResult]] = {
        "missing-workspace": [None],
        "missing-task": [_ws_row(workspace_id, owner_profile_id), (True,), None],
        "missing-binding": [
            _ws_row(workspace_id, owner_profile_id),
            (True,),
            _task_row(workspace_id),
            None,
        ],
    }
    conn = ScriptedConnection(by_case[case])

    with pytest.raises(NotFoundError):
        record_task_agent_session_lost(_pool(conn), **_loss_kwargs(workspace_id, task_id))


def test_end_connecting_binding_stamps_ended_without_bound_identity() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    connecting_row = _session_row(workspace_id, task_id, "producer", connection_id)
    ended_row = _session_row(
        workspace_id, task_id, "producer", connection_id, lifecycle_status="ended"
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=connecting_row,
        write_results=[ended_row],
    )

    session = end_task_agent_session(
        _pool(conn),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
    )

    # The establishment attempt ended before ever binding an external
    # session: the binding stays valid with a NULL identity.
    assert session.id == ended_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.ENDED
    assert session.external_session_id is None
    assert session.ended_at == _OBSERVED
    assert any(
        "update openorc.task_agent_sessions set lifecycle_status = 'ended'" in sql
        for sql, _ in conn.executed
    )


def test_end_ready_binding_preserves_initialization_history() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    ended_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ended",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[ended_row],
    )

    session = end_task_agent_session(
        _pool(conn),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
    )

    # History is preserved: the immutable external session identity and the
    # initialization facts survive the normal end.
    assert session.lifecycle_status is TaskSessionLifecycleStatus.ENDED
    assert session.external_session_id == "ext-1"
    assert session.initialized_at == _OBSERVED
    assert session.ended_at == _OBSERVED


def test_end_already_ended_binding_is_idempotent() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ended_row = _session_row(
        workspace_id, task_id, "producer", connection_id, lifecycle_status="ended"
    )
    conn = _loss_results(workspace_id, owner_profile_id, task_id, binding_row=ended_row)

    session = end_task_agent_session(
        _pool(conn),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
    )

    assert session.id == ended_row[0]
    assert session.lifecycle_status is TaskSessionLifecycleStatus.ENDED
    assert not any(
        "update openorc.task_agent_sessions set lifecycle_status = 'ended'" in sql
        for sql, _ in conn.executed
    )


class _RecordingQueueWake:
    """Recording Task-queue wake seam fake (issue #257)."""

    def __init__(self, outcome: TaskQueueWakeSubmissionOutcome) -> None:
        self._outcome = outcome
        self.workspaces: list[Any] = []

    def submit(self, *, workspace_id: Any) -> TaskQueueWakeSubmissionOutcome:
        self.workspaces.append(workspace_id)
        return self._outcome


def test_a_committed_loss_arranges_one_post_commit_wake() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[lost_row],
    )
    wake = _RecordingQueueWake(TaskQueueWakeSubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    session = record_task_agent_session_lost(
        _pool(conn), **_loss_kwargs(workspace_id, task_id), queue_wake=wake
    )

    # The freshly committed capacity release arranges exactly one wake
    # invitation strictly after the commit (issue #257).
    assert session.lifecycle_status is TaskSessionLifecycleStatus.LOST
    assert wake.workspaces == [workspace_id]


def test_an_idempotent_loss_arranges_no_wake() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(workspace_id, owner_profile_id, task_id, binding_row=lost_row)
    wake = _RecordingQueueWake(TaskQueueWakeSubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    record_task_agent_session_lost(
        _pool(conn), **_loss_kwargs(workspace_id, task_id), queue_wake=wake
    )

    # The idempotent duplicate released nothing and invents no wake.
    assert wake.workspaces == []


def test_a_committed_end_arranges_one_post_commit_wake() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _reloaded_row(
        workspace_id,
        task_id,
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
    )
    ended_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ended",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(
        workspace_id,
        owner_profile_id,
        task_id,
        binding_row=ready_row,
        write_results=[ended_row],
    )
    wake = _RecordingQueueWake(TaskQueueWakeSubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    session = end_task_agent_session(
        _pool(conn),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
        queue_wake=wake,
    )

    assert session.lifecycle_status is TaskSessionLifecycleStatus.ENDED
    assert wake.workspaces == [workspace_id]


def test_an_idempotent_end_arranges_no_wake() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ended_row = _session_row(
        workspace_id, task_id, "producer", connection_id, lifecycle_status="ended"
    )
    conn = _loss_results(workspace_id, owner_profile_id, task_id, binding_row=ended_row)
    wake = _RecordingQueueWake(TaskQueueWakeSubmissionOutcome.ACCEPTED_FOR_DELIVERY)

    end_task_agent_session(
        _pool(conn),
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
        queue_wake=wake,
    )

    assert wake.workspaces == []


def test_end_lost_binding_is_a_conflict() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    lost_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="lost",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = _loss_results(workspace_id, owner_profile_id, task_id, binding_row=lost_row)

    with pytest.raises(ConflictError):
        end_task_agent_session(
            _pool(conn),
            workspace_id=workspace_id,
            task_id=task_id,
            role=WorkflowRole.PRODUCER,
        )

    assert not any(
        "update openorc.task_agent_sessions set lifecycle_status = 'ended'" in sql
        for sql, _ in conn.executed
    )


def test_end_missing_binding_fails_closed_with_uniform_not_found() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    conn = ScriptedConnection(
        [_ws_row(workspace_id, owner_profile_id), (True,), _task_row(workspace_id), None]
    )

    with pytest.raises(NotFoundError):
        end_task_agent_session(
            _pool(conn),
            workspace_id=workspace_id,
            task_id=task_id,
            role=WorkflowRole.PRODUCER,
        )


def _local_provider_with_exporter() -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


@pytest.mark.parametrize("field_name", ["workspace_id", "task_id"])
@pytest.mark.parametrize("malformed", ["not-a-uuid", 123, None])
def test_establish_malformed_identifiers_fail_inside_the_span_without_database_access(
    field_name: str, malformed: Any
) -> None:
    provider, exporter = _local_provider_with_exporter()
    kwargs = _establish_kwargs(uuid.uuid4(), uuid.uuid4())
    kwargs[field_name] = malformed
    conn = ScriptedConnection([])

    with (
        injected_tracer_source(lambda name: provider.get_tracer(name)),
        pytest.raises(InvalidCommandError),
    ):
        establish_task_agent_session(_pool(conn), ScriptedAgentRuntimeAdapter([]), **kwargs)

    assert conn.executed == []
    (exported,) = exporter.get_finished_spans()
    assert exported.name == "session_runtime.establish_task_agent_session"
    assert exported.status is not None
    assert exported.status.status_code is StatusCode.ERROR
    assert exported.status.description == "InvalidCommandError"
    # Validation ran before annotation: no identifier attributes were attached.
    attributes = exported.attributes or {}
    assert WORKSPACE_ID not in attributes
    assert TASK_ID not in attributes
    if malformed is not None:
        assert str(malformed) not in str(attributes)


@pytest.mark.parametrize("malformed_role", ["producer", 7, None])
def test_establish_malformed_role_fails_inside_the_span_without_database_access(
    malformed_role: Any,
) -> None:
    provider, exporter = _local_provider_with_exporter()
    conn = ScriptedConnection([])

    with (
        injected_tracer_source(lambda name: provider.get_tracer(name)),
        pytest.raises(InvalidCommandError),
    ):
        establish_task_agent_session(
            _pool(conn),
            ScriptedAgentRuntimeAdapter([]),
            workspace_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            role=malformed_role,
            effective_configuration={},
            runtime_config=None,
        )

    assert conn.executed == []
    (exported,) = exporter.get_finished_spans()
    assert exported.status is not None
    assert exported.status.status_code is StatusCode.ERROR
    attributes = exported.attributes or {}
    assert WORKFLOW_ROLE not in attributes


def test_establish_non_adapter_runtime_is_an_invalid_command() -> None:
    conn = ScriptedConnection([])

    with pytest.raises(InvalidCommandError):
        establish_task_agent_session(
            _pool(conn),
            "not-an-adapter",  # type: ignore[arg-type]
            workspace_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            role=WorkflowRole.PRODUCER,
            effective_configuration={},
            runtime_config=None,
        )

    assert conn.executed == []


@pytest.mark.parametrize(
    "malformed_selection",
    [
        None,
        "not-a-mapping",
        [],
        {1: "non-string-key"},
        {"nested": {2: "still-not-a-string-key"}},
        {"x": float("nan")},
    ],
)
def test_establish_malformed_effective_configuration_is_an_invalid_command(
    malformed_selection: Any,
) -> None:
    """The composition-selected configuration is command shape: it is
    validated in full canonical form before any authorization, persistence,
    or telemetry effect (issue #189)."""
    conn = ScriptedConnection([])

    with pytest.raises(InvalidCommandError):
        establish_task_agent_session(
            _pool(conn),
            ScriptedAgentRuntimeAdapter([]),
            workspace_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            role=WorkflowRole.PRODUCER,
            effective_configuration=malformed_selection,
            runtime_config=None,
        )

    assert conn.executed == []


@pytest.mark.parametrize(
    "malformed_evidence", [AgentRuntimeUnavailableError("runtime unreachable"), "text", None]
)
def test_loss_malformed_evidence_fails_inside_the_span_without_database_access(
    malformed_evidence: Any,
) -> None:
    provider, exporter = _local_provider_with_exporter()
    conn = ScriptedConnection([])

    with (
        injected_tracer_source(lambda name: provider.get_tracer(name)),
        pytest.raises(InvalidCommandError),
    ):
        record_task_agent_session_lost(
            _pool(conn),
            workspace_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            role=WorkflowRole.PRODUCER,
            evidence=malformed_evidence,
        )

    assert conn.executed == []
    (exported,) = exporter.get_finished_spans()
    assert exported.name == "session_runtime.record_task_agent_session_lost"
    assert exported.status is not None
    assert exported.status.status_code is StatusCode.ERROR
    attributes = exported.attributes or {}
    assert WORKFLOW_ROLE not in attributes
    assert WORKSPACE_ID not in attributes


@pytest.mark.parametrize("malformed_role", ["reviewer", 7, None])
def test_end_malformed_command_fails_inside_the_span_without_database_access(
    malformed_role: Any,
) -> None:
    provider, exporter = _local_provider_with_exporter()
    conn = ScriptedConnection([])

    with (
        injected_tracer_source(lambda name: provider.get_tracer(name)),
        pytest.raises(InvalidCommandError),
    ):
        end_task_agent_session(
            _pool(conn),
            workspace_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            role=malformed_role,
        )

    assert conn.executed == []
    (exported,) = exporter.get_finished_spans()
    assert exported.name == "session_runtime.end_task_agent_session"
    assert exported.status is not None
    assert exported.status.status_code is StatusCode.ERROR


def test_establishment_through_the_real_cline_adapter_and_scripted_backend() -> None:
    """A real ``ClineAdapter`` over a scripted D2 backend fake participates in
    the existing CONNECTING→READY handshake: the #130 service composes the
    canonical initialization, the adapter performs exactly one readiness
    handshake over the backend (allocation + the single verbatim
    initialization send), and the durable finalize installs the exact
    external identity — with no second service-level send."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance composed upstream into the initialization."
    repository_base = "/srv/openorc/repositories"
    safe_config = {"repository_base": repository_base}
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="cline-session-1",
        initialized_at=_OBSERVED,
        snapshot={"adapter": "cline", "configuration": safe_config},
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config=safe_config),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    backend = FakeClineSdkBackend()
    backend.queue_start(ClineStartResult(session_id="cline-session-1"))
    backend.queue_send(
        "cline-session-1",
        {
            "finishReason": "completed",
            "text": json.dumps({"type": "session_ready", "schema_version": 1, "status": "READY"}),
        },
    )
    identity = ClineSessionIdentity(
        workspace_id=workspace_id,
        task_id=task_id,
        role=WorkflowRole.PRODUCER,
        connection_id=connection_id,
    )
    context = ClineConstructionContext(
        identity=identity,
        runtime_config=ClineRuntimeConfiguration(
            provider="configured-provider", model="configured-model"
        ),
        role_prompt_override=None,
        cwd=repository_base,
        workspace_root=repository_base,
    )

    class _WiredResolver(ClineConstructionContextResolver):
        def resolve_construction_context(
            self, workspace_id: Any, task_id: Any, role: WorkflowRole
        ) -> ClineConstructionContext:
            assert (workspace_id, task_id, role) == (
                workspace_id,
                task_id,
                WorkflowRole.PRODUCER,
            )
            return context

        def resolve_bound_session_context(self, session_id: str) -> None:
            return None

    adapter = ClineAdapter(backend, _WiredResolver())

    session = establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(workspace_id, task_id, effective_configuration=safe_config),
    )

    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "cline-session-1"

    # The adapter performed exactly one readiness handshake over the backend:
    # allocation in native ACT at the authorized repository base plus the
    # single verbatim canonical initialization send. No second send exists.
    operations = [call.operation for call in backend.calls()]
    assert operations == ["start", "send"]
    start_request = backend.calls()[0].request
    assert start_request is not None
    assert start_request.mode.value == "act"
    assert start_request.cwd == repository_base
    assert backend.calls()[1].prompt == compose_initialization("producer", guidance)

    # No database transaction was held across the runtime call.
    assert conn.lifecycle == _PHASE1_LIFECYCLE + _FINALIZE_LIFECYCLE


def _selected_route_binding(
    workspace_id: Any,
    role: WorkflowRole,
    connection_id: Any,
    *,
    runtime_config: dict[str, object] | None,
) -> WorkflowRoleBinding:
    """The composition-selected workflow-role route the attachment lease and
    the establishment service share (the #433 captured construction
    configuration)."""
    return WorkflowRoleBinding(
        id=uuid.uuid4(),
        workspace_id=workspace_id,
        role=role,
        connection_id=connection_id,
        runtime_config=runtime_config,
        role_prompt_override=None,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def test_establish_pins_the_composition_selected_base_agreeing_with_the_snapshot() -> None:
    """Regression (issue #189): fresh Cline construction and the durable READY
    snapshot share ONE composition-selected configuration. The durable
    Connection row carries an Owner-edited ``repository_base`` while the
    selection still carries the originally selected one: the external session
    is constructed at the selected base AND the pinned snapshot records the
    selected base — a between-reads configuration change can never make the
    constructed working directory and the pinned snapshot disagree."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance composed upstream into the initialization."
    selected_base = "/srv/selected/repositories"
    edited_base = "/srv/edited/repositories"
    selected_configuration = {"repository_base": selected_base}
    durable_safe_config = {"repository_base": edited_base}
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="cline-session-1",
        initialized_at=_OBSERVED,
        snapshot={
            "adapter": "cline",
            "configuration": selected_configuration,
            "runtime_config": {
                "cline": {"provider": "configured-provider", "model": "configured-model"}
            },
        },
    )
    conn = ScriptedConnection(
        [
            # Phase 1: service reads — workspace, barrier, task, binding, and
            # the admitted Connection carrying the EDITED safe_config. The
            # #376 configured pair is carried IN as the composition selection
            # (never re-read here) and shared with the resolver below.
            _ws_row(workspace_id, owner_profile_id, guidance=guidance),
            _BARRIER_ROW,
            _task_row(workspace_id),
            _session_row(workspace_id, task_id, "producer", connection_id),
            _connection_row(workspace_id, connection_id, safe_config=durable_safe_config),
            # Phase 3: the durable resolver's fresh reads — the binding and
            # the admitted Connection (again carrying the EDITED safe_config,
            # which must not be substituted for the selection). The resolver
            # consumes the SAME selected route the establishment carries.
            _session_row(workspace_id, task_id, "producer", connection_id),
            _connection_row(workspace_id, connection_id, safe_config=durable_safe_config),
            # Phase 4: finalize reads — workspace, barrier, initialize write.
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            ready_row,
        ]
    )
    backend = FakeClineSdkBackend()
    backend.queue_start(ClineStartResult(session_id="cline-session-1"))
    backend.queue_send(
        "cline-session-1",
        {
            "finishReason": "completed",
            "text": json.dumps({"type": "session_ready", "schema_version": 1, "status": "READY"}),
        },
    )
    selected_route = _selected_route_binding(
        workspace_id,
        WorkflowRole.PRODUCER,
        connection_id,
        runtime_config={"cline": {"provider": "configured-provider", "model": "configured-model"}},
    )
    resolver = DurableClineConstructionContextResolver(
        _pool(conn),
        bootstrap_repository_base=selected_base,
        selected_role_route=selected_route,
    )
    adapter = ClineAdapter(backend, resolver)

    session = establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(
            workspace_id,
            task_id,
            effective_configuration=selected_configuration,
            runtime_config={
                "cline": {"provider": "configured-provider", "model": "configured-model"}
            },
        ),
    )

    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    assert session.external_session_id == "cline-session-1"

    # The fresh construction ran at the SELECTED base, not the edited one.
    start_calls = [call for call in backend.calls() if call.operation == "start"]
    assert len(start_calls) == 1
    assert start_calls[0].request is not None
    assert start_calls[0].request.cwd == selected_base
    assert start_calls[0].request.workspace_root == selected_base

    # The pinned READY snapshot records exactly the selected configuration —
    # never the since-edited durable safe_config.
    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    assert update_params[1].obj == {
        "adapter": "cline",
        "configuration": selected_configuration,
        "runtime_config": {
            "cline": {"provider": "configured-provider", "model": "configured-model"}
        },
    }
    assert update_params[1].obj["configuration"]["repository_base"] == selected_base

    # No database transaction was held across the runtime call: Phase 1,
    # then the resolver's two reads inside the runtime call, then finalize.
    assert conn.lifecycle == (
        _PHASE1_LIFECYCLE + ["pool_enter", "pool_exit"] * 2 + _FINALIZE_LIFECYCLE
    )


def test_establish_pins_the_selected_runtime_config_agreeing_with_the_snapshot() -> None:
    """Regression (#376 review, issue #433): the adapter-specific runtime
    configuration the READY snapshot records is the exact composition-selected
    configuration carried into the establishment — the configuration the
    fresh session was constructed with — never a second, independently timed
    durable route read. Establishment never reads the mutable route at all,
    so a between-reads configuration change cannot make the constructed
    session's configuration and the pinned snapshot disagree; a changed route
    remains future admission state (issue #189)."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance composed upstream into the initialization."
    safe_config = {"repository_base": "/srv/selected/repositories"}
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
        snapshot={
            "adapter": "cline",
            "configuration": safe_config,
            "runtime_config": {
                "cline": {"provider": "selected-provider", "model": "selected-model"}
            },
        },
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config=safe_config),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = FakeAgentRuntimeAdapter(
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
        lifecycle=conn.lifecycle,
    )
    adapter.queue_creation(session_ready_candidate())

    session = establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(
            workspace_id,
            task_id,
            effective_configuration=safe_config,
            runtime_config={"cline": {"provider": "selected-provider", "model": "selected-model"}},
        ),
    )

    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    # The pinned READY snapshot records exactly the selected pair.
    assert update_params[1].obj == {
        "adapter": "cline",
        "configuration": safe_config,
        "runtime_config": {"cline": {"provider": "selected-provider", "model": "selected-model"}},
    }
    # The mutable route is never read at establishment: the pair arrived as
    # the composition selection shared with the construction context.
    route_reads = [sql for sql, _ in conn.executed if "workflow_role_bindings" in sql]
    assert route_reads == []
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"] + _FINALIZE_LIFECYCLE


def test_establish_pins_the_selected_reasoning_effort_agreeing_with_the_snapshot() -> None:
    """The optional reasoning-effort preference (issue #435) rides the same
    captured-selection provenance contract: the READY snapshot records the
    exact composition-selected runtime configuration including the effort,
    never a second, independently timed durable route read. The preceding
    pair-only regression above stands unchanged, so historical pair-only
    snapshots still project exactly as stored."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    guidance = "Owner-authored guidance composed upstream into the initialization."
    safe_config = {"repository_base": "/srv/selected/repositories"}
    selected_runtime_config = {
        "cline": {
            "provider": "selected-provider",
            "model": "selected-model",
            "reasoning_effort": "high",
        }
    }
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
        snapshot={
            "adapter": "cline",
            "configuration": safe_config,
            "runtime_config": selected_runtime_config,
        },
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config=safe_config),
        guidance=guidance,
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = FakeAgentRuntimeAdapter(
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
        lifecycle=conn.lifecycle,
    )
    adapter.queue_creation(session_ready_candidate())

    session = establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(
            workspace_id,
            task_id,
            effective_configuration=safe_config,
            runtime_config=dict(selected_runtime_config),
        ),
    )

    assert session.lifecycle_status is TaskSessionLifecycleStatus.READY
    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    # The pinned READY snapshot records exactly the selected pair plus effort.
    assert update_params[1].obj == {
        "adapter": "cline",
        "configuration": safe_config,
        "runtime_config": selected_runtime_config,
    }
    # The mutable route is never read at establishment: the selection arrived
    # as the composition selection shared with the construction context.
    route_reads = [sql for sql, _ in conn.executed if "workflow_role_bindings" in sql]
    assert route_reads == []
    assert conn.lifecycle == _PHASE1_LIFECYCLE + ["create_session"] + _FINALIZE_LIFECYCLE


def test_establish_records_an_unconfigured_route_as_an_absent_capture() -> None:
    """Unconfigured-route behavior (issue #433): an unconfigured workflow-role
    route honestly records no runtime configuration — never a zero-substituted
    value — and the snapshot capture stays absent."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    safe_config = {"repository_base": "/srv/selected/repositories"}
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
        snapshot={"adapter": "cline", "configuration": safe_config},
    )
    conn = _establish_results(
        workspace_id,
        owner_profile_id,
        task_id,
        connection_id,
        binding_row=_session_row(workspace_id, task_id, "producer", connection_id),
        connection_row=_connection_row(workspace_id, connection_id, safe_config=safe_config),
        finalize_results=[_ws_row(workspace_id, owner_profile_id), _BARRIER_ROW, ready_row],
    )
    adapter = FakeAgentRuntimeAdapter(
        reported_provider="fake-provider",
        reported_model="fake-model",
        reported_runtime_version="fake-1.2.3",
        lifecycle=conn.lifecycle,
    )
    adapter.queue_creation(session_ready_candidate())

    establish_task_agent_session(
        _pool(conn),
        adapter,
        **_establish_kwargs(workspace_id, task_id, effective_configuration=safe_config),
    )

    update_params = _initialize_updates(conn)[0][1]
    assert update_params is not None
    assert update_params[1].obj == {"adapter": "cline", "configuration": safe_config}


@pytest.mark.parametrize("mode", ["disabled", "missing", "cross-workspace"])
def test_fresh_cline_construction_fails_closed_on_an_ineligible_admitted_connection(
    mode: str,
) -> None:
    """Regression (issue #189): a CONNECTING binding whose admitted Connection
    has been disabled (or has disappeared / become mis-scoped) since
    admission never reaches a backend effect: the durable resolver verifies
    the exact admitted Connection before supplying construction inputs, and
    the adapter fails closed before any runtime start."""
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding_row = _session_row(workspace_id, task_id, "producer", connection_id)
    connection_row = {
        "disabled": _connection_row(workspace_id, connection_id, enabled=False),
        "missing": None,
        "cross-workspace": _connection_row(uuid.uuid4(), connection_id),
    }[mode]
    conn = ScriptedConnection([binding_row, connection_row])
    backend = FakeClineSdkBackend()
    resolver = DurableClineConstructionContextResolver(
        _pool(conn),
        bootstrap_repository_base="/srv/selected/repositories",
        selected_role_route=_selected_route_binding(
            workspace_id,
            WorkflowRole.PRODUCER,
            connection_id,
            runtime_config={
                "cline": {"provider": "configured-provider", "model": "configured-model"}
            },
        ),
    )
    adapter = ClineAdapter(backend, resolver)

    with pytest.raises(AgentRuntimeConfigurationRejectedError):
        adapter.create_session(
            AgentSessionCreationRequest(
                workspace_id=workspace_id,
                task_id=task_id,
                role=WorkflowRole.PRODUCER,
                initialization=compose_initialization("producer", "guidance"),
            )
        )

    # The refusal happened in the resolver: no backend effect at all.
    assert backend.calls() == ()


# --- the detached session establishment dispatch (issue #324) ------------------


class _DetachedAdapterDouble(AgentRuntimeAdapter):
    """A detached-capable adapter double: the two capability methods are
    scripted; the blocking universal operations assert they are never used."""

    def __init__(
        self,
        allocation: AgentSessionAllocation,
        admission_outcomes: list[Any],
        *,
        allocation_error: Exception | None = None,
        lifecycle: list[str] | None = None,
    ) -> None:
        self._allocation = allocation
        self._admission_outcomes = list(admission_outcomes)
        self._allocation_error = allocation_error
        self.allocation_requests: list[AgentSessionCreationRequest] = []
        self.admissions: list[tuple[str, str]] = []
        self.lifecycle = lifecycle if lifecycle is not None else []

    def allocate_detached_session(self, request: AgentSessionCreationRequest) -> Any:
        self.allocation_requests.append(request)
        self.lifecycle.append("allocate")
        if self._allocation_error is not None:
            raise self._allocation_error
        return self._allocation

    def admit_detached_turn(self, session_id: str, content: str) -> Any:
        self.admissions.append((session_id, content))
        self.lifecycle.append("admit")
        outcome = self._admission_outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def create_session(self, request: AgentSessionCreationRequest) -> Any:
        raise AssertionError("the detached dispatch never performs the blocking handshake")

    def send(self, session_id: str, message: str, *, expected_family: Any = None) -> Any:
        raise AssertionError("the detached dispatch never performs a blocking send")

    def realize_control(self, session_id: str, interaction: Any, **kwargs: Any) -> Any:
        raise AssertionError("the detached dispatch never realizes controls")


class _RecordingRegistrar:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self._error = error

    def register_establishment_session(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)
        if self._error is not None:
            raise self._error


def _initialization_receipt_row(
    workspace_id: Any,
    task_id: Any,
    session_id: Any,
    *,
    status: str = "claimed",
    run_id: str | None = None,
    external_session_id: str = "ext-9",
) -> tuple[Any, ...]:
    admitted_at = _OBSERVED if status == "admitted" else None
    settled_at = _OBSERVED if status in ("settled", "refused") else None
    return (
        uuid.uuid4(),
        workspace_id,
        task_id,
        session_id,
        "session_initialization",
        "planning_bootstrap_claim",
        uuid.uuid4(),
        "session_ready",
        run_id,
        status,
        {},
        None,
        _OBSERVED,
        admitted_at,
        settled_at,
        _OBSERVED,
        external_session_id,
        {"adapter": "cline", "configuration": {}},
        None,
        None,
    )


def _dispatch_results(
    workspace_id: Any,
    owner_profile_id: Any,
    task_id: Any,
    connection_id: Any,
    *,
    binding_row: tuple[Any, ...],
    connection_row: tuple[Any, ...] | None = None,
    outstanding_receipt: tuple[Any, ...] | None = None,
    receipt_row: tuple[Any, ...] | None = None,
    attach_receipt_rows: list[tuple[Any, ...]] | None = None,
    final_binding_row: tuple[Any, ...] | None = None,
) -> list[_CannedResult]:
    """The detached dispatch's canned statement sequence, in order."""
    results: list[_CannedResult] = [
        _ws_row(workspace_id, owner_profile_id),
        _BARRIER_ROW,
        _task_row(workspace_id),
        binding_row,
        connection_row
        if connection_row is not None
        else _connection_row(workspace_id, connection_id),
        outstanding_receipt,  # the replay guard's outstanding-receipt read
    ]
    if receipt_row is not None:
        results.append(receipt_row)  # the provisional receipt insert
    if attach_receipt_rows is not None:
        # The acknowledgement attach: the entry Task-row lock (issue #575),
        # the for-update lock, the runId attach, and the staged read.
        results.append(_task_row(workspace_id))
        results.extend(attach_receipt_rows)
        results.append(None)  # no staged early completion
    if final_binding_row is not None:
        results.append(final_binding_row)  # the post-attach binding reload
    return results


def _dispatch_kwargs(
    workspace_id: Any,
    task_id: Any,
    *,
    effective_configuration: Any = None,
    runtime_config: dict[str, object] | None = None,
) -> dict[str, Any]:
    return {
        "workspace_id": workspace_id,
        "task_id": task_id,
        "role": WorkflowRole.PRODUCER,
        "effective_configuration": (
            {} if effective_configuration is None else effective_configuration
        ),
        "runtime_config": runtime_config,
        "original_attempt_kind": OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        "original_attempt_id": uuid.uuid4(),
    }


def test_detached_dispatch_enqueues_the_initialization_and_leaves_connecting() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
            attach_receipt_rows=[
                receipt_row,
                _initialization_receipt_row(
                    workspace_id, task_id, binding[0], status="admitted", run_id="run-324"
                ),
            ],
            final_binding_row=binding,
        )
    )
    registrar = _RecordingRegistrar()
    adapter = _DetachedAdapterDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [AgentTurnAdmission(turn_reference="run-324")],
    )

    outcome = dispatch_task_agent_session_establishment(
        _pool(conn),
        adapter,  # type: ignore[arg-type]
        **_dispatch_kwargs(workspace_id, task_id),
        observation_registrar=registrar,  # type: ignore[arg-type]
    )

    # The binding stays CONNECTING with a NULL external identity: Hub
    # admission is never readiness and never a bound identity.
    assert outcome.task_agent_session.external_session_id is None
    assert outcome.task_agent_session.lifecycle_status is TaskSessionLifecycleStatus.CONNECTING
    assert outcome.receipt is not None
    # The acknowledgement attach consumed no staged completion: the receipt
    # is admitted with its acknowledged runId, and the binding is untouched.
    assert outcome.receipt.status is TaskDetachedTurnReceiptStatus.ADMITTED
    assert outcome.receipt.admitted_turn_reference == "run-324"
    assert outcome.receipt.created_external_session_id == "ext-9"
    # The promptless allocation and the verbatim enqueue; never a send.
    assert adapter.allocation_requests[0].initialization != ""
    assert adapter.admissions == [("ext-9", adapter.allocation_requests[0].initialization)]
    assert adapter.lifecycle == ["allocate", "admit"]
    # The positively-required pre-enqueue observation registration.
    assert registrar.calls == [
        {
            "workspace_id": workspace_id,
            "task_id": task_id,
            "task_agent_session_id": binding[0],
            "connection_id": connection_id,
            "external_session_id": "ext-9",
        }
    ]
    inserts = [
        sql for sql, _ in conn.executed if "insert into openorc.task_hub_run_receipts" in sql
    ]
    assert len(inserts) == 1


def test_repeated_detached_dispatch_is_an_idempotent_no_op() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    outstanding = _initialization_receipt_row(workspace_id, task_id, binding[0])
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            outstanding_receipt=outstanding,
        )
    )
    adapter = _DetachedAdapterDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [],
    )

    outcome = dispatch_task_agent_session_establishment(
        _pool(conn),
        adapter,  # type: ignore[arg-type]
        **_dispatch_kwargs(workspace_id, task_id),
        observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
    )

    # The outstanding receipt is the proof: no second allocation, enqueue,
    # registration, or insert ever happens.
    assert outcome.receipt is not None
    assert outcome.receipt.status is TaskDetachedTurnReceiptStatus.CLAIMED
    assert outcome.receipt.created_external_session_id == "ext-9"
    assert adapter.allocation_requests == []
    assert adapter.admissions == []
    assert not any("insert into openorc.task_hub_run_receipts" in sql for sql, _ in conn.executed)


def test_detached_dispatch_refusal_marks_the_receipt_refused() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    refused_row = _initialization_receipt_row(workspace_id, task_id, binding[0], status="refused")
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
        )
        + [refused_row]  # the pre-effect refusal record
    )

    with pytest.raises(ExternalOperationRejectedError):
        dispatch_task_agent_session_establishment(
            _pool(conn),
            _DetachedAdapterDouble(
                AgentSessionAllocation(external_session_id="ext-9"),
                [AgentSessionNotFoundError("session not found")],
            ),  # type: ignore[arg-type]
            **_dispatch_kwargs(workspace_id, task_id),
            observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
        )

    refusals = [sql for sql, _ in conn.executed if "set status = 'refused'" in sql]
    assert len(refusals) == 1


def test_detached_dispatch_uncertain_admission_keeps_the_receipt_claimed() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
        )
    )

    with pytest.raises(ExternalOperationUncertainError):
        dispatch_task_agent_session_establishment(
            _pool(conn),
            _DetachedAdapterDouble(
                AgentSessionAllocation(external_session_id="ext-9"),
                [AgentRuntimeTimeoutError("the admission timed out")],
            ),  # type: ignore[arg-type]
            **_dispatch_kwargs(workspace_id, task_id),
            observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
        )

    # The receipt stays conservatively claimed: an uncertain admission is
    # never reclassified and never re-dispatched.
    assert not any("set status = 'refused'" in sql for sql, _ in conn.executed)


def test_registration_refusal_is_a_proven_pre_effect_failure() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    refused_row = _initialization_receipt_row(workspace_id, task_id, binding[0], status="refused")
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
        )
        + [refused_row]
    )

    with pytest.raises(ObservationRegistrationRefusedError):
        adapter = _DetachedAdapterDouble(
            AgentSessionAllocation(external_session_id="ext-9"),
            [],
        )
        dispatch_task_agent_session_establishment(
            _pool(conn),
            adapter,  # type: ignore[arg-type]
            **_dispatch_kwargs(workspace_id, task_id),
            observation_registrar=_RecordingRegistrar(
                error=ObservationRegistrationRefusedError(
                    "at capacity", reason="observer_at_capacity"
                )
            ),  # type: ignore[arg-type]
        )

    # The enqueue never happened and the receipt was marked refused so a
    # never-dispatched run cannot hold the session's single-outstanding slot.
    assert adapter.admissions == []
    inserts = [
        sql for sql, _ in conn.executed if "insert into openorc.task_hub_run_receipts" in sql
    ]
    assert len(inserts) == 1
    refusals = [sql for sql, _ in conn.executed if "set status = 'refused'" in sql]
    assert len(refusals) == 1


def test_already_ready_dispatch_is_idempotent_success() -> None:
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    ready_row = _session_row(
        workspace_id,
        task_id,
        "producer",
        connection_id,
        lifecycle_status="ready",
        external_session_id="ext-1",
        initialized_at=_OBSERVED,
    )
    conn = ScriptedConnection(
        [
            _ws_row(workspace_id, owner_profile_id),
            _BARRIER_ROW,
            _task_row(workspace_id),
            ready_row,
            None,  # the idempotent re-entry's outstanding-receipt read
        ]
    )
    adapter = _DetachedAdapterDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [],
    )

    outcome = dispatch_task_agent_session_establishment(
        _pool(conn),
        adapter,  # type: ignore[arg-type]
        **_dispatch_kwargs(workspace_id, task_id),
        observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
    )

    assert outcome.task_agent_session.external_session_id == "ext-1"
    assert outcome.receipt is None
    assert adapter.allocation_requests == []


def test_unproven_enqueue_rejection_leaves_the_receipt_claimed_and_uncertain() -> None:
    """Issue #324 review fix: ``enqueue`` is effectful, so an unproven SDK
    rejection of the admission is an uncertain outcome — the receipt stays
    conservatively claimed (never REFUSED) because a run may have been
    admitted while the correlation evidence must stay outstanding."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
        )
    )
    adapter = _DetachedAdapterDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [
            AgentRuntimeDeliveryUncertainError(
                "the enqueue outcome is unknown whether it took effect"
            )
        ],
    )

    with pytest.raises(ExternalOperationUncertainError):
        dispatch_task_agent_session_establishment(
            _pool(conn),
            adapter,  # type: ignore[arg-type]
            **_dispatch_kwargs(workspace_id, task_id),
            observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
        )

    # The unproven rejection never reclassifies the receipt: no refusal write
    # exists and the claimed receipt stays the outstanding correlation
    # evidence.
    assert not any("set status = 'refused'" in sql for sql, _ in conn.executed)
    inserts = [
        sql for sql, _ in conn.executed if "insert into openorc.task_hub_run_receipts" in sql
    ]
    assert len(inserts) == 1


def test_recognized_hub_admission_refusal_marks_the_receipt_refused() -> None:
    """Issue #324 review fix: a recognized Hub admission refusal
    (``run_admission_rejected``/``hub_draining``) is a positively proven
    pre-effect refusal — the dispatch classifies it known and marks the
    initialization receipt REFUSED so a never-admitted run cannot hold the
    session's single-outstanding slot."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    refused_row = _initialization_receipt_row(workspace_id, task_id, binding[0], status="refused")
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
        )
        + [refused_row]
    )
    adapter = _DetachedAdapterDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [AgentRuntimeUnavailableError("the hub refused the enqueue ('run_admission_rejected')")],
    )

    with pytest.raises(ExternalOperationRejectedError):
        dispatch_task_agent_session_establishment(
            _pool(conn),
            adapter,  # type: ignore[arg-type]
            **_dispatch_kwargs(workspace_id, task_id),
            observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
        )

    refusals = [sql for sql, _ in conn.executed if "set status = 'refused'" in sql]
    assert len(refusals) == 1
    # The admission attempt itself was made (and refused); the acknowledged
    # correlation evidence is the refused receipt, and no attach followed.
    assert len(adapter.admissions) == 1
    assert not any(
        "update openorc.task_hub_run_receipts" in sql and "set status = 'admitted'" in sql
        for sql, _ in conn.executed
    )


class _AdmissionSnapshotDouble(_DetachedAdapterDouble):
    """Detached adapter double recording the #564 scoped diagnostic context
    at its admission boundary — the regression witness that the detached
    establishment dispatch binds the positively known identifiers."""

    def __init__(self, allocation: Any, admission_outcomes: list[Any]) -> None:
        super().__init__(allocation, admission_outcomes)
        self.admission_snapshots: list[Any] = []

    def admit_detached_turn(self, session_id: str, content: str) -> Any:
        self.admission_snapshots.append(admission_diagnostic_context_snapshot())
        return super().admit_detached_turn(session_id, content)


def test_detached_establishment_admission_binds_the_real_identifiers() -> None:
    """The detached establishment admission binds the exact Workspace, Task,
    operation, just-recorded provisional receipt id, and the attempt's OWN
    kind/id around the enqueue call (issue #612); nothing is invented and
    the binding never leaks past the call."""
    owner_profile_id = uuid.uuid4()
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    connection_id = uuid.uuid4()
    binding = _session_row(workspace_id, task_id, "producer", connection_id)
    receipt_row = _initialization_receipt_row(workspace_id, task_id, binding[0])
    conn = ScriptedConnection(
        _dispatch_results(
            workspace_id,
            owner_profile_id,
            task_id,
            connection_id,
            binding_row=binding,
            receipt_row=receipt_row,
            attach_receipt_rows=[
                receipt_row,
                _initialization_receipt_row(
                    workspace_id, task_id, binding[0], status="admitted", run_id="run-324"
                ),
            ],
            final_binding_row=binding,
        )
    )
    kwargs = _dispatch_kwargs(workspace_id, task_id)
    adapter = _AdmissionSnapshotDouble(
        AgentSessionAllocation(external_session_id="ext-9"),
        [AgentTurnAdmission(turn_reference="run-324")],
    )

    dispatch_task_agent_session_establishment(
        _pool(conn),
        adapter,  # type: ignore[arg-type]
        **kwargs,
        observation_registrar=_RecordingRegistrar(),  # type: ignore[arg-type]
    )

    assert len(adapter.admission_snapshots) == 1
    snapshot = adapter.admission_snapshots[0]
    assert snapshot is not None
    assert snapshot.workspace_id == str(workspace_id)
    assert snapshot.task_id == str(task_id)
    assert snapshot.operation == "session_initialization"
    assert snapshot.receipt_id == str(receipt_row[0])
    assert snapshot.attempt_kind == "planning_bootstrap_claim"
    assert snapshot.attempt_id == str(kwargs["original_attempt_id"])
    assert snapshot.send_claim_id is None
    assert admission_diagnostic_context_snapshot() is None
