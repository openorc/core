"""Focused Task telemetry snapshot read tests (issue #424).

The projection's own behavior: authorization strictly before any binding
enumeration or runtime access, exact role/session routing over the Task's
own existing durable bindings, per-session degradation to honestly unknown
facts (capability-less runtimes, failed reads, foreign snapshot identities,
non-READY bindings), and the post-I/O revalidation that fails closed on a
changed binding or lost currentness. Fake-backed only; no live runtime, no
new qualification, and no repetition of the G5a adapter matrices.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast

import pytest

from openorc.adapters.agent_runtime.telemetry import (
    RuntimeTelemetrySnapshot,
    TelemetryAvailability,
    TelemetryFact,
    TelemetryFreshness,
    TelemetryUsage,
    unknown_snapshot,
)
from openorc.domain.connections import WorkflowRole
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import task_telemetry_projection as telemetry_module
from openorc.services.cline_attachment import ClineAttachmentPhase
from openorc.services.errors import ConflictError, InvalidCommandError, NotFoundError
from openorc.services.task_telemetry_projection import (
    TaskSessionTelemetry,
    build_cline_telemetry_factory,
    project_task_telemetry_snapshot,
)

_WORKSPACE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_PROFILE_ID = uuid.uuid4()
_NOW = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
_POOL = cast(DatabasePool, None)


def _binding(
    role: WorkflowRole,
    *,
    status: TaskSessionLifecycleStatus = TaskSessionLifecycleStatus.READY,
    external: str | None = "ext-session",
) -> TaskAgentSession:
    return TaskAgentSession(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        role=role,
        connection_id=uuid.uuid4(),
        external_session_id=external,
        lifecycle_status=status,
        effective_config_snapshot=(
            {"repository_base": "/repo/base"} if external is not None else None
        ),
        reported_provider=None,
        reported_model=None,
        reported_runtime_version=None,
        initialized_at=_NOW if external is not None else None,
        ended_at=_NOW if status is TaskSessionLifecycleStatus.ENDED else None,
        created_at=_NOW,
        updated_at=_NOW,
    )


def _snapshot(session_id: str) -> RuntimeTelemetrySnapshot:
    return RuntimeTelemetrySnapshot(
        session_id=session_id,
        connectivity=TelemetryFact(
            TelemetryAvailability.OBSERVED, "connected", TelemetryFreshness.FRESH
        ),
        health=TelemetryFact(TelemetryAvailability.UNKNOWN),
        work=TelemetryFact(TelemetryAvailability.OBSERVED, "working"),
        root_usage=TelemetryFact(
            TelemetryAvailability.OBSERVED, TelemetryUsage(input_tokens=0, cost_usd=0.0)
        ),
        aggregate_usage=TelemetryFact(
            TelemetryAvailability.OBSERVED,
            TelemetryUsage(input_tokens=12, output_tokens=34, cost_usd=0.0),
        ),
        reported_provider=TelemetryFact(TelemetryAvailability.OBSERVED, "cline"),
        reported_model=TelemetryFact(TelemetryAvailability.UNKNOWN),
        context_window_tokens=TelemetryFact(TelemetryAvailability.UNSUPPORTED),
        context_used_tokens=TelemetryFact(TelemetryAvailability.OBSERVED, 1024),
    )


class _ScriptedRuntime:
    """A duck-typed runtime double exposing only the telemetry reader."""

    def __init__(self, result: Any) -> None:
        self._result = result
        self.reads: list[str] = []

    def read_telemetry_snapshot(self, session_id: str) -> Any:
        self.reads.append(session_id)
        result = self._result
        if isinstance(result, Exception):
            raise result
        return result


class _RecordingFactory:
    """The deferred attachment factory double: records and leases fakes."""

    def __init__(self, runtimes: dict[str, Any]) -> None:
        self._runtimes = runtimes
        self.attached: list[TaskAgentSession] = []
        self.released = 0

    def __call__(self, session: TaskAgentSession) -> Any:
        assert session.external_session_id is not None
        self.attached.append(session)
        runtime = self._runtimes.get(session.external_session_id)

        @contextmanager
        def lease() -> Any:
            try:
                yield runtime
            finally:
                self.released += 1

        return lease()


class _Wiring:
    """The monkeypatched persistence/authorization seam with call records."""

    def __init__(self) -> None:
        self.task_calls: list[tuple[Any, ...]] = []
        self.account_calls = 0
        self.listed: list[Any] = []
        self.by_id: list[Any] = []


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    *,
    bindings: list[TaskAgentSession],
    task_results: list[Any] | None = None,
    revalidated: dict[Any, TaskAgentSession | None] | None = None,
) -> _Wiring:
    wiring = _Wiring()

    @contextmanager
    def _fake_tx(pool: Any) -> Any:
        yield pool

    monkeypatch.setattr(telemetry_module, "composed_transaction", _fake_tx)
    monkeypatch.setattr(
        telemetry_module,
        "require_account_operational",
        lambda pool, *, profile_id: setattr(wiring, "account_calls", wiring.account_calls + 1),
    )

    results = list(task_results or [None, None])

    def _task(pool: Any, *, profile_id: Any, workspace_id: Any, task_id: Any) -> None:
        outcome = results.pop(0) if results else None
        if isinstance(outcome, Exception):
            raise outcome
        wiring.task_calls.append((profile_id, workspace_id, task_id))

    monkeypatch.setattr(telemetry_module, "require_workspace_task", _task)
    monkeypatch.setattr(
        telemetry_module,
        "list_task_agent_sessions",
        lambda pool, *, task_id: (wiring.listed.append(task_id), list(bindings))[1],
    )

    current = revalidated or {}

    def _by_id(pool: Any, *, task_agent_session_id: Any) -> TaskAgentSession | None:
        wiring.by_id.append(task_agent_session_id)
        for binding in bindings:
            if binding.id == task_agent_session_id:
                return current.get(task_agent_session_id, binding)
        return current.get(task_agent_session_id)

    monkeypatch.setattr(telemetry_module, "get_task_agent_session_by_id", _by_id)
    return wiring


def test_the_authorized_snapshot_reads_each_ready_session_verbatim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    reviewer = _binding(WorkflowRole.REVIEWER, external="rev-1")
    wiring = _wire(monkeypatch, bindings=[producer, reviewer])
    factory = _RecordingFactory(
        {
            "prod-1": _ScriptedRuntime(_snapshot("prod-1")),
            "rev-1": _ScriptedRuntime(unknown_snapshot("rev-1")),
        }
    )

    projection = project_task_telemetry_snapshot(
        _POOL,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        telemetry_runtime_factory=factory,
    )

    assert wiring.task_calls == [(_PROFILE_ID, _WORKSPACE_ID, _TASK_ID)] * 2
    assert wiring.account_calls == 2
    assert wiring.listed == [_TASK_ID]
    assert [entry.task_agent_session_id for entry in projection.sessions] == [
        producer.id,
        reviewer.id,
    ]
    producer_entry, reviewer_entry = projection.sessions
    assert producer_entry.snapshot is not None
    assert producer_entry.snapshot.session_id == "prod-1"
    assert producer_entry.snapshot.connectivity.value == "connected"
    assert producer_entry.snapshot.context_window_tokens.availability is (
        TelemetryAvailability.UNSUPPORTED
    )
    # Genuine zeros survive; absence stays unknown.
    assert producer_entry.snapshot.root_usage.value is not None
    assert producer_entry.snapshot.root_usage.value.input_tokens == 0
    assert producer_entry.snapshot.root_usage.value.cost_usd == 0.0
    assert producer_entry.snapshot.reported_model.availability is TelemetryAvailability.UNKNOWN
    assert reviewer_entry.snapshot is not None
    assert reviewer_entry.snapshot.connectivity.availability is TelemetryAvailability.UNKNOWN
    assert factory.attached == [producer, reviewer]
    assert factory.released == 2
    assert wiring.by_id == [producer.id, reviewer.id]


def test_authorization_precedes_any_binding_enumeration_or_runtime_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wiring = _wire(
        monkeypatch,
        bindings=[_binding(WorkflowRole.PRODUCER)],
        task_results=[NotFoundError("absent task")],
    )
    factory = _RecordingFactory({})

    with pytest.raises(NotFoundError):
        project_task_telemetry_snapshot(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            telemetry_runtime_factory=factory,
        )

    assert len(wiring.task_calls) == 0
    assert wiring.account_calls == 1
    assert wiring.listed == []
    assert factory.attached == []


def test_non_ready_sessions_report_unknown_without_runtime_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connecting = _binding(
        WorkflowRole.PRODUCER,
        status=TaskSessionLifecycleStatus.CONNECTING,
        external=None,
    )
    ended = _binding(WorkflowRole.REVIEWER, status=TaskSessionLifecycleStatus.ENDED)
    wiring = _wire(monkeypatch, bindings=[connecting, ended])
    factory = _RecordingFactory({})

    projection = project_task_telemetry_snapshot(
        _POOL,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        telemetry_runtime_factory=factory,
    )

    assert [entry.snapshot for entry in projection.sessions] == [None, None]
    assert [entry.lifecycle_status for entry in projection.sessions] == [
        TaskSessionLifecycleStatus.CONNECTING,
        TaskSessionLifecycleStatus.ENDED,
    ]
    assert factory.attached == []
    assert wiring.by_id == []


def test_capability_less_and_failing_reads_degrade_to_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    reviewer = _binding(WorkflowRole.REVIEWER, external="rev-1")
    _wire(monkeypatch, bindings=[producer, reviewer])
    factory = _RecordingFactory({"prod-1": object(), "rev-1": RuntimeError("backend unavailable")})

    projection = project_task_telemetry_snapshot(
        _POOL,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        telemetry_runtime_factory=factory,
    )

    assert [entry.snapshot for entry in projection.sessions] == [None, None]
    assert factory.released == 2


def test_a_foreign_snapshot_identity_never_projects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    _wire(monkeypatch, bindings=[producer])
    factory = _RecordingFactory({"prod-1": _ScriptedRuntime(_snapshot("other-session"))})

    projection = project_task_telemetry_snapshot(
        _POOL,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        telemetry_runtime_factory=factory,
    )

    assert list(projection.sessions) == [
        TaskSessionTelemetry(
            task_agent_session_id=producer.id,
            role=producer.role,
            lifecycle_status=producer.lifecycle_status,
            snapshot=None,
        )
    ]


def test_a_changed_binding_fails_closed_after_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    changed = _binding(WorkflowRole.PRODUCER, external="moved-on")
    object.__setattr__(changed, "id", producer.id)
    _wire(monkeypatch, bindings=[producer], revalidated={producer.id: changed})
    factory = _RecordingFactory({"prod-1": _ScriptedRuntime(_snapshot("prod-1"))})

    with pytest.raises(ConflictError):
        project_task_telemetry_snapshot(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            telemetry_runtime_factory=factory,
        )


def test_lost_currentness_after_the_read_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    _wire(monkeypatch, bindings=[producer], revalidated={producer.id: None})
    factory = _RecordingFactory({"prod-1": _ScriptedRuntime(_snapshot("prod-1"))})

    with pytest.raises(ConflictError):
        project_task_telemetry_snapshot(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            telemetry_runtime_factory=factory,
        )


def test_lost_authorization_after_the_read_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _binding(WorkflowRole.PRODUCER, external="prod-1")
    _wire(
        monkeypatch,
        bindings=[producer],
        task_results=[None, NotFoundError("moved on")],
    )
    factory = _RecordingFactory({"prod-1": _ScriptedRuntime(_snapshot("prod-1"))})

    with pytest.raises(NotFoundError):
        project_task_telemetry_snapshot(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            telemetry_runtime_factory=factory,
        )


def test_malformed_command_shape_is_invalid_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wiring = _wire(monkeypatch, bindings=[])

    with pytest.raises(InvalidCommandError):
        project_task_telemetry_snapshot(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            telemetry_runtime_factory=None,  # type: ignore[arg-type]
        )

    assert wiring.task_calls == []
    assert wiring.listed == []


def test_binding_enumeration_is_scoped_to_the_exact_task_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    foreign = _binding(WorkflowRole.PRODUCER)
    object.__setattr__(foreign, "workspace_id", uuid.uuid4())
    own = _binding(WorkflowRole.REVIEWER, external="rev-1")
    _wire(monkeypatch, bindings=[foreign, own])
    factory = _RecordingFactory({"rev-1": _ScriptedRuntime(_snapshot("rev-1"))})

    projection = project_task_telemetry_snapshot(
        _POOL,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        telemetry_runtime_factory=factory,
    )

    assert [entry.task_agent_session_id for entry in projection.sessions] == [own.id]
    assert factory.attached == [own]


def test_the_production_factory_composes_the_observational_attachment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The production telemetry lease attaches the exact BOUND binding with
    NO usage observation of any kind (issue #424, as consolidated by issue
    #446): no attachment ever registers an observer or checkpoints cost, so
    the read-and-discard contract holds at the composition seam."""
    recorded: dict[str, Any] = {}

    @contextmanager
    def _fake_attach(pool: Any, **kwargs: Any) -> Any:
        recorded.update(kwargs)
        yield SimpleNamespace(adapter=object())

    monkeypatch.setattr(telemetry_module, "attach_cline_runtime", _fake_attach)
    factory = build_cline_telemetry_factory(_POOL, workspace_id=_WORKSPACE_ID, task_id=_TASK_ID)
    binding = _binding(WorkflowRole.PRODUCER, external="prod-1")

    with factory(binding) as adapter:
        assert adapter is not None

    assert recorded["workspace_id"] == _WORKSPACE_ID
    assert recorded["task_id"] == _TASK_ID
    assert recorded["role"] is WorkflowRole.PRODUCER
    assert recorded["phase"] is ClineAttachmentPhase.BOUND
    assert recorded["external_session_id"] == "prod-1"
    assert "register_usage_observer" not in recorded
