"""Deterministic service tests for the process-owned Hub-run observation host
(issue #323).

The observer's own behavior and its critical cross-boundary seams: the
positive pre-enqueue registration gate and its typed refusals, verified
terminal ingestion into the shared settlement seam with successor-guarded
subscription cleanup, the admission-race staging handoff, reconnection with
the bounded status-only consultation, scoped session isolation, and the
v1 no-recovery restart limitation. The established settlement, persistence,
and protocol matrices are not re-proven here.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from openorc.adapters.agent_runtime.telemetry import TelemetryEventKind
from openorc.adapters.cline import (
    ClineHubEvent,
    ClineSessionEvent,
    Subscription,
    resolve_connection_control_endpoint,
)
from openorc.adapters.cline import hub_observation as source_module
from openorc.adapters.cline.errors import ClineBackendUncertainOutcomeError
from openorc.adapters.cline.hub_observation import ClineHubTurnObservationSource
from openorc.domain.connections import AdapterType, WorkflowRole
from openorc.domain.detached_turns import (
    OWNER_REVIEWER_DISCUSSION_FAMILY,
    DetachedTurnObservationSourceError,
    ObservedTurnEvidence,
    TaskDetachedTurnReceiptStatus,
    TurnEvidenceFamily,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.sessions import TaskAgentSession, TaskSessionLifecycleStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import task_cost_accounting
from openorc.services import task_detached_turn_observation as observation_module
from openorc.services.connection_credentials import ControlEndpointSecret
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    ObservationRegistrationRefusedError,
)
from openorc.services.task_detached_turn_correlation import (
    TurnSettlementKind,
    TurnSettlementOutcome,
    TurnStartCorroboration,
    TurnStatusClassification,
    TurnStatusClassificationKind,
)
from openorc.services.task_detached_turn_observation import (
    DetachedTurnObservationHost,
    ObservationRegistrationRefusalReason,
    PresentationInterestAvailability,
    PresentationInterestRefusalReason,
    PresentationInterestStatus,
)
from tests.fakes.cline_sdk_backend import (
    OP_CONNECT,
    OP_DISPOSE,
    FakeClineSdkBackend,
)
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 11, 15, 9, 0, 0, tzinfo=UTC)
_WORKSPACE_ID = uuid4()
_TASK_ID = uuid4()
_CONNECTION_ID = uuid4()
_SESSION_ID = uuid4()
_EXTERNAL_SESSION = "ext-session-1"
_RECEIPT_ID = uuid4()
_EXECUTION_ID = uuid4()
_RUN_ID = "hub-run-1"
_ENDPOINT = "ws://hub.example.test:9/hub"
_RESULT_TEXT = '{"kind": "implementation_result"}'


def _delivered_event(evidence: ObservedTurnEvidence) -> ClineHubEvent:
    """Unwrap this integration's own opaque carrier inside a test."""
    carrier = cast(source_module._ClineHubEventEvidence, evidence.native_evidence)
    return carrier.event


def _carried_records(status_evidence: Any) -> list[dict[str, Any]]:
    """Unwrap the integration's status-only evidence carrier inside a test."""
    carrier = cast(source_module._ClineStatusRecordsEvidence, status_evidence)
    return carrier.records


def _terminal_event(
    *,
    session_id: str = _EXTERNAL_SESSION,
    kind: str = "run.completed",
    sequence: int | None = 41,
    text: str | None = _RESULT_TEXT,
) -> ClineHubEvent:
    result = {} if text is None else {"text": text}
    return ClineHubEvent(
        session_id=session_id,
        kind=kind,
        sequence=sequence,
        payload={"reason": "finished", "result": result},
    )


# --- the scripted-connection harness ----------------------------------------------


class _Predicate:
    def __init__(self, *fragments: str, fn: Callable[[str], bool] | None = None) -> None:
        self._fragments = fragments
        self._fn = fn

    def __call__(self, sql: str) -> bool:
        if self._fn is not None:
            return self._fn(sql)
        lowered = " ".join(sql.split()).lower()
        return all(fragment in lowered for fragment in self._fragments)


def _sql_has(*fragments: str) -> _Predicate:
    return _Predicate(*fragments)


class FakeCursor:
    def __init__(self, row: Any) -> None:
        self._row = row

    def fetchone(self) -> Any:
        return self._row

    def fetchall(self) -> list[Any]:
        if self._row is None:
            return []
        if isinstance(self._row, list):
            return list(self._row)
        return [self._row]


class ScriptedConnection:
    """Routes each execute to the first matching scripted handler; handlers
    are consumed in registration order unless registered as repeating."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self._handlers: list[tuple[_Predicate, Any, bool]] = []

    def on(self, predicate: _Predicate, result: Any) -> None:
        self._handlers.append((predicate, result, True))

    def on_repeat(self, predicate: _Predicate, result: Any) -> None:
        self._handlers.append((predicate, result, False))

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        for index, (predicate, result, once) in enumerate(self._handlers):
            if predicate(sql):
                if once:
                    self._handlers.pop(index)
                if isinstance(result, Exception):
                    raise result
                if callable(result):
                    result = result(self)
                return FakeCursor(result)
        raise AssertionError(f"no scripted handler matched: {' '.join(sql.split())[:90]}")

    def transaction(self):  # noqa: ANN201 - test fake
        class _Noop:
            def __enter__(self) -> None:
                return None

            def __exit__(self, *_args: object) -> bool:
                return False

        return _Noop()


class ScriptedPool:
    def __init__(self, connection: ScriptedConnection) -> None:
        self._connection = connection

    def connection(self):  # noqa: ANN201 - test fake
        @contextmanager
        def managed():  # noqa: ANN202 - test fake
            yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("the test fixture owns the pool lifetime")


def _pool(connection: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, ScriptedPool(connection))


# --- canned durable rows ------------------------------------------------------------


@dataclass
class _BindingRow:
    """The scripted bindings keyed by their exact external session identity."""

    rows: dict[str, tuple[Any, ...]] = field(default_factory=dict)

    def handler(self, conn: ScriptedConnection) -> tuple[Any, ...] | None:
        _sql, params = conn.executed[-1]
        assert params is not None
        return self.rows.get(cast(str, params[2]))


@dataclass
class _ReceiptRow:
    """The scripted outstanding receipts keyed by their session binding id."""

    rows: dict[UUID, tuple[Any, ...]] = field(default_factory=dict)

    def handler(self, conn: ScriptedConnection) -> tuple[Any, ...] | None:
        _sql, params = conn.executed[-1]
        assert params is not None
        return self.rows.get(cast(UUID, params[0]))


def _binding_row() -> tuple[Any, ...]:
    return (
        _SESSION_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        "producer",
        _CONNECTION_ID,
        _EXTERNAL_SESSION,
        "ready",
        {"adapter": "cline"},
        None,
        None,
        None,
        _OBSERVED,
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        None,
    )


def _admitted_receipt_row() -> tuple[Any, ...]:
    return (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _SESSION_ID,
        "implementation_execution",
        "execution",
        _EXECUTION_ID,
        "implementation_result",
        _RUN_ID,
        TaskDetachedTurnReceiptStatus.ADMITTED.value,
        {},
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        _OBSERVED,
        None,
        None,
        None,
        None,
    )


# --- focused seam stand-ins ---------------------------------------------------------


@dataclass
class _FakeConnection:
    adapter: AdapterType
    safe_config: dict[str, Any]


@dataclass
class _SettleRecorder:
    """Records the settlement-seam deliveries and answers a fixed outcome."""

    outcome_kind: TurnSettlementKind
    receipt: Any = None
    handoff_operation: Any = None
    calls: list[tuple[UUID, UUID, ObservedTurnEvidence]] = field(default_factory=list)
    retry_submissions: list[Any] = field(default_factory=list)

    def __call__(
        self,
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        connection_id: UUID,
        evidence: ObservedTurnEvidence,
        retry_submission: Any = None,
    ) -> TurnSettlementOutcome:
        self.calls.append((workspace_id, connection_id, evidence))
        self.retry_submissions.append(retry_submission)
        return TurnSettlementOutcome(
            kind=self.outcome_kind,
            receipt=self.receipt,
            handoff_operation=self.handoff_operation,
        )


@dataclass
class _ClassifyRecorder:
    calls: list[tuple[UUID, UUID, UUID, Any]] = field(default_factory=list)

    def __call__(
        self,
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        task_id: UUID,
        receipt_id: UUID,
        status_evidence: Any,
    ) -> TurnStatusClassification:
        self.calls.append((workspace_id, task_id, receipt_id, status_evidence))
        return TurnStatusClassification(
            kind=TurnStatusClassificationKind.CLASSIFIED_FAILURE, receipt=None
        )


@dataclass
class _StartRecorder:
    calls: list[tuple[UUID, UUID, ObservedTurnEvidence]] = field(default_factory=list)

    def __call__(
        self,
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        connection_id: UUID,
        evidence: ObservedTurnEvidence,
    ) -> TurnStartCorroboration:
        self.calls.append((workspace_id, connection_id, evidence))
        return TurnStartCorroboration.CORROBORATED


def _fake_credential_resolver(
    pool: DatabasePool, *, workspace_id: UUID, connection_id: UUID
) -> Any:
    return (
        _FakeConnection(
            adapter=AdapterType.CLINE,
            safe_config={"control_endpoint": _ENDPOINT},
        ),
        ControlEndpointSecret("observation-attach-token"),
    )


def _subscribe_calls(backend: FakeClineSdkBackend) -> list[Any]:
    return [call for call in backend.calls() if call.operation == "subscribe_hub"]


class _LossyHubBackend(FakeClineSdkBackend):
    """A backend whose hub subscriptions can be marked lost per session."""

    def __init__(self) -> None:
        super().__init__()
        self._hub_losses: dict[str, threading.Event] = {}

    def lose_hub(self, session_id: str) -> None:
        loss = self._hub_losses.get(session_id)
        assert loss is not None
        loss.set()

    def subscribe_hub(
        self, session_id: str | None, listener: Callable[[ClineHubEvent], None]
    ) -> Subscription:
        original = super().subscribe_hub(session_id, listener)
        if session_id is None:
            return original
        loss = threading.Event()
        self._hub_losses[session_id] = loss
        return Subscription(original.unsubscribe, loss_state=loss.is_set)


def _make_observer(
    conn: ScriptedConnection,
    *,
    backends: list[FakeClineSdkBackend],
    cost_limit_interrupt_dispatch: Any = None,
    completion_handoff: Any = None,
) -> DetachedTurnObservationHost:
    pool = _pool(conn)
    pending = list(backends)
    source = ClineHubTurnObservationSource(backend_factory=lambda: pending.pop(0))
    host = DetachedTurnObservationHost(
        lambda: pool,
        observation_source=source,
        runtime_credential_resolver=_fake_credential_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
        completion_handoff=completion_handoff,
        cost_limit_interrupt_dispatch=cost_limit_interrupt_dispatch,
    )
    # The registration gates' and the delivery boundary's default archival
    # re-proof (issue #608): the canned Task is current unless a test
    # scripts an earlier, more specific handler for the same read.
    conn.on_repeat(_sql_has("archived_at is null limit 1"), (1,))
    host.start()
    return host


def _register(
    observer: DetachedTurnObservationHost,
    *,
    task_agent_session_id: UUID = _SESSION_ID,
    external_session_id: str = _EXTERNAL_SESSION,
) -> None:
    observer.register_session(
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=task_agent_session_id,
        connection_id=_CONNECTION_ID,
        external_session_id=external_session_id,
    )


def _binding_row_for(session_id: UUID, external_session_id: str) -> tuple[Any, ...]:
    return (
        session_id,
        _WORKSPACE_ID,
        _TASK_ID,
        "producer",
        _CONNECTION_ID,
        external_session_id,
        "ready",
        {"adapter": "cline"},
        None,
        None,
        None,
        _OBSERVED,
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        None,
    )


def _script_bindings(conn: ScriptedConnection, bindings: _BindingRow) -> None:
    conn.on_repeat(
        _sql_has("from openorc.task_agent_sessions", "connection_id = %s"),
        bindings.handler,
    )


def _current_task_row() -> tuple[Any, ...]:
    """One current, non-terminal Task row for the settlement entry's lock."""
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        status="implementing",
        state_token=uuid4(),
        source_requirements_fingerprint="a" * 64,
    )


def _script_outstanding_receipts(conn: ScriptedConnection, receipts: _ReceiptRow) -> None:
    conn.on_repeat(
        _sql_has("from openorc.task_hub_run_receipts", "status in ('claimed', 'admitted')"),
        receipts.handler,
    )


def _test_observer(
    monkeypatch: pytest.MonkeyPatch,
    conn: ScriptedConnection,
    *,
    backends: list[FakeClineSdkBackend],
    settle: _SettleRecorder | None = None,
) -> DetachedTurnObservationHost:
    """A started observer whose terminal routing is recorded, not settled."""
    observer = _make_observer(conn, backends=backends)
    if settle is not None:
        monkeypatch.setattr(
            observation_module, "settle_observed_turn_completion", settle, raising=True
        )
    return observer


def test_registration_subscribes_the_exact_session_through_the_current_trusted_attachment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)

    _register(observer)

    subscribe_calls = _subscribe_calls(backend)
    assert [(call.session_id) for call in subscribe_calls] == [_EXTERNAL_SESSION]
    assert settle.calls == []  # nothing observed yet, nothing settled


def test_a_verified_completion_settles_through_the_seam_and_releases_the_subscription(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    workspace_id, connection_id, evidence = settle.calls[0]
    assert workspace_id == _WORKSPACE_ID
    assert connection_id == _CONNECTION_ID
    assert evidence.family is TurnEvidenceFamily.TURN_TERMINAL
    assert _delivered_event(evidence) == _terminal_event()
    # The terminal classification releases the session's observation: a
    # further delivery reaches no listener and no re-subscription happened.
    backend.emit_hub(_terminal_event(sequence=42))
    assert len(settle.calls) == 1
    assert len(_subscribe_calls(backend)) == 1


def test_an_observed_completion_after_the_dispatch_job_has_exited_still_settles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    # The dispatch job's registration returned long before the completion:
    # the observation is independent of that job's lifetime.
    _register(observer)

    backend.emit_hub(_terminal_event(sequence=7))

    assert len(settle.calls) == 1
    assert _delivered_event(settle.calls[0][2]) == _terminal_event(sequence=7)


def test_a_duplicate_delivery_is_rejected_and_the_observation_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.REJECTED_STALE)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)

    backend.emit_hub(_terminal_event())
    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 2  # both deliveries routed; the seam rejected the stale one
    assert len(_subscribe_calls(backend)) == 1


# --- the #497 diagnostic milestones ------------------------------------------------


class _LogCapture(logging.Handler):
    """Collect the observation host's own diagnostic records for assertions."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def _emit_terminal_under_captured_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[_LogCapture, _SettleRecorder]:
    """Drive one terminal observation with the host's diagnostics captured."""
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)

    host_logger = logging.getLogger(observation_module.__name__)
    capture = _LogCapture()
    previous_level = host_logger.level
    host_logger.addHandler(capture)
    host_logger.setLevel(logging.DEBUG)
    try:
        backend.emit_hub(_terminal_event())
    finally:
        host_logger.removeHandler(capture)
        host_logger.setLevel(previous_level)
    return capture, settle


def test_a_settled_observation_logs_the_settlement_milestone_with_safe_identifiers_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    capture, settle = _emit_terminal_under_captured_diagnostics(monkeypatch)

    assert len(settle.calls) == 1
    milestones = [record for record in capture.records if record.levelno == logging.INFO]
    assert len(milestones) == 1
    message = milestones[0].getMessage()
    assert "settled" in message
    assert TurnSettlementKind.SETTLED_VALIDATED_RESULT.value in message
    assert str(_TASK_ID) in message
    assert str(_SESSION_ID) in message
    # The diagnostic carries only the safe classification and identifiers:
    # the observed terminal's result text never enters the log output.
    assert _RESULT_TEXT not in message


@pytest.mark.parametrize(
    ("outcome_kind", "expected_level", "expected_fragment", "kind_in_message"),
    [
        (TurnSettlementKind.LEFT_UNRESOLVED, logging.DEBUG, "recorded", True),
        (TurnSettlementKind.REJECTED_STALE, logging.DEBUG, "recorded", True),
        (
            TurnSettlementKind.STAGED_PENDING_ACKNOWLEDGEMENT,
            logging.INFO,
            "pending its acknowledgement",
            False,
        ),
    ],
)
def test_unresolved_rejected_and_staged_observations_describe_their_actual_outcome(
    monkeypatch: pytest.MonkeyPatch,
    outcome_kind: TurnSettlementKind,
    expected_level: int,
    expected_fragment: str,
    kind_in_message: bool,
) -> None:
    # The diagnostic milestone never claims settlement for an unresolved,
    # rejected, or staged classification: unresolved and rejected outcomes
    # stay at DEBUG, and a staged completion states that it is still
    # awaiting its acknowledgement.
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=outcome_kind)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)

    host_logger = logging.getLogger(observation_module.__name__)
    capture = _LogCapture()
    previous_level = host_logger.level
    host_logger.addHandler(capture)
    host_logger.setLevel(logging.DEBUG)
    try:
        backend.emit_hub(_terminal_event())
    finally:
        host_logger.removeHandler(capture)
        host_logger.setLevel(previous_level)

    assert len(settle.calls) == 1
    milestones = [record for record in capture.records if record.levelno == expected_level]
    assert len(milestones) == 1
    message = milestones[0].getMessage()
    assert expected_fragment in message
    if kind_in_message:
        assert outcome_kind.value in message
    assert str(_TASK_ID) in message
    assert str(_SESSION_ID) in message
    assert _RESULT_TEXT not in message
    other_level = logging.INFO if expected_level is logging.DEBUG else logging.DEBUG
    assert not [record for record in capture.records if record.levelno == other_level]


# --- the post-commit Interrupt settlement (issue #342) -----------------------------


def test_a_settled_interrupted_turn_invokes_the_post_commit_settlement_and_releases_the_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_INTERRUPTED_TURN,
        receipt=SimpleNamespace(
            operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
        ),
    )
    handoff = _RecordingHandoff()
    observer = _make_observer(conn, backends=[backend], completion_handoff=handoff)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    _register(observer)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert handoff.interrupt_calls == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "task_agent_session_id": _SESSION_ID,
            "external_session_id": _EXTERNAL_SESSION,
        }
    ]
    # The terminal classification releases the session's observation: the
    # interrupted turn is settled and nothing further observes it.
    backend.emit_hub(_terminal_event(sequence=42))
    assert len(settle.calls) == 1
    assert len(handoff.interrupt_calls) == 1
    assert len(_subscribe_calls(backend)) == 1


def test_a_failing_post_commit_interrupt_settlement_is_contained(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The post-commit settlement is contained best-effort inside the handoff
    # by contract; a handoff that raises anyway never disrupts the delivery
    # thread and never un-commits the durable settlement — the annotated
    # intent remains the truth.
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_INTERRUPTED_TURN,
        receipt=SimpleNamespace(
            operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
        ),
    )

    class _RaisingHandoff(_RecordingHandoff):
        def handoff_settled_interrupt(self, **kwargs: Any) -> None:
            raise RuntimeError("unavailable")

    observer = _make_observer(conn, backends=[backend], completion_handoff=_RaisingHandoff())
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    _register(observer)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1


def test_a_settled_interrupted_turn_without_a_completion_handoff_stands_on_the_durable_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A composition without the post-commit completion handoff keeps the
    # durable settlement exactly as committed: no crash, no second routing,
    # and the Owner-facing settlement branch remains the authority.
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_INTERRUPTED_TURN,
        receipt=SimpleNamespace(
            operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
        ),
    )
    observer = _make_observer(conn, backends=[backend])
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    _register(observer)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1


def test_a_terminal_event_before_the_acknowledgement_is_staged_and_observation_is_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    receipts.rows[_SESSION_ID] = (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _SESSION_ID,
        "implementation_execution",
        "execution",
        _EXECUTION_ID,
        "implementation_result",
        None,
        TaskDetachedTurnReceiptStatus.CLAIMED.value,
        {},
        None,
        _OBSERVED,
        None,
        None,
        _OBSERVED,
        None,
        None,
        None,
        None,
    )
    _script_outstanding_receipts(conn, receipts)
    # The settlement entry locks the exact Task row before the receipt
    # (issue #575 terminal-subject re-proof): the Task is current here.
    conn.on(
        _sql_has("from openorc.tasks where id = %s for update"),
        _current_task_row(),
    )
    conn.on_repeat(
        _sql_has("select max((outcome ->> 'consumed_sequence')::bigint)"),
        None,
    )
    staged_id = uuid4()
    conn.on(
        _sql_has("insert into openorc.task_hub_run_early_completions"),
        (
            staged_id,
            _WORKSPACE_ID,
            _TASK_ID,
            _RECEIPT_ID,
            "run.completed",
            41,
            _RESULT_TEXT,
            _OBSERVED,
        ),
    )
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])
    _register(observer)

    backend.emit_hub(_terminal_event())

    # The real seam staged the early completion on the claimed receipt: the
    # acknowledgement attach will consume it exactly once. The observation
    # stays subscribed until the run's terminal classification.
    insert_calls = [
        call
        for call in conn.executed
        if "insert into openorc.task_hub_run_early_completions" in call[0]
    ]
    assert len(insert_calls) == 1
    assert len(_subscribe_calls(backend)) == 1
    assert observer.disposed is False


def test_a_run_started_identity_is_corroborated_through_the_seam(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)
    start = _StartRecorder()
    monkeypatch.setattr(observation_module, "check_turn_start_identity", start, raising=True)

    backend.emit_hub(
        ClineHubEvent(
            session_id=_EXTERNAL_SESSION,
            kind="run.started",
            sequence=3,
            payload={"requestId": _RUN_ID},
        )
    )

    assert len(start.calls) == 1
    start_workspace, start_connection, start_evidence = start.calls[0]
    assert (start_workspace, start_connection) == (_WORKSPACE_ID, _CONNECTION_ID)
    assert start_evidence.family is TurnEvidenceFamily.TURN_START
    assert _delivered_event(start_evidence).payload == {"requestId": _RUN_ID}
    assert settle.calls == []  # a start identity is never a terminal observation


def test_scoped_session_isolation_routes_each_session_within_its_own_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    other_session_id = uuid4()
    other_external = "ext-session-2"
    bindings = _BindingRow(
        rows={
            _EXTERNAL_SESSION: _binding_row(),
            other_external: _binding_row_for(other_session_id, other_external),
        }
    )
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)
    _register(observer, task_agent_session_id=other_session_id, external_session_id=other_external)

    backend.emit_hub(_terminal_event(session_id=other_external, sequence=5))

    assert len(settle.calls) == 1
    _workspace_id, _connection_id, evidence = settle.calls[0]
    assert evidence.external_session_id == other_external
    assert settle.calls[0][:2] == (_WORKSPACE_ID, _CONNECTION_ID)
    # The foreign session's event never reached the other session's scope.
    backend.emit_hub(_terminal_event(sequence=6))
    assert len(settle.calls) == 2
    assert settle.calls[1][2].external_session_id == _EXTERNAL_SESSION


def test_reconnect_re_establishes_observation_and_consults_the_status_only_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    other_session_id = uuid4()
    other_external = "ext-session-2"
    bindings = _BindingRow(
        rows={
            _EXTERNAL_SESSION: _binding_row(),
            other_external: _binding_row_for(other_session_id, other_external),
        }
    )
    _script_bindings(conn, bindings)
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    _script_outstanding_receipts(conn, receipts)
    dead_backend = FakeClineSdkBackend()
    fresh_backend = FakeClineSdkBackend()
    fresh_backend.queue_list_runs(
        _EXTERNAL_SESSION, [{"runId": _RUN_ID, "state": "failed", "error": "session not found"}]
    )
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(
        monkeypatch, conn, backends=[dead_backend, fresh_backend], settle=settle
    )
    _register(observer)

    # The attachment's subscription path proves unusable for the next
    # registration: the typed refusal blocks the enqueue and the dead
    # attachment is dropped.
    original_subscribe = dead_backend.subscribe_hub

    def failing_subscribe(session_id: str, listener: Any) -> Subscription:
        if session_id == other_external:
            raise ClineBackendUncertainOutcomeError(
                "the hub attachment is no longer available for subscriptions"
            )
        return original_subscribe(session_id, listener)

    monkeypatch.setattr(dead_backend, "subscribe_hub", failing_subscribe, raising=True)
    with pytest.raises(ObservationRegistrationRefusedError) as refused:
        _register(
            observer, task_agent_session_id=other_session_id, external_session_id=other_external
        )
    assert (
        refused.value.reason == ObservationRegistrationRefusalReason.OBSERVATION_SUBSCRIPTION_FAILED
    )
    assert any(call.operation == "dispose" for call in dead_backend.calls())

    # The next registration re-attaches through a fresh credential read and
    # the bounded reconnect reconciliation re-subscribes the outstanding
    # session and consults its status-only run.list read.
    classify = _ClassifyRecorder()
    monkeypatch.setattr(
        observation_module, "classify_acknowledged_turn_status", classify, raising=True
    )
    _register(observer, task_agent_session_id=other_session_id, external_session_id=other_external)

    assert len(classify.calls) == 1
    workspace_id, task_id, receipt_id, status_evidence = classify.calls[0]
    assert (workspace_id, task_id, receipt_id) == (_WORKSPACE_ID, _TASK_ID, _RECEIPT_ID)
    assert _carried_records(status_evidence) == [
        {"runId": _RUN_ID, "state": "failed", "error": "session not found"}
    ]
    fresh_subscribes = _subscribe_calls(fresh_backend)
    assert [call.session_id for call in fresh_subscribes] == [
        _EXTERNAL_SESSION,
        other_external,
    ]
    assert settle.calls == []  # a status-only failed record is classified, not settled


def test_registration_refusal_blocks_the_enqueue_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    other_session_id = uuid4()
    other_external = "ext-session-2"
    bindings = _BindingRow(
        rows={
            _EXTERNAL_SESSION: _binding_row(),
            other_external: _binding_row_for(other_session_id, other_external),
        }
    )
    _script_bindings(conn, bindings)

    # Not started: the observer refuses before any attachment or dial.
    unstarted = DetachedTurnObservationHost(
        lambda: _pool(conn),
        observation_source=ClineHubTurnObservationSource(backend_factory=FakeClineSdkBackend),
        runtime_credential_resolver=_fake_credential_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
    )
    with pytest.raises(ObservationRegistrationRefusedError) as unavailable:
        _register(unstarted)
    assert unavailable.value.reason == ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE

    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])

    # Capacity exhaustion: the bounded host refuses rather than degrading
    # observation, so the dispatch blocks its enqueue.
    monkeypatch.setattr(observation_module, "_MAX_CONCURRENT_SESSION_OBSERVATIONS", 1)
    _register(observer)
    with pytest.raises(ObservationRegistrationRefusedError) as at_capacity:
        _register(
            observer,
            task_agent_session_id=other_session_id,
            external_session_id=other_external,
        )
    assert at_capacity.value.reason == ObservationRegistrationRefusalReason.OBSERVER_AT_CAPACITY
    monkeypatch.undo()

    # An unresolvable session binding fails closed before any secret access.
    with pytest.raises(ObservationRegistrationRefusedError) as unresolved:
        _register(observer, external_session_id="ext-session-unknown")
    assert (
        unresolved.value.reason == ObservationRegistrationRefusalReason.SESSION_BINDING_UNRESOLVED
    )

    # An attachment failure refuses positively: the enqueue must not proceed.
    failing_backend = FakeClineSdkBackend()
    failing_backend.queue_connect(
        ClineBackendUncertainOutcomeError("the hub attachment outcome is unknown")
    )
    replacing = _make_observer(conn, backends=[failing_backend])
    with pytest.raises(ObservationRegistrationRefusedError) as attachment:
        _register(replacing)
    assert (
        attachment.value.reason
        == ObservationRegistrationRefusalReason.OBSERVATION_ATTACHMENT_FAILED
    )
    assert any(call.operation == "dispose" for call in failing_backend.calls())

    # A subscription failure refuses positively and drops the dead attachment.
    subscription_backend = FakeClineSdkBackend()

    def failing_subscribe(session_id: str, listener: Any) -> Subscription:
        raise ClineBackendUncertainOutcomeError(
            "the hub attachment is no longer available for subscriptions"
        )

    monkeypatch.setattr(subscription_backend, "subscribe_hub", failing_subscribe, raising=True)
    replacing_subscription = _make_observer(conn, backends=[subscription_backend])
    with pytest.raises(ObservationRegistrationRefusedError) as subscription:
        _register(replacing_subscription)
    assert (
        subscription.value.reason
        == ObservationRegistrationRefusalReason.OBSERVATION_SUBSCRIPTION_FAILED
    )
    assert any(call.operation == "dispose" for call in subscription_backend.calls())


def test_malformed_registration_commands_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = _test_observer(
        monkeypatch,
        conn,
        backends=[backend],
        settle=_SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT),
    )

    with pytest.raises(InvalidCommandError):
        _register(observer, external_session_id="   ")
    with pytest.raises(InvalidCommandError):
        observer.register_session(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=cast(UUID, "not-a-uuid"),
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
        )


def test_registration_refuses_an_archived_subject_before_any_attachment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Issue #608: an archived Task is immutable historical evidence and its
    # ended sessions are never registered for operational observation. A
    # stale delivery, an old registration, or a restart-recovery candidate
    # cannot authorize the registration either way — the typed refusal
    # precedes any credential access, attachment, or subscription.
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    conn.on(_sql_has("archived_at is null limit 1"), None)
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])

    with pytest.raises(ObservationRegistrationRefusedError) as refused:
        _register(observer)

    assert refused.value.reason == ObservationRegistrationRefusalReason.TASK_NOT_CURRENT
    assert backend.calls() == ()


def test_a_delivery_for_an_archived_subject_ceases_the_task_scoped_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Issue #608: already registered observations of a Task that archives
    # cease Task-scoped operational observation and suppress stale follow-up
    # work — the delivered evidence is not routed into any workflow seam
    # (no settlement, no cost evaluation), the session's observation entry
    # is released, and no runtime intervention is invented. A successor
    # registration that renewed the observation in the meantime is left in
    # place and re-proves its own subject.
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    # The registration gate proves the still-current Task; the archival
    # commits before the first delivered evidence reaches the boundary.
    archivals = {"calls": 0}

    def archival_after_registration(_conn: ScriptedConnection) -> Any:
        archivals["calls"] += 1
        return (1,) if archivals["calls"] == 1 else None

    conn.on_repeat(_sql_has("archived_at is null limit 1"), archival_after_registration)
    backend = FakeClineSdkBackend()
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)
    assert _SESSION_ID in observer._sessions

    backend.emit_hub(_terminal_event())

    assert settle.calls == []
    assert _SESSION_ID not in observer._sessions
    # A further delivery reaches no listener: the observation ceased.
    backend.emit_hub(_terminal_event(sequence=42))
    assert settle.calls == []


def test_a_successor_registration_between_settlement_and_cleanup_keeps_the_observation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])
    _register(observer)

    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    registered_successor = False

    def interleaving_settle(
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        connection_id: UUID,
        evidence: ObservedTurnEvidence,
        retry_submission: Any = None,
    ) -> TurnSettlementOutcome:
        # Run A's atomic settlement released the outstanding-run constraint;
        # Run B legitimately registers during the settlement, before Run A's
        # subscription cleanup has executed.
        nonlocal registered_successor
        if not registered_successor:
            registered_successor = True
            _register(observer)
        settle.calls.append((workspace_id, connection_id, evidence))
        return TurnSettlementOutcome(kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT, receipt=None)

    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", interleaving_settle)

    backend.emit_hub(_terminal_event())

    assert registered_successor is True
    assert len(settle.calls) == 1
    # Run A's cleanup must not disconnect the observation Run B renewed: the
    # successor reused the live subscription instead of forcing a new one,
    # and Run B's own completion still routes.
    assert len(_subscribe_calls(backend)) == 1
    backend.emit_hub(_terminal_event(sequence=99))
    assert len(settle.calls) == 2


def test_an_unknown_result_after_an_observer_restart_is_never_invented(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)
    observer.dispose()

    # The restarted process owns no registry: a delivered completion for the
    # previously observed session reaches nothing and is never invented.
    backend.emit_hub(_terminal_event())
    restarted = _make_observer(conn, backends=[FakeClineSdkBackend()])
    restarted_backend = FakeClineSdkBackend()
    restarted_backend.emit_hub(_terminal_event())

    assert observer.disposed is True
    assert settle.calls == []
    assert restarted.disposed is False


def test_disposal_stops_observation_idempotently(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)

    observer.dispose()
    observer.dispose()  # idempotent

    backend.emit_hub(_terminal_event())
    assert settle.calls == []
    assert any(call.operation == "dispose" for call in backend.calls())
    with pytest.raises(ObservationRegistrationRefusedError) as after_disposal:
        _register(observer)
    assert after_disposal.value.reason == ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE
    with pytest.raises(ConflictError):
        observer.start()


def test_known_attachment_configuration_failures_are_typed_registration_refusals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    bindings = _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()})
    _script_bindings(conn, bindings)
    # The registration gates' default archival re-proof (issue #608): the
    # canned Task is current.
    conn.on_repeat(_sql_has("archived_at is null limit 1"), (1,))
    backend = FakeClineSdkBackend()
    pool = _pool(conn)
    resolver_outcomes: list[Exception] = [
        NotFoundError("the requested connection is not available in this workspace"),
        ConflictError("the connection is disabled; its credential cannot be used"),
    ]

    def refusing_resolver(pool: DatabasePool, *, workspace_id: UUID, connection_id: UUID) -> Any:
        outcome = resolver_outcomes.pop(0)
        assert isinstance(outcome, Exception)
        raise outcome

    source = ClineHubTurnObservationSource(backend_factory=lambda: backend)
    observer = DetachedTurnObservationHost(
        lambda: pool,
        observation_source=source,
        runtime_credential_resolver=refusing_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
    )
    observer.start()

    # A known, positively established pre-subscription configuration failure
    # is the typed registration refusal the dispatch gates the enqueue on —
    # never a workflow conflict escaping the observation host.
    for _ in range(2):
        with pytest.raises(ObservationRegistrationRefusedError) as refused:
            _register(observer)
        assert (
            refused.value.reason
            == ObservationRegistrationRefusalReason.OBSERVATION_ATTACHMENT_FAILED
        )

    # The same contract covers the host's own endpoint validation: a stored
    # but unattachable connection refuses positively before any dial.
    def unattachable_resolver(
        pool: DatabasePool, *, workspace_id: UUID, connection_id: UUID
    ) -> Any:
        return (
            _FakeConnection(adapter=AdapterType.CLINE, safe_config={}),
            ControlEndpointSecret("observation-attach-token"),
        )

    monkeypatch.setattr(observer, "_credential_resolver", unattachable_resolver, raising=True)
    with pytest.raises(ObservationRegistrationRefusedError) as unattachable:
        _register(observer)
    assert (
        unattachable.value.reason
        == ObservationRegistrationRefusalReason.OBSERVATION_ATTACHMENT_FAILED
    )

    # Every refusal was pre-subscription: no backend was ever constructed or dialed.
    assert backend.calls() == ()


# --- establishment registration and the completion handoff (issues #324/#333) -----


class _EstablishmentReceiptRows:
    """The scripted establishment receipts keyed by provisional external id."""

    def __init__(self, rows: dict[str, tuple[Any, ...]]) -> None:
        self.rows = rows

    def handler(self, conn: ScriptedConnection) -> tuple[Any, ...] | None:
        _sql, params = conn.executed[-1]
        assert params is not None
        return self.rows.get(cast(str, params[2]))


def _establishment_receipt_row(
    task_agent_session_id: UUID, external_session_id: str
) -> tuple[Any, ...]:
    return (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        task_agent_session_id,
        "session_initialization",
        "planning_bootstrap_claim",
        uuid4(),
        "session_ready",
        None,
        TaskDetachedTurnReceiptStatus.CLAIMED.value,
        {},
        None,
        _OBSERVED,
        None,
        None,
        _OBSERVED,
        external_session_id,
        {"adapter": "cline", "configuration": {}},
        None,
        None,
    )


def _script_establishment_receipts(
    conn: ScriptedConnection, rows: _EstablishmentReceiptRows
) -> None:
    conn.on_repeat(
        _sql_has("from openorc.task_hub_run_receipts r", "created_external_session_id = %s"),
        rows.handler,
    )


class _RecordingHandoff:
    """Records the post-commit completion handoff invocations (issue #333)."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.interrupt_calls: list[dict[str, Any]] = []

    def handoff_settled_completion(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        operation: PendingTaskRuntimeInteractionOperation,
        validated_result: Any = None,
    ) -> None:
        self.calls.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "operation": operation,
                "validated_result": validated_result,
            }
        )

    def handoff_settled_interrupt(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        task_agent_session_id: UUID,
        external_session_id: str,
    ) -> None:
        self.interrupt_calls.append(
            {
                "workspace_id": workspace_id,
                "task_id": task_id,
                "task_agent_session_id": task_agent_session_id,
                "external_session_id": external_session_id,
            }
        )


def _make_handoff_observer(
    conn: ScriptedConnection,
    *,
    backends: list[FakeClineSdkBackend],
    handoff: _RecordingHandoff,
) -> DetachedTurnObservationHost:
    pool = _pool(conn)
    pending = list(backends)
    source = ClineHubTurnObservationSource(backend_factory=lambda: pending.pop(0))
    observer = DetachedTurnObservationHost(
        lambda: pool,
        observation_source=source,
        runtime_credential_resolver=_fake_credential_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
        completion_handoff=handoff,
    )
    # The registration gates' default archival re-proof (issue #608): the
    # canned Task is current unless a test scripts otherwise.
    conn.on_repeat(_sql_has("archived_at is null limit 1"), (1,))
    observer.start()
    return observer


def test_establishment_registration_proves_the_provisional_identity_and_subscribes() -> None:
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_establishment_receipts(
        conn,
        _EstablishmentReceiptRows(
            rows={"ext-init-9": _establishment_receipt_row(_SESSION_ID, "ext-init-9")}
        ),
    )
    observer = _make_observer(conn, backends=[backend])

    observer.register_establishment_session(
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=_SESSION_ID,
        connection_id=_CONNECTION_ID,
        external_session_id="ext-init-9",
    )

    assert len(_subscribe_calls(backend)) == 1


def test_establishment_registration_refuses_without_a_matching_receipt() -> None:
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_establishment_receipts(
        conn,
        _EstablishmentReceiptRows(
            rows={"ext-init-9": _establishment_receipt_row(_SESSION_ID, "ext-init-9")}
        ),
    )
    observer = _make_observer(conn, backends=[backend])

    with pytest.raises(ObservationRegistrationRefusedError) as refused:
        observer.register_establishment_session(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=_SESSION_ID,
            connection_id=_CONNECTION_ID,
            external_session_id="ext-init-other",
        )

    assert refused.value.reason == ObservationRegistrationRefusalReason.SESSION_BINDING_UNRESOLVED
    assert _subscribe_calls(backend) == []


def test_validated_establishment_settlement_fires_the_completion_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handoff = _RecordingHandoff()
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT,
        receipt=cast(
            Any,
            SimpleNamespace(
                operation=PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION
            ),
        ),
    )
    observer = _make_handoff_observer(conn, backends=[backend], handoff=handoff)
    _register(observer)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert handoff.calls == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "operation": PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION,
            "validated_result": None,
        }
    ]


def test_validated_execution_settlement_fires_the_completion_handoff_with_its_family(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    handoff = _RecordingHandoff()
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT,
        receipt=cast(
            Any,
            SimpleNamespace(
                operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
            ),
        ),
    )
    observer = _make_handoff_observer(conn, backends=[backend], handoff=handoff)
    _register(observer)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert handoff.calls == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "operation": PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            "validated_result": None,
        }
    ]


def test_an_explicit_observed_failure_handoff_family_routes_the_completion_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The terminalization exception's observed-failure settlement (issue
    #345): the terminal-cleanup route names TERMINAL_CLEANUP as the explicit
    handoff family, so the ONE post-commit completion handoff routes the
    owning finalization's atomic archival even though the run failed."""
    handoff = _RecordingHandoff()
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_OBSERVED_FAILURE,
        receipt=cast(
            Any, SimpleNamespace(operation=PendingTaskRuntimeInteractionOperation.TERMINAL_CLEANUP)
        ),
        handoff_operation=PendingTaskRuntimeInteractionOperation.TERMINAL_CLEANUP,
    )
    observer = _make_handoff_observer(conn, backends=[backend], handoff=handoff)
    _register(observer)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert handoff.calls == [
        {
            "workspace_id": _WORKSPACE_ID,
            "task_id": _TASK_ID,
            "operation": PendingTaskRuntimeInteractionOperation.TERMINAL_CLEANUP,
            "validated_result": None,
        }
    ]


def test_an_observed_failure_without_an_explicit_handoff_family_routes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ordinary families' observed-failure settlements report Level 2 and
    stop: without an explicitly named handoff family the ONE post-commit
    completion handoff never routes a continuation."""
    handoff = _RecordingHandoff()
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    settle = _SettleRecorder(
        outcome_kind=TurnSettlementKind.SETTLED_OBSERVED_FAILURE,
        receipt=cast(
            Any,
            SimpleNamespace(
                operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
            ),
        ),
    )
    observer = _make_handoff_observer(conn, backends=[backend], handoff=handoff)
    _register(observer)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert handoff.calls == []


# --- the receipt operation epoch and the detached cost path (issue #341, #444) ----

_RECEIPT_B_ID = uuid4()
_RUN_B_ID = "hub-run-2"


def _receipt_row_for(
    *,
    receipt_id: UUID = _RECEIPT_ID,
    run_reference: str = _RUN_ID,
    expected_family: str = "implementation_result",
) -> tuple[Any, ...]:
    """One outstanding admitted receipt row with overridable identity/family."""
    row = list(_admitted_receipt_row())
    row[0] = receipt_id
    row[7] = expected_family
    row[8] = run_reference
    return tuple(row)


def _activity_pulse() -> ClineSessionEvent:
    """One qualifying model-backed activity event (thinking began)."""
    return ClineSessionEvent(
        session_id=_EXTERNAL_SESSION,
        kind="agent_event",
        payload={"event": {"type": "content_start", "contentType": "reasoning"}},
    )


def _usage_pulse() -> ClineSessionEvent:
    """One live usage signal event."""
    return ClineSessionEvent(
        session_id=_EXTERNAL_SESSION,
        kind="agent_event",
        payload={"event": {"type": "usage"}},
    )


def _started_event(*, sequence: int = 3, request_id: str = _RUN_ID) -> ClineHubEvent:
    return ClineHubEvent(
        session_id=_EXTERNAL_SESSION,
        kind="run.started",
        sequence=sequence,
        payload={"requestId": request_id},
    )


def _eligible_receipt(
    observer: DetachedTurnObservationHost,
    *,
    task_agent_session_id: UUID = _SESSION_ID,
    external_session_id: str = _EXTERNAL_SESSION,
) -> UUID | None:
    return observer.eligible_operation_receipt_id(
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=task_agent_session_id,
        connection_id=_CONNECTION_ID,
        external_session_id=external_session_id,
    )


def _eligibility_observer(
    monkeypatch: pytest.MonkeyPatch,
    conn: ScriptedConnection,
    *,
    backends: list[FakeClineSdkBackend],
    receipts: _ReceiptRow | None = None,
    cost_limit_interrupt_dispatch: Any = None,
) -> DetachedTurnObservationHost:
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(
        conn, receipts or _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    )
    observer = _make_observer(
        conn,
        backends=backends,
        cost_limit_interrupt_dispatch=cost_limit_interrupt_dispatch,
    )
    _register(observer)
    return observer


def test_eligibility_requires_the_attributed_start_and_no_activity_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The exact outstanding turn is eligible only through its receipt/operation/
    # start correlation: the outstanding autonomous receipt plus the pinned,
    # positively attributed start. Admission alone never qualifies (issue
    # #341), and — issue #444 — no model-activity proof exists or is
    # required: the representative admitted+started crossing is eligible
    # with no activity pulses at all, and activity telemetry contributes
    # nothing to eligibility.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend])

    # Admission alone never qualifies: no attributed start yet.
    assert _eligible_receipt(observer) is None
    # An activity pulse before any attributed start contributes nothing.
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is None

    # The pinned start attribution, through the real corroboration seam —
    # with no activity pulse before or after.
    backend.emit_hub(_started_event())
    assert _eligible_receipt(observer) == _RECEIPT_ID


def test_a_discussion_receipt_never_qualifies(monkeypatch: pytest.MonkeyPatch) -> None:
    # The Owner-Reviewer discussion turn is not a cost-interruptible
    # autonomous turn: an attributed start on its session never qualifies a
    # discussion receipt's epoch (issue #341, as amended by issue #444).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    receipts = _ReceiptRow(
        rows={_SESSION_ID: _receipt_row_for(expected_family=OWNER_REVIEWER_DISCUSSION_FAMILY)}
    )
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend], receipts=receipts)

    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())

    assert _eligible_receipt(observer) is None


def test_a_pre_start_usage_signal_triggers_the_evaluation_but_never_qualifies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A usage signal requests the cumulative evaluation — the same
    # usage-only evaluation trigger as the lease-attached observer — and
    # its observed crossing checkpoints truthfully without blocking while
    # the start attribution is still missing (issue #341; the idle/
    # ineligible crossing rule).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    dispatches: list[Any] = []

    def dispatch(intent: Any, external_session_id: str) -> None:
        dispatches.append((intent, external_session_id))

    observer = _eligibility_observer(
        monkeypatch,
        conn,
        backends=[backend],
        cost_limit_interrupt_dispatch=dispatch,
    )
    observations: list[dict[str, Any]] = []

    def observe(pool: DatabasePool, **kwargs: Any) -> Any:
        observations.append(kwargs)
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", observe)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 26.0}})

    backend.emit(_usage_pulse())

    assert len(observations) == 1
    # The exact-scope checkpoint re-proves the identity tuple; the crossing
    # is unattested (no attributed start yet) and checkpoints only.
    assert observations[0]["workspace_id"] == _WORKSPACE_ID
    assert observations[0]["task_agent_session_id"] == _SESSION_ID
    assert observations[0]["aggregate_total_cost"] == Decimal("26.0")
    assert observations[0]["eligible_operation_receipt_id"] is None
    assert dispatches == []
    assert _eligible_receipt(observer) is None


def test_an_eligible_crossing_blocks_and_dispatches_through_the_composition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The retained cost rule on the detached path: an eligible crossing —
    # the admitted, start-correlated operation, no activity pulses — of
    # the cumulative threshold composes the existing E10b COST_LIMIT block
    # through the unchanged accounting service, and the post-commit
    # Interrupt dispatches route through the composition-rooted dispatcher
    # (issue #341). No adapter or observer-local policy exists.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    dispatches: list[Any] = []
    intent = SimpleNamespace(id="intent-1")

    def dispatch(recorded_intent: Any, external_session_id: str) -> None:
        dispatches.append((recorded_intent, external_session_id))

    observer = _eligibility_observer(
        monkeypatch,
        conn,
        backends=[backend],
        cost_limit_interrupt_dispatch=dispatch,
    )
    observations: list[dict[str, Any]] = []

    def observe(pool: DatabasePool, **kwargs: Any) -> Any:
        observations.append(kwargs)
        return SimpleNamespace(
            interrupt_dispatches=((intent, _EXTERNAL_SESSION),),
        )

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", observe)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 31.0}})

    backend.emit_hub(_started_event())
    backend.emit(_usage_pulse())

    assert _eligible_receipt(observer) == _RECEIPT_ID
    assert len(observations) == 1
    assert observations[0]["eligible_operation_receipt_id"] == _RECEIPT_ID
    assert observations[0]["aggregate_total_cost"] == Decimal("31.0")
    assert dispatches == [(intent, _EXTERNAL_SESSION)]


def test_a_delivered_terminal_clears_the_operation_epoch_immediately(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A delivered terminal observation ends the observed run: the epoch's
    # in-progress evidence clears at delivery, before the settlement even
    # routes, so a finished turn is never left eligible (issue #341).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend])
    start = _StartRecorder()
    monkeypatch.setattr(observation_module, "check_turn_start_identity", start, raising=True)
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None

    backend.emit_hub(_terminal_event())

    assert _eligible_receipt(observer) is None


def test_a_successor_registration_resets_the_operation_epoch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The operation epoch binds to the exact outstanding receipt: a
    # successor registration over the SAME reused subscription replaces the
    # whole epoch, so turn A's start correlation can never qualify turn B,
    # and turn A's post-settlement cleanup cannot erase turn B's own
    # correlation (issue #341 review).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend], receipts=receipts)
    start = _StartRecorder()
    monkeypatch.setattr(observation_module, "check_turn_start_identity", start, raising=True)

    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None
    epoch_a = observer._sessions[_SESSION_ID].operation_epoch
    assert epoch_a is not None and epoch_a.receipt_id == _RECEIPT_ID

    settle_calls: list[Any] = []
    registered_successor = False

    def interleaving_settle(
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        connection_id: UUID,
        evidence: ObservedTurnEvidence,
        retry_submission: Any = None,
    ) -> Any:
        # Run A's settlement: turn B registers FIRST — renewing the live
        # subscription and advancing to receipt B — and B's own attributed
        # start and qualifying activity arrive before A's cleanup runs.
        nonlocal registered_successor
        if not registered_successor:
            registered_successor = True
            receipts.rows[_SESSION_ID] = _receipt_row_for(
                receipt_id=_RECEIPT_B_ID, run_reference=_RUN_B_ID
            )
            _register(observer)
            # Turn B is honestly UNATTESTED even though turn A was attested
            # moments earlier: the successor's epoch replaced A's wholesale.
            assert _eligible_receipt(observer) is None
            backend.emit_hub(_started_event(sequence=5, request_id=_RUN_B_ID))
            backend.emit(_activity_pulse())
        settle_calls.append((workspace_id, connection_id, evidence))
        return TurnSettlementOutcome(kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT, receipt=None)

    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", interleaving_settle)

    backend.emit_hub(_terminal_event())

    assert registered_successor is True
    epoch_b = observer._sessions[_SESSION_ID].operation_epoch
    assert epoch_b is not epoch_a
    assert epoch_b is not None and epoch_b.receipt_id == _RECEIPT_B_ID
    # A's cleanup ran against its delivery-time lease: the renewal deferred
    # it, and B's own evidence survived.
    assert _eligible_receipt(observer) is not None


def test_the_eligibility_scoping_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    # Eligibility resolves only the exact identity tuple this host actively
    # observes; any foreign scope, unknown session, malformed command, or
    # disposed host is honestly ineligible or fails closed.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend])
    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None

    assert (
        observer.eligible_operation_receipt_id(
            workspace_id=uuid4(),
            task_id=_TASK_ID,
            task_agent_session_id=_SESSION_ID,
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
        )
        is None
    )
    assert (
        observer.eligible_operation_receipt_id(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=_SESSION_ID,
            connection_id=_CONNECTION_ID,
            external_session_id="another-session",
        )
        is None
    )
    assert (
        observer.eligible_operation_receipt_id(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=uuid4(),
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
        )
        is None
    )
    with pytest.raises(InvalidCommandError):
        observer.eligible_operation_receipt_id(
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            task_id=_TASK_ID,
            task_agent_session_id=_SESSION_ID,
            connection_id=_CONNECTION_ID,
            external_session_id=_EXTERNAL_SESSION,
        )
    observer.dispose()
    assert _eligible_receipt(observer) is None


def test_a_failed_usage_consultation_is_contained_best_effort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A failed cumulative usage consultation is a contained best-effort
    # reading failure: the evaluation never runs, never retries, and never
    # disrupts the source's delivery thread (issue #341).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    dispatches: list[Any] = []
    observer = _eligibility_observer(
        monkeypatch,
        conn,
        backends=[backend],
        cost_limit_interrupt_dispatch=lambda intent, session: dispatches.append((intent, session)),
    )
    observations: list[dict[str, Any]] = []

    def observe(pool: DatabasePool, **kwargs: Any) -> Any:
        observations.append(kwargs)
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", observe)
    backend.queue_get_accumulated_usage(
        _EXTERNAL_SESSION, ClineBackendUncertainOutcomeError("the hub attachment is unusable")
    )

    backend.emit(_usage_pulse())

    # The pulse itself still landed as activity evidence, but without the
    # attributed start the epoch stays honestly unattested.
    assert _eligible_receipt(observer) is None
    assert observations == []
    assert dispatches == []


# --- the terminal cost checkpoint (issue #445) --------------------------------------


@dataclass
class _TypedClassifyRecorder:
    """Records the status-classification deliveries and answers a fixed kind."""

    kind: TurnStatusClassificationKind
    calls: list[tuple[UUID, UUID, UUID, Any]] = field(default_factory=list)

    def __call__(
        self,
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        task_id: UUID,
        receipt_id: UUID,
        status_evidence: Any,
    ) -> TurnStatusClassification:
        self.calls.append((workspace_id, task_id, receipt_id, status_evidence))
        return TurnStatusClassification(kind=self.kind, receipt=None)


def _terminal_checkpoint_observer(
    monkeypatch: pytest.MonkeyPatch,
    conn: ScriptedConnection,
    *,
    backends: list[FakeClineSdkBackend],
    observations: list[dict[str, Any]],
    events: list[str],
    receipts: _ReceiptRow | None = None,
) -> tuple[DetachedTurnObservationHost, list[Any]]:
    """An observed session whose accounting and cleanup boundaries are recorded.

    The accounting service records every ``observe_session_usage`` call and
    appends ``checkpoint`` to ``events``; the cleanup boundary appends
    ``cleanup``. The returned dispatch list records every composed Interrupt
    dispatch — always empty for the checkpoint-only terminal evaluations.
    """
    dispatches: list[Any] = []
    observer = _eligibility_observer(
        monkeypatch,
        conn,
        backends=backends,
        receipts=receipts,
        cost_limit_interrupt_dispatch=lambda intent, session: dispatches.append((intent, session)),
    )

    def observe(pool: DatabasePool, **kwargs: Any) -> Any:
        observations.append(kwargs)
        events.append("checkpoint")
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", observe)

    original_cleanup = observer._cleanup_after_settlement

    def cleanup(entry: Any, lease: int) -> None:
        events.append("cleanup")
        original_cleanup(entry, lease)

    monkeypatch.setattr(observer, "_cleanup_after_settlement", cleanup)
    return observer, dispatches


@pytest.mark.parametrize(
    ("outcome_kind", "expect_cleanup"),
    [
        (TurnSettlementKind.SETTLED_VALIDATED_RESULT, True),
        (TurnSettlementKind.SETTLED_OBSERVED_FAILURE, True),
        (TurnSettlementKind.SETTLED_RESULT_NOT_APPLIED, True),
        (TurnSettlementKind.SETTLED_INTERRUPTED_TURN, True),
        # A staged early completion is positively delivered and durably
        # staged termination evidence: it checkpoints too, and the
        # observation is retained for the acknowledgement attach.
        (TurnSettlementKind.STAGED_PENDING_ACKNOWLEDGEMENT, False),
    ],
)
def test_a_positively_terminating_settlement_checkpoints_only_before_release(
    monkeypatch: pytest.MonkeyPatch,
    outcome_kind: TurnSettlementKind,
    expect_cleanup: bool,
) -> None:
    # The deliberate terminal-turn accounting boundary (issue #445): after a
    # positively established termination the host attempts one explicit
    # checkpoint-only cumulative evaluation through the still-composed cost
    # driver — strictly after the settlement committed and strictly before
    # the observation cleanup releases the capability. No eligibility
    # evidence, no enforcement, no dispatch.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch, conn, backends=[backend], observations=observations, events=events
    )
    settle = _SettleRecorder(outcome_kind=outcome_kind)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 26.0}})

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert len(observations) == 1
    assert observations[0]["workspace_id"] == _WORKSPACE_ID
    assert observations[0]["task_agent_session_id"] == _SESSION_ID
    assert observations[0]["aggregate_total_cost"] == Decimal("26.0")
    assert observations[0]["eligible_operation_receipt_id"] is None
    assert dispatches == []
    if expect_cleanup:
        assert events == ["checkpoint", "cleanup"]
        assert _SESSION_ID not in observer._sessions
    else:
        assert events == ["checkpoint"]
        assert _SESSION_ID in observer._sessions


def test_a_successor_operation_start_cannot_qualify_the_terminal_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Regression (issue #445 review): the terminal checkpoint is checkpoint-
    # only independently of the mutable operation eligibility. A successor
    # registration that renews the observation between the settlement and
    # the checkpoint and positively attributes ITS OWN start can never turn
    # the terminal checkpoint into a cost-limit enforcement trigger.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch,
        conn,
        backends=[backend],
        observations=observations,
        events=events,
        receipts=receipts,
    )
    registered_successor = False

    def interleaving_settle(
        pool: DatabasePool,
        *,
        classifier: Any,
        workspace_id: UUID,
        connection_id: UUID,
        evidence: ObservedTurnEvidence,
        retry_submission: Any = None,
    ) -> Any:
        nonlocal registered_successor
        if not registered_successor:
            registered_successor = True
            receipts.rows[_SESSION_ID] = _receipt_row_for(
                receipt_id=_RECEIPT_B_ID, run_reference=_RUN_B_ID
            )
            _register(observer)
            backend.emit_hub(_started_event(sequence=5, request_id=_RUN_B_ID))
            # The successor operation IS positively eligible at this exact
            # moment: the condition that must never leak into the terminal
            # checkpoint's accounting call.
            assert _eligible_receipt(observer) == _RECEIPT_B_ID
        return TurnSettlementOutcome(kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT, receipt=None)

    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", interleaving_settle)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 99.0}})

    backend.emit_hub(_terminal_event())

    assert registered_successor is True
    assert len(observations) == 1
    assert observations[0]["aggregate_total_cost"] == Decimal("99.0")
    assert observations[0]["eligible_operation_receipt_id"] is None
    assert dispatches == []


def _ingest_foreign_pulse(
    observer: DetachedTurnObservationHost, family: TurnEvidenceFamily
) -> None:
    observer._ingest_evidence(
        _SESSION_ID,
        ObservedTurnEvidence(
            external_session_id="ext-foreign-session",
            family=family,
            native_evidence=source_module._ClineActivityPulseEvidence(),
        ),
    )


def test_an_in_flight_usage_evaluation_cannot_discard_the_terminal_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Regression (issue #445 review): the terminal checkpoint does not ride
    # the single-flight coalescing engine. A usage evaluation already in
    # flight when the terminal arrives would otherwise only set a pending
    # flag that the post-settlement cleanup's disposal silently discards —
    # the explicit terminal read must still be attempted while the
    # observation capability remains usable.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    real_consult = ClineHubTurnObservationSource.consult_session_usage
    consult_calls: list[str] = []
    first_read_started = threading.Event()
    release = threading.Event()

    def scripted_consult(source: Any, *, connection_id: UUID, external_session_id: str) -> Any:
        consult_calls.append(external_session_id)
        if len(consult_calls) == 1:
            first_read_started.set()
            assert release.wait(timeout=5)
        return real_consult(
            source, connection_id=connection_id, external_session_id=external_session_id
        )

    # The class-level patch must precede the observer's construction: the
    # host captures the consultation seam once, at composition time.
    monkeypatch.setattr(ClineHubTurnObservationSource, "consult_session_usage", scripted_consult)
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch, conn, backends=[backend], observations=observations, events=events
    )
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    # Queue order follows ACTUAL backend reads: the blocked first
    # consultation has not consumed anything yet, so the terminal
    # checkpoint's read (the first real one) gets 27.0 and the released
    # live evaluation's read gets 26.0.
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 27.0}})
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 26.0}})

    def run_live_evaluation() -> None:
        backend.emit(_usage_pulse())  # blocks inside the first consultation

    def deliver_terminal() -> None:
        assert first_read_started.wait(timeout=5)
        backend.emit_hub(_terminal_event())

    live_worker = threading.Thread(target=run_live_evaluation)
    terminal_worker = threading.Thread(target=deliver_terminal)
    live_worker.start()
    terminal_worker.start()
    terminal_worker.join(timeout=5)

    # The terminal checkpoint ran its own read while the live evaluation was
    # still blocked, strictly before the cleanup disposed the driver.
    assert len(consult_calls) == 2
    assert len(observations) == 1
    assert observations[0]["aggregate_total_cost"] == Decimal("27.0")
    assert observations[0]["eligible_operation_receipt_id"] is None
    assert events == ["checkpoint", "cleanup"]
    assert dispatches == []

    release.set()
    live_worker.join(timeout=5)

    # The blocked live evaluation then completes unchanged, with its own
    # eligibility seam consultation.
    assert len(consult_calls) == 2
    assert len(observations) == 2
    assert observations[1]["aggregate_total_cost"] == Decimal("26.0")
    assert events == ["checkpoint", "cleanup", "checkpoint"]


def test_a_failed_terminal_reading_never_affects_the_settlement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An unavailable terminal reading is contained best-effort: the
    # settlement, its cleanup, and every continuation are fully independent
    # of the checkpoint's outcome (issue #445).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch, conn, backends=[backend], observations=observations, events=events
    )
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)
    backend.queue_get_accumulated_usage(
        _EXTERNAL_SESSION, ClineBackendUncertainOutcomeError("the hub attachment is unusable")
    )

    backend.emit_hub(_terminal_event())  # must not raise to the delivery thread

    assert len(settle.calls) == 1
    assert observations == []  # the unusable reading is unknown: nothing checkpointed
    assert events == ["cleanup"]  # the settlement's own cleanup still ran
    assert _SESSION_ID not in observer._sessions
    assert dispatches == []


@pytest.mark.parametrize(
    "outcome_kind",
    [
        TurnSettlementKind.ADMITTED,
        TurnSettlementKind.LEFT_UNRESOLVED,
        TurnSettlementKind.NO_OUTSTANDING_RUN,
        TurnSettlementKind.REJECTED_DUPLICATE,
        TurnSettlementKind.REJECTED_STALE,
    ],
)
def test_a_non_terminating_settlement_checkpoints_nothing(
    monkeypatch: pytest.MonkeyPatch,
    outcome_kind: TurnSettlementKind,
) -> None:
    # Only positively established terminations checkpoint (issue #445): an
    # admitted, unresolved, no-outstanding-run, duplicate, or stale outcome
    # establishes nothing and checkpoints nothing.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch, conn, backends=[backend], observations=observations, events=events
    )
    settle = _SettleRecorder(outcome_kind=outcome_kind)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    backend.emit_hub(_terminal_event())

    assert len(settle.calls) == 1
    assert observations == []
    assert dispatches == []
    if outcome_kind is TurnSettlementKind.NO_OUTSTANDING_RUN:
        assert events == ["cleanup"]
    else:
        assert events == []


@pytest.mark.parametrize(
    "classification_kind",
    [
        TurnStatusClassificationKind.CLASSIFIED_FAILURE,
        TurnStatusClassificationKind.RESULT_NOT_APPLIED,
    ],
)
def test_a_positively_settling_status_reconciliation_checkpoints_only(
    monkeypatch: pytest.MonkeyPatch,
    classification_kind: TurnStatusClassificationKind,
) -> None:
    # The status-only reconciliation paths that positively settle the
    # receipt's turn to terminal (issue #445) ride the same checkpoint-only
    # terminal evaluation through the entry's still-live observation.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch,
        conn,
        backends=[backend],
        observations=observations,
        events=events,
        receipts=receipts,
    )
    entry = observer._sessions[_SESSION_ID]
    classify = _TypedClassifyRecorder(kind=classification_kind)
    monkeypatch.setattr(observation_module, "classify_acknowledged_turn_status", classify)
    backend.queue_get_accumulated_usage(_EXTERNAL_SESSION, {"aggregateUsage": {"totalCost": 44.0}})

    observer._reconcile_session_receipt(entry)

    assert len(classify.calls) == 1
    assert len(observations) == 1
    assert observations[0]["aggregate_total_cost"] == Decimal("44.0")
    assert observations[0]["eligible_operation_receipt_id"] is None
    assert dispatches == []


def test_an_unresolved_status_reconciliation_checkpoints_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An unresolved status-only classification establishes nothing and
    # checkpoints nothing (issue #445).
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    observations: list[dict[str, Any]] = []
    events: list[str] = []
    observer, dispatches = _terminal_checkpoint_observer(
        monkeypatch,
        conn,
        backends=[backend],
        observations=observations,
        events=events,
        receipts=receipts,
    )
    entry = observer._sessions[_SESSION_ID]
    classify = _TypedClassifyRecorder(kind=TurnStatusClassificationKind.UNRESOLVED)
    monkeypatch.setattr(observation_module, "classify_acknowledged_turn_status", classify)

    observer._reconcile_session_receipt(entry)

    assert len(classify.calls) == 1
    assert observations == []
    assert dispatches == []


def _ingest_foreign_terminal(observer: DetachedTurnObservationHost) -> None:
    observer._ingest_evidence(
        _SESSION_ID,
        ObservedTurnEvidence(
            external_session_id="ext-foreign-session",
            family=TurnEvidenceFamily.TURN_TERMINAL,
            native_evidence=source_module._ClineHubEventEvidence(
                ClineHubEvent(
                    session_id="ext-foreign-session",
                    kind="run.completed",
                    sequence=99,
                    payload={},
                )
            ),
        ),
    )


def test_foreign_session_evidence_never_touches_the_operation_epoch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Exact-session isolation (issue #341 review): a foreign identity
    # envelope delivered to a registered session's listener is never routed
    # and never mutates the session's operation epoch — foreign evidence can
    # never qualify an operation, and a foreign terminal can never erase
    # valid correlation.
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = _eligibility_observer(monkeypatch, conn, backends=[backend])
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    monkeypatch.setattr(observation_module, "settle_observed_turn_completion", settle, raising=True)

    _ingest_foreign_pulse(observer, TurnEvidenceFamily.TURN_USAGE)
    assert _eligible_receipt(observer) is None

    backend.emit_hub(_started_event())
    assert _eligible_receipt(observer) is not None

    _ingest_foreign_pulse(observer, TurnEvidenceFamily.TURN_USAGE)
    assert _eligible_receipt(observer) is not None

    _ingest_foreign_terminal(observer)
    assert _eligible_receipt(observer) is not None
    assert settle.calls == []  # the foreign terminal was never routed to the seam


def test_observation_loss_invalidates_eligibility_until_fresh_start_attribution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An explicitly lost observation qualifies nothing (issue #341 review):
    # eligibility is dropped the moment the attachment is dropped,
    # reconnection alone never regains it, and only a fresh corroborated
    # start attribution on the re-established observation qualifies again.
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    dead_backend = FakeClineSdkBackend()
    fresh_backend = FakeClineSdkBackend()
    dispatches: list[Any] = []
    observer = _make_observer(
        conn,
        backends=[dead_backend, fresh_backend],
        cost_limit_interrupt_dispatch=lambda intent, session: dispatches.append((intent, session)),
    )
    _register(observer)

    dead_backend.emit_hub(_started_event())
    dead_backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None

    # The dead attachment is explicitly dropped: the observation is lost.
    observer._drop_attachment(_CONNECTION_ID)
    assert _eligible_receipt(observer) is None

    # Re-registration re-attaches through the fresh backend; the reconnect
    # reconciliation re-observes the session and consults its status-only
    # read (a completed status alone is never evidence). The re-established
    # observation starts from a fresh evidence-less epoch: reconnection
    # alone never manufactures current activity.
    fresh_backend.queue_list_runs(_EXTERNAL_SESSION, [{"runId": _RUN_ID, "state": "completed"}])
    _register(observer)
    assert _eligible_receipt(observer) is None

    fresh_backend.emit_hub(_started_event(sequence=7, request_id=_RUN_ID))
    assert _eligible_receipt(observer) is not None
    assert dispatches == []  # no evaluation ran: no usage signal arrived


def _admitted_receipt_row_for(task_agent_session_id: UUID) -> tuple[Any, ...]:
    row = list(_admitted_receipt_row())
    row[3] = task_agent_session_id
    return tuple(row)


def test_registration_over_a_dead_presentation_observation_does_not_drop_the_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Presentation-loss remediation seam: a stale optional presentation
    # observation with a known subscription loss is replaced by the mandatory
    # registration without dropping the Connection attachment — an unrelated
    # session's settlement/cost eligibility on the same connection survives.
    # (A genuine fresh-subscription failure still drops and refuses: that
    # established path is proven by the existing registration-failure tests.)
    other_session = uuid4()
    other_external = "ext-session-2"
    conn = ScriptedConnection()
    _script_bindings(
        conn,
        _BindingRow(
            rows={
                _EXTERNAL_SESSION: _binding_row(),
                other_external: _binding_row_for(other_session, other_external),
            }
        ),
    )
    _script_outstanding_receipts(
        conn,
        _ReceiptRow(
            rows={
                _SESSION_ID: _admitted_receipt_row(),
                other_session: _admitted_receipt_row_for(other_session),
            }
        ),
    )
    backend = _LossyHubBackend()
    observer = _make_observer(conn, backends=[backend])
    source = cast(ClineHubTurnObservationSource, observer._source)
    _register(observer, task_agent_session_id=other_session, external_session_id=other_external)
    # The unrelated session's eligibility is established on the shared
    # connection before the presentation-loss case.
    backend.emit_hub(
        ClineHubEvent(
            session_id=other_external,
            kind="run.started",
            sequence=3,
            payload={"requestId": _RUN_ID},
        )
    )
    backend.emit(
        ClineSessionEvent(
            session_id=other_external,
            kind="agent_event",
            payload={"event": {"type": "content_start", "contentType": "reasoning"}},
        )
    )
    assert (
        _eligible_receipt(
            observer, task_agent_session_id=other_session, external_session_id=other_external
        )
        is not None
    )

    # The optional presentation-only observation for the primary session goes
    # stale with a known subscription loss.
    stale = source.observe_presentation(
        connection_id=_CONNECTION_ID, external_session_id=_EXTERNAL_SESSION
    )
    backend.lose_hub(_EXTERNAL_SESSION)

    # The mandatory registration must succeed over the dead presentation-only
    # observation: a fresh subscription is established and the connection
    # attachment is never dropped.
    _register(observer)
    assert source.connection_attached(_CONNECTION_ID)
    assert len(_subscribe_calls(backend)) == 3  # other session + stale + fresh
    assert [event.kind for event in stale.drain()] == [TelemetryEventKind.INVALIDATED]
    # The unrelated session's operation correlation was never invalidated.
    assert (
        _eligible_receipt(
            observer, task_agent_session_id=other_session, external_session_id=other_external
        )
        is not None
    )


def test_status_only_settlement_clears_only_the_matching_epoch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # When the bounded status-only reconciliation positively settles a
    # receipt's turn, the epoch bound to THAT receipt is invalidated — a
    # different (successor) epoch on the same session stays untouched
    # (issue #341 review).
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    receipts = _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()})
    _script_outstanding_receipts(conn, receipts)
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])
    _register(observer)
    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None
    entry = observer._sessions[_SESSION_ID]

    # A reconciliation classified for a DIFFERENT receipt never touches
    # this session's epoch.
    observer._classify_reconnected_receipt(
        entry,
        uuid4(),
        source_module._ClineStatusRecordsEvidence([]),
    )
    assert _eligible_receipt(observer) is not None

    # The positive failure classification of THIS receipt clears it.
    classify = _ClassifyRecorder()
    monkeypatch.setattr(
        observation_module, "classify_acknowledged_turn_status", classify, raising=True
    )
    backend.queue_list_runs(
        _EXTERNAL_SESSION, [{"runId": _RUN_ID, "state": "failed", "error": "session not found"}]
    )
    observer._reconcile_session_receipt(entry)

    assert len(classify.calls) == 1
    assert _eligible_receipt(observer) is None


# --- the bounded durable restart reconciliation (issue #346) ----------------------


def _candidate_row(
    receipt_id: UUID,
    *,
    task_agent_session_id: UUID,
    operation: str,
    created_external_session_id: str | None,
    session_external_session_id: str | None,
) -> tuple[Any, ...]:
    """One scripted restart candidate: the receipt joined to its binding."""
    return (
        receipt_id,
        _WORKSPACE_ID,
        _TASK_ID,
        task_agent_session_id,
        created_external_session_id,
        operation,
        _CONNECTION_ID,
        session_external_session_id,
    )


def _script_restart_candidates(conn: ScriptedConnection, rows: list[tuple[Any, ...]]) -> None:
    """Script the bounded outstanding-candidate enumeration query (issue #346).

    Registered BEFORE the other receipt handlers: the candidates query is the
    only one in these flows carrying the hard ``limit`` marker.
    """
    conn.on_repeat(_sql_has("from openorc.task_hub_run_receipts r", "limit %s"), rows)


def _list_runs_calls(backend: FakeClineSdkBackend) -> list[Any]:
    return [call for call in backend.calls() if call.operation == "list_runs"]


def _admitted_establishment_receipt_row(
    task_agent_session_id: UUID, external_session_id: str
) -> tuple[Any, ...]:
    return (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        task_agent_session_id,
        "session_initialization",
        "planning_bootstrap_claim",
        uuid4(),
        "session_ready",
        _RUN_ID,
        TaskDetachedTurnReceiptStatus.ADMITTED.value,
        {},
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        _OBSERVED,
        external_session_id,
        {"adapter": "cline", "configuration": {}},
        None,
        None,
    )


def test_restart_reconciliation_reproves_both_identity_shapes_through_the_gates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    connecting_session_id = uuid4()
    _script_restart_candidates(
        conn,
        [
            # A READY binding's receipt: the immutable bound identity.
            _candidate_row(
                _RECEIPT_ID,
                task_agent_session_id=_SESSION_ID,
                operation="implementation_execution",
                created_external_session_id=None,
                session_external_session_id=_EXTERNAL_SESSION,
            ),
            # A CONNECTING initialization receipt: no bound identity, the
            # provisional one lives on the receipt alone.
            _candidate_row(
                uuid4(),
                task_agent_session_id=connecting_session_id,
                operation="session_initialization",
                created_external_session_id="ext-init-9",
                session_external_session_id=None,
            ),
        ],
    )
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_establishment_receipts(
        conn,
        _EstablishmentReceiptRows(
            rows={"ext-init-9": _establishment_receipt_row(connecting_session_id, "ext-init-9")}
        ),
    )
    _script_outstanding_receipts(
        conn,
        _ReceiptRow(
            rows={
                _SESSION_ID: _admitted_receipt_row(),
                connecting_session_id: _admitted_establishment_receipt_row(
                    connecting_session_id, "ext-init-9"
                ),
            }
        ),
    )
    backend = FakeClineSdkBackend()
    classify = _ClassifyRecorder()
    monkeypatch.setattr(
        observation_module, "classify_acknowledged_turn_status", classify, raising=True
    )
    observer = _make_observer(conn, backends=[backend])

    observer.reconcile_durable_outstanding_sessions()

    # Both identity shapes were re-proven through their own gates and the
    # exact sessions are actively observed again.
    assert [call.session_id for call in _subscribe_calls(backend)] == [
        _EXTERNAL_SESSION,
        "ext-init-9",
    ]
    # Each re-observed session's admitted receipt got the bounded status-only
    # consultation, and nothing was settled from it.
    assert sorted(receipt_id for _w, _t, receipt_id, _e in classify.calls) == [
        _RECEIPT_ID,
        _RECEIPT_ID,
    ]
    assert [call.session_id for call in _list_runs_calls(backend)] == [
        _EXTERNAL_SESSION,
        "ext-init-9",
    ]


def test_restart_reconciliation_skips_receipts_with_no_provable_external_identity() -> None:
    conn = ScriptedConnection()
    _script_restart_candidates(
        conn,
        [
            _candidate_row(
                _RECEIPT_ID,
                task_agent_session_id=_SESSION_ID,
                operation="implementation_execution",
                created_external_session_id=None,
                session_external_session_id=None,
            )
        ],
    )
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])

    observer.reconcile_durable_outstanding_sessions()

    # The unprovable candidate was skipped: no subscription, no identity
    # synthesized, nothing recreated or redispatched.
    assert backend.calls() == ()


def test_restart_reconciliation_contains_refused_candidates_and_keeps_going() -> None:
    conn = ScriptedConnection()
    refused_session_id = uuid4()
    refused_connecting_id = uuid4()
    _script_restart_candidates(
        conn,
        [
            _candidate_row(
                _RECEIPT_ID,
                task_agent_session_id=refused_session_id,
                operation="implementation_execution",
                created_external_session_id=None,
                session_external_session_id="ext-refused-1",
            ),
            _candidate_row(
                uuid4(),
                task_agent_session_id=refused_connecting_id,
                operation="session_initialization",
                created_external_session_id="ext-init-missing",
                session_external_session_id=None,
            ),
            _candidate_row(
                uuid4(),
                task_agent_session_id=_SESSION_ID,
                operation="implementation_execution",
                created_external_session_id=None,
                session_external_session_id=_EXTERNAL_SESSION,
            ),
        ],
    )
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_establishment_receipts(
        conn,
        _EstablishmentReceiptRows(rows={}),  # the provisional identity resolves nothing
    )
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])

    observer.reconcile_durable_outstanding_sessions()

    # The refused candidates were contained and the later candidate was still
    # proven and observed.
    assert [call.session_id for call in _subscribe_calls(backend)] == [_EXTERNAL_SESSION]


def test_restart_reconciliation_never_fabricates_success_from_a_completed_status(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_restart_candidates(
        conn,
        [
            _candidate_row(
                _RECEIPT_ID,
                task_agent_session_id=_SESSION_ID,
                operation="implementation_execution",
                created_external_session_id=None,
                session_external_session_id=_EXTERNAL_SESSION,
            )
        ],
    )
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    # The seam's own receipt read for the real status classification.
    conn.on(
        _sql_has("from openorc.task_hub_run_receipts", "where id = %s"),
        _admitted_receipt_row(),
    )
    backend = FakeClineSdkBackend()
    backend.queue_list_runs(_EXTERNAL_SESSION, [{"runId": _RUN_ID, "state": "completed"}])
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)

    observer.reconcile_durable_outstanding_sessions()

    # The real seam classification of a completed status alone stays honestly
    # unresolved: no settlement, no fabrication, and the observation is kept.
    assert [call.session_id for call in _subscribe_calls(backend)] == [_EXTERNAL_SESSION]
    assert settle.calls == []


def test_reconciliation_requires_a_running_host() -> None:
    conn = ScriptedConnection()
    backend = FakeClineSdkBackend()
    observer = DetachedTurnObservationHost(
        lambda: _pool(conn),
        observation_source=ClineHubTurnObservationSource(backend_factory=FakeClineSdkBackend),
        runtime_credential_resolver=_fake_credential_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
    )

    with pytest.raises(ObservationRegistrationRefusedError) as unavailable:
        observer.reconcile_durable_outstanding_sessions()

    assert unavailable.value.reason == ObservationRegistrationRefusalReason.OBSERVER_UNAVAILABLE
    assert not conn.executed  # nothing was enumerated before the host ran
    assert backend.calls() == ()

    observer.start()
    observer.dispose()
    with pytest.raises(ObservationRegistrationRefusedError):
        observer.reconcile_durable_outstanding_sessions()


# --- the Task-scoped presentation-interest lifecycle (issue #425) ------------------


_PROFILE_ID = uuid4()
_SESSION_ID_2 = uuid4()


@dataclass
class _PresentationWiring:
    account_calls: int = 0
    task_calls: list[tuple[Any, ...]] = field(default_factory=list)
    listed: list[UUID] = field(default_factory=list)
    by_id: list[UUID] = field(default_factory=list)


def _presentation_binding(
    session_id: UUID,
    role: WorkflowRole,
    *,
    external: str | None,
    status: TaskSessionLifecycleStatus = TaskSessionLifecycleStatus.READY,
    connection_id: UUID = _CONNECTION_ID,
) -> TaskAgentSession:
    return TaskAgentSession(
        id=session_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        role=role,
        connection_id=connection_id,
        external_session_id=external,
        lifecycle_status=status,
        effective_config_snapshot={"repository_base": "/repo/base"} if external else None,
        reported_provider=None,
        reported_model=None,
        reported_runtime_version=None,
        initialized_at=_OBSERVED if external else None,
        ended_at=_OBSERVED if status is TaskSessionLifecycleStatus.ENDED else None,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _wire_presentation(
    monkeypatch: pytest.MonkeyPatch,
    bindings: list[TaskAgentSession],
    *,
    task_results: list[Any] | None = None,
    revalidated: dict[UUID, TaskAgentSession] | None = None,
    by_id_results: list[TaskAgentSession | None] | None = None,
) -> _PresentationWiring:
    """Monkeypatch the authorization/binding seams the acquisition consumes."""
    wiring = _PresentationWiring()

    @contextmanager
    def _fake_tx(pool: Any) -> Any:
        yield pool

    monkeypatch.setattr(observation_module, "composed_transaction", _fake_tx)
    monkeypatch.setattr(
        observation_module,
        "require_account_operational",
        lambda pool, *, profile_id: setattr(wiring, "account_calls", wiring.account_calls + 1),
    )
    results = list(task_results or [None, None])

    def _task(pool: Any, *, profile_id: Any, workspace_id: Any, task_id: Any) -> None:
        outcome = results.pop(0) if results else None
        if isinstance(outcome, Exception):
            raise outcome
        wiring.task_calls.append((profile_id, workspace_id, task_id))

    monkeypatch.setattr(observation_module, "require_workspace_task", _task)
    monkeypatch.setattr(
        observation_module,
        "list_task_agent_sessions",
        lambda pool, *, task_id: (wiring.listed.append(task_id), list(bindings))[1],
    )
    current = revalidated or {}

    def _by_id(pool: Any, *, task_agent_session_id: UUID) -> TaskAgentSession | None:
        wiring.by_id.append(task_agent_session_id)
        if by_id_results:
            return by_id_results.pop(0)
        for binding in bindings:
            if binding.id == task_agent_session_id:
                return current.get(task_agent_session_id, binding)
        return current.get(task_agent_session_id)

    monkeypatch.setattr(observation_module, "get_task_agent_session_by_id", _by_id)
    return wiring


def _acquire_presentation(observer: DetachedTurnObservationHost) -> Any:
    return observer.acquire_task_presentation_interest(
        profile_id=_PROFILE_ID, workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )


def _connect_count(backend: FakeClineSdkBackend) -> int:
    return sum(1 for call in backend.calls() if call.operation == OP_CONNECT)


def _dispose_count(backend: FakeClineSdkBackend) -> int:
    return sum(1 for call in backend.calls() if call.operation == OP_DISPOSE)


def test_presentation_acquisition_authorizes_before_any_binding_or_runtime_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wiring = _wire_presentation(
        monkeypatch,
        bindings=[],
        task_results=[NotFoundError("absent task")],
    )
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])

    with pytest.raises(NotFoundError):
        _acquire_presentation(observer)

    assert wiring.account_calls == 1
    assert wiring.task_calls == []  # the absent/foreign Task never resolves
    assert wiring.listed == []  # no binding enumeration
    assert backend.calls() == ()  # no runtime access of any kind


def test_presentation_acquisition_registers_idle_sessions_with_scoped_neutral_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    reviewer = _presentation_binding(_SESSION_ID_2, WorkflowRole.REVIEWER, external="ext-session-2")
    wiring = _wire_presentation(monkeypatch, bindings=[producer, reviewer])
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])

    acquisition = _acquire_presentation(observer)

    assert [outcome.availability for outcome in acquisition.sessions] == [
        PresentationInterestAvailability.REGISTERED,
        PresentationInterestAvailability.REGISTERED,
    ]
    handles = acquisition.registered()
    assert [handle.task_agent_session_id for handle in handles] == [_SESSION_ID, _SESSION_ID_2]
    assert [handle.role for handle in handles] == [
        WorkflowRole.PRODUCER,
        WorkflowRole.REVIEWER,
    ]
    assert all(
        handle.workspace_id == _WORKSPACE_ID and handle.task_id == _TASK_ID for handle in handles
    )
    assert all(handle.status() is PresentationInterestStatus.ACTIVE for handle in handles)
    # The external session identity is host-private: it never appears in the
    # neutral consumer contract's representation or attributes.
    assert "ext-session" not in repr(handles[0])
    assert not hasattr(handles[0], "external_session_id")
    # One shared connection attachment; one exact-session subscription per
    # session; idle sessions need no outstanding receipt.
    assert _connect_count(backend) == 1
    assert len(_subscribe_calls(backend)) == 2
    assert wiring.by_id == [_SESSION_ID, _SESSION_ID_2]  # post-I/O revalidation ran
    # Scoped delivery: only the addressed session's consumer sees its event,
    # projected onto the internal identity — the external runtime session
    # coordinate is never exposed.
    backend.emit(_activity_pulse())
    producer_deliveries = handles[0].drain()
    assert [delivery.kind for delivery in producer_deliveries] == [
        TelemetryEventKind.THINKING_STARTED
    ]
    assert all(delivery.task_agent_session_id == _SESSION_ID for delivery in producer_deliveries)
    assert all(not hasattr(delivery, "session_id") for delivery in producer_deliveries)
    assert "ext-session" not in repr(producer_deliveries[0])
    assert handles[1].drain() == ()
    # The delivery boundary re-proved currentness for each drained consumer.
    assert wiring.by_id == [
        _SESSION_ID,
        _SESSION_ID_2,
        _SESSION_ID,
        _SESSION_ID_2,
    ]


def test_presentation_consumers_are_independent_and_the_last_release_releases_the_attachment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    _wire_presentation(monkeypatch, bindings=[binding])
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])
    source = cast(ClineHubTurnObservationSource, observer._source)

    first = _acquire_presentation(observer).registered()[0]
    second = _acquire_presentation(observer).registered()[0]
    assert _connect_count(backend) == 1  # the second consumer shares the attachment

    backend.emit(_activity_pulse())
    assert len(first.drain()) == 1
    assert len(second.drain()) == 1

    first.release()
    assert first.status() is PresentationInterestStatus.RELEASED
    first.release()  # idempotent
    assert observer._presentation_consumer_counts[_CONNECTION_ID] == 1
    backend.emit(_activity_pulse())
    assert len(second.drain()) == 1  # the surviving consumer is untouched

    second.release()
    second.release()  # idempotent
    assert second.status() is PresentationInterestStatus.RELEASED
    assert observer._presentation_consumer_counts == {}
    # The presentation-created Connection attachment is released once no
    # consumer requires it: sequential presentation requests never
    # accumulate unused attachments.
    assert not source.connection_attached(_CONNECTION_ID)
    assert _connect_count(backend) == 1
    assert _dispose_count(backend) == 1


def test_the_shared_lifecycle_promotes_and_preserves_each_interest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # One representative shared host lifecycle: presentation first (creating
    # the attachment), operational registration promoting it, operational
    # settlement with the presentation interest remaining, a successor
    # operational registration the last presentation release must not
    # disrupt, and the eventual release once nobody requires the attachment.
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    source = cast(ClineHubTurnObservationSource, observer._source)
    _wire_presentation(
        monkeypatch,
        bindings=[
            _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
        ],
    )

    interest = _acquire_presentation(observer).registered()[0]
    assert source.connection_attached(_CONNECTION_ID)
    _register(observer)
    # Promotion: the operational registration reuses the presentation-created
    # attachment AND its exact-session subscriptions — one dial, one shared
    # subscription pair serving both interests.
    assert _connect_count(backend) == 1
    assert len(_subscribe_calls(backend)) == 1

    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None
    assert len(interest.drain()) >= 1  # the presentation consumer sees activity too

    backend.emit_hub(_terminal_event())
    assert len(settle.calls) == 1
    assert _SESSION_ID not in observer._sessions  # operational cleanup happened
    assert source.connection_attached(_CONNECTION_ID)  # presentation still holds it
    assert interest.status() is PresentationInterestStatus.ACTIVE

    _register(observer)  # a successor operational registration
    backend.emit_hub(_started_event(sequence=9, request_id=_RUN_ID))
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None

    interest.release()
    assert source.connection_attached(_CONNECTION_ID)  # the successor keeps it
    backend.emit_hub(_started_event(sequence=11, request_id=_RUN_ID))
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None

    backend.emit_hub(_terminal_event(sequence=13))
    assert len(settle.calls) == 2
    assert _SESSION_ID not in observer._sessions
    # Eventually nobody requires the presentation-created attachment: the
    # next presentation release cycle drops it.
    final_interest = _acquire_presentation(observer).registered()[0]
    final_interest.release()
    assert not source.connection_attached(_CONNECTION_ID)


def test_presentation_demand_yields_to_mandatory_operational_observation_at_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(observation_module, "_MAX_CONCURRENT_PRESENTATION_CONSUMERS", 1)
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    producer = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    reviewer = _presentation_binding(_SESSION_ID_2, WorkflowRole.REVIEWER, external="ext-session-2")
    _wire_presentation(monkeypatch, bindings=[producer, reviewer])
    backend = FakeClineSdkBackend()
    observer = _make_observer(conn, backends=[backend])

    acquisition = _acquire_presentation(observer)

    assert acquisition.sessions[0].availability is PresentationInterestAvailability.REGISTERED
    assert acquisition.sessions[1].availability is PresentationInterestAvailability.UNAVAILABLE
    assert (
        acquisition.sessions[1].unavailable_reason
        is PresentationInterestRefusalReason.OBSERVER_AT_CAPACITY
    )
    assert acquisition.sessions[1].interest is None
    # The mandatory operational gate is unaffected by the presentation bound:
    # the existing pre-enqueue registration succeeds on the same host.
    _register(observer)
    assert observer._sessions[_SESSION_ID].observed
    assert source_connection_attached(observer)


def source_connection_attached(observer: DetachedTurnObservationHost) -> bool:
    return cast(ClineHubTurnObservationSource, observer._source).connection_attached(_CONNECTION_ID)


def test_lost_presentation_interest_is_invalidated_and_cannot_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    _wire_presentation(monkeypatch, bindings=[binding])
    backend = _LossyHubBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend, FakeClineSdkBackend()])

    interest = _acquire_presentation(observer).registered()[0]
    backend.lose_hub(_EXTERNAL_SESSION)

    assert [event.kind for event in interest.drain()] == [TelemetryEventKind.INVALIDATED]
    assert interest.drain() == ()  # a stale consumer can never publish again
    assert interest.status() is PresentationInterestStatus.KNOWN_LOSS
    interest.release()  # idempotent after loss
    assert observer._presentation_consumer_counts == {}
    # The loss retired the last consumer: the presentation-created
    # attachment is released with it.
    assert not source_connection_attached(observer)


def test_presentation_interest_never_touches_the_operation_epoch_or_cost_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    backend = FakeClineSdkBackend()
    dispatches: list[Any] = []
    observer = _make_observer(
        conn,
        backends=[backend],
        cost_limit_interrupt_dispatch=lambda intent, session: dispatches.append((intent, session)),
    )
    _register(observer)
    backend.emit_hub(_started_event())
    backend.emit(_activity_pulse())
    assert _eligible_receipt(observer) is not None
    entry = observer._sessions[_SESSION_ID]
    epoch = entry.operation_epoch
    assert epoch is not None and epoch.start_claimed

    _wire_presentation(
        monkeypatch,
        bindings=[
            _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION),
            _presentation_binding(_SESSION_ID_2, WorkflowRole.REVIEWER, external="ext-session-2"),
        ],
    )
    handles = _acquire_presentation(observer).registered()
    handles[0].release()

    # The operational epoch, its correlation, and the cost driver are untouched;
    # no workflow consequence and no evaluation ran.
    assert _eligible_receipt(observer) is not None
    assert entry.operation_epoch is epoch
    retained_epoch = entry.operation_epoch
    assert retained_epoch is not None
    assert retained_epoch.start_claimed
    assert entry.cost_evaluation is not None
    assert dispatches == []
    # An idle session's presentation interest creates no operational
    # registry entry and attests nothing.
    assert _SESSION_ID_2 not in observer._sessions
    assert (
        observer.eligible_operation_receipt_id(
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=_SESSION_ID_2,
            connection_id=_CONNECTION_ID,
            external_session_id="ext-session-2",
        )
        is None
    )


def test_presentation_acquisition_defers_to_the_operational_reconnection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A disconnected connection with existing operational registrations: the
    # optional presentation demand neither attaches on its own nor triggers
    # the operational reconnect reconciliation, and the subsequent mandatory
    # registration still performs its own fresh attach and reconciliation.
    conn = ScriptedConnection()
    _script_bindings(conn, _BindingRow(rows={_EXTERNAL_SESSION: _binding_row()}))
    _script_outstanding_receipts(conn, _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row()}))
    dead_backend = FakeClineSdkBackend()
    fresh_backend = FakeClineSdkBackend()
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    classify = _ClassifyRecorder()
    observer = _test_observer(
        monkeypatch, conn, backends=[dead_backend, fresh_backend], settle=settle
    )
    monkeypatch.setattr(
        observation_module, "classify_acknowledged_turn_status", classify, raising=True
    )
    _register(observer)
    observer._drop_attachment(_CONNECTION_ID)
    assert not source_connection_attached(observer)

    _wire_presentation(
        monkeypatch,
        bindings=[
            _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
        ],
    )
    acquisition = _acquire_presentation(observer)

    outcome = acquisition.sessions[0]
    assert outcome.availability is PresentationInterestAvailability.UNAVAILABLE
    assert (
        outcome.unavailable_reason
        is PresentationInterestRefusalReason.OPERATIONAL_REGISTRATION_PENDING
    )
    assert outcome.interest is None
    assert fresh_backend.calls() == ()  # no new attachment was dialed
    assert classify.calls == []  # no receipt re-observation was triggered
    assert settle.calls == []  # no status consultation, no settlement

    # The mandatory path still owns the reconnection: a fresh attach plus the
    # bounded status-only reconciliation.
    fresh_backend.queue_list_runs(_EXTERNAL_SESSION, [{"runId": _RUN_ID, "state": "completed"}])
    _register(observer)
    assert len(classify.calls) == 1


def test_a_failed_presentation_acquisition_releases_the_created_attachment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    _wire_presentation(monkeypatch, bindings=[binding])
    backend = FakeClineSdkBackend()

    def refuse(self: Any, *, connection_id: UUID, external_session_id: str) -> Any:
        raise DetachedTurnObservationSourceError(
            DetachedTurnObservationSourceError.ATTACHMENT_UNAVAILABLE
        )

    monkeypatch.setattr(ClineHubTurnObservationSource, "observe_presentation", refuse)
    observer = _make_observer(ScriptedConnection(), backends=[backend])

    acquisition = _acquire_presentation(observer)

    outcome = acquisition.sessions[0]
    assert outcome.availability is PresentationInterestAvailability.UNAVAILABLE
    assert outcome.unavailable_reason is PresentationInterestRefusalReason.OBSERVER_UNAVAILABLE
    # The attachment this failed acquisition created is released with it.
    assert not source_connection_attached(observer)
    assert _dispose_count(backend) == 1


def test_a_source_without_the_presentation_capability_reports_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delattr(ClineHubTurnObservationSource, "observe_presentation")
    producer = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    _wire_presentation(monkeypatch, bindings=[producer])
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])

    acquisition = _acquire_presentation(observer)

    outcome = acquisition.sessions[0]
    assert outcome.availability is PresentationInterestAvailability.UNAVAILABLE
    assert outcome.unavailable_reason is PresentationInterestRefusalReason.PRESENTATION_UNSUPPORTED
    assert backend.calls() == ()  # no runtime access of any kind


def test_revalidation_releases_acquired_interest_on_a_changed_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    replaced = _presentation_binding(
        _SESSION_ID, WorkflowRole.PRODUCER, external="ext-session-changed"
    )
    _wire_presentation(monkeypatch, bindings=[binding], revalidated={_SESSION_ID: replaced})
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])

    with pytest.raises(ConflictError):
        _acquire_presentation(observer)

    # Fail closed: no interest survives a changed binding.
    assert not source_connection_attached(observer)
    assert observer._presentation_consumer_counts == {}
    assert observer._presentation_created_attachments == set()
    assert _dispose_count(backend) == 1


def test_presentation_acquisition_reports_an_unstarted_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    producer = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    _wire_presentation(monkeypatch, bindings=[producer])
    backend = FakeClineSdkBackend()
    conn = ScriptedConnection()
    observer = DetachedTurnObservationHost(
        lambda: _pool(conn),
        observation_source=ClineHubTurnObservationSource(backend_factory=lambda: backend),
        runtime_credential_resolver=_fake_credential_resolver,
        control_endpoint_resolver=resolve_connection_control_endpoint,
    )

    acquisition = _acquire_presentation(observer)

    outcome = acquisition.sessions[0]
    assert outcome.availability is PresentationInterestAvailability.UNAVAILABLE
    assert outcome.unavailable_reason is PresentationInterestRefusalReason.HOST_UNAVAILABLE
    assert backend.calls() == ()  # no runtime access of any kind


def test_revoked_authorization_invalidates_interest_at_the_delivery_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Post-acquisition revocation: the delivery boundary re-proves the
    # retained Profile's current authorization before exposing anything; a
    # revoked authorization discards the buffered observations and retires
    # the consumer's resources.
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    # Acquisition authorizes twice (entry + post-I/O revalidation); the
    # first delivery-boundary proof is refused.
    _wire_presentation(
        monkeypatch,
        bindings=[binding],
        task_results=[None, None, NotFoundError("revoked")],
    )
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])
    interest = _acquire_presentation(observer).registered()[0]
    backend.emit(_activity_pulse())  # buffered before the revocation

    assert interest.drain() == ()  # nothing is exposed, nothing buffered survives
    assert interest.status() is PresentationInterestStatus.KNOWN_LOSS
    assert interest.drain() == ()  # invalidated interest can never publish again
    assert observer._presentation_consumer_counts == {}
    assert not source_connection_attached(observer)  # resources retired with it
    assert _dispose_count(backend) == 1


def test_a_changed_binding_invalidates_interest_at_the_delivery_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Post-acquisition binding change: the delivery boundary re-proves the
    # exact unchanged binding identity before exposing anything; a changed
    # binding discards the buffered observations and retires the consumer's
    # resources.
    binding = _presentation_binding(_SESSION_ID, WorkflowRole.PRODUCER, external=_EXTERNAL_SESSION)
    replaced = _presentation_binding(
        _SESSION_ID, WorkflowRole.PRODUCER, external="ext-session-changed"
    )
    # The acquisition's post-I/O revalidation still sees the original
    # binding; the first delivery-boundary proof sees the change.
    _wire_presentation(
        monkeypatch,
        bindings=[binding],
        by_id_results=[binding, replaced],
    )
    backend = FakeClineSdkBackend()
    observer = _make_observer(ScriptedConnection(), backends=[backend])
    interest = _acquire_presentation(observer).registered()[0]
    backend.emit(_activity_pulse())  # buffered before the change

    assert interest.drain() == ()  # nothing is exposed, nothing buffered survives
    assert interest.status() is PresentationInterestStatus.KNOWN_LOSS
    assert interest.drain() == ()  # invalidated interest can never publish again
    assert observer._presentation_consumer_counts == {}
    assert not source_connection_attached(observer)  # resources retired with it
    assert _dispose_count(backend) == 1


def test_reconnect_consults_only_current_sessions_and_retires_the_archived_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Issue #608 mixed reconnect regression: a Task that archives while its
    # session's connection is down gets no runtime call at either reconnect
    # boundary — its retained entry is retired without re-observation and
    # without a status-only consultation — while a current session sharing
    # the same connection still reconnects and consults.
    conn = ScriptedConnection()
    other_session_id = uuid4()
    other_task_id = uuid4()
    other_external = "ext-session-2"
    other_binding = (
        other_session_id,
        _WORKSPACE_ID,
        other_task_id,
        "producer",
        _CONNECTION_ID,
        other_external,
        "ready",
        {"adapter": "cline"},
        None,
        None,
        None,
        _OBSERVED,
        None,
        _OBSERVED,
        _OBSERVED,
        None,
        None,
    )
    bindings = _BindingRow(
        rows={
            _EXTERNAL_SESSION: _binding_row(),
            other_external: other_binding,
        }
    )
    _script_bindings(conn, bindings)
    other_receipt_id = uuid4()
    other_receipt = (
        other_receipt_id,
        _WORKSPACE_ID,
        other_task_id,
        other_session_id,
        "implementation_execution",
        "execution",
        uuid4(),
        "implementation_result",
        "hub-run-2",
        TaskDetachedTurnReceiptStatus.ADMITTED.value,
        {},
        None,
        _OBSERVED,
        None,
    )
    _script_outstanding_receipts(
        conn,
        _ReceiptRow(rows={_SESSION_ID: _admitted_receipt_row(), other_session_id: other_receipt}),
    )
    # The archival gate: both Tasks are current until the other session's
    # Task archives; afterwards only the primary stays current.
    other_archived = {"flag": False}

    def archival_gate(conn: ScriptedConnection) -> Any:
        _sql, params = conn.executed[-1]
        assert params is not None
        if params[0] == other_task_id and other_archived["flag"]:
            return None
        return (1,)

    conn.on_repeat(_sql_has("archived_at is null limit 1"), archival_gate)
    backend = FakeClineSdkBackend()
    fresh_backend_runs = [{"runId": _RUN_ID, "state": "failed", "error": "session not found"}]
    backend.queue_list_runs(_EXTERNAL_SESSION, fresh_backend_runs)
    settle = _SettleRecorder(outcome_kind=TurnSettlementKind.SETTLED_VALIDATED_RESULT)
    observer = _test_observer(monkeypatch, conn, backends=[backend], settle=settle)
    _register(observer)
    observer.register_session(
        workspace_id=_WORKSPACE_ID,
        task_id=other_task_id,
        task_agent_session_id=other_session_id,
        connection_id=_CONNECTION_ID,
        external_session_id=other_external,
    )

    # The other session's Task archives while the connection stays up; its
    # registry entry is left unobserved, exactly like a connection loss
    # would leave it for the reconnect reconciliation.
    other_archived["flag"] = True
    with observer._lock:
        observer._sessions[other_session_id].observed = False
    subscribes_before = len(_subscribe_calls(backend))
    classify = _ClassifyRecorder()
    monkeypatch.setattr(
        observation_module, "classify_acknowledged_turn_status", classify, raising=True
    )

    observer._reconcile_reconnected_connection(connection_id=_CONNECTION_ID)

    # The archived session was never re-observed and never consulted; its
    # entry is retired. The current session on the same connection was still
    # consulted for its outstanding admitted receipt — the reconnect's only
    # runtime call.
    assert _subscribe_calls(backend)[subscribes_before:] == []
    assert other_session_id not in observer._sessions
    assert _SESSION_ID in observer._sessions
    assert [(call[0], call[1], call[2]) for call in classify.calls] == [
        (_WORKSPACE_ID, _TASK_ID, _RECEIPT_ID)
    ]
    assert settle.calls == []
