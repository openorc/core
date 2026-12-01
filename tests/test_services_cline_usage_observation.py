"""Deterministic per-session cost-evaluation engine behavior (issues #240, #341, #446).

The shared :class:`SessionCostEvaluationDriver` is the only cost-evaluation
engine: since the consolidation (issue #446) the detached-turn observation
host (issue #341) is its only composer, and the attachment-era lease-attached
observer is removed. These tests prove the engine's seam discipline with
deterministic fakes: single-flight coalescing of live usage signals, no
database transaction across the SDK usage read, silent unknown on an
unavailable reading, post-commit interrupt dispatch through the caller's
trusted seam, best-effort containment of service and dispatch failures, the
evaluator handoff race, and the checkpoint-only terminal evaluation mode
(issue #445) — never any workflow decision made here.
"""

from __future__ import annotations

import threading
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from openorc.adapters.agent_runtime import AgentRuntimeError
from openorc.services import task_cost_accounting
from openorc.services.cline_usage_observation import SessionCostEvaluationDriver

_WS = uuid4()
_TASK = uuid4()
_SESSION = uuid4()
_CONN = uuid4()
_EXTERNAL = "fake-session-1"


def _driver(
    read_cumulative_usage: Any,
    *,
    eligible: Any = None,
    dispatch: Any = None,
) -> SessionCostEvaluationDriver:
    """Compose the engine over scripted trusted seams.

    The service seams are monkeypatched at module level in these tests, so
    the pool is only ever passed through and never used.
    """
    return SessionCostEvaluationDriver(
        SimpleNamespace(),  # type: ignore[arg-type]
        workspace_id=_WS,
        task_id=_TASK,
        task_agent_session_id=_SESSION,
        connection_id=_CONN,
        read_cumulative_usage=read_cumulative_usage,
        dispatch_interrupt=dispatch or (lambda intent, external_session_id: None),
        eligible_operation_receipt_id=eligible,
    )


def _record_service(monkeypatch: pytest.MonkeyPatch, calls: list[dict[str, Any]]) -> None:
    def _record(pool: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _record)


def test_live_usage_signals_coalesce_into_single_flight_evaluations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []
    _record_service(monkeypatch, calls)
    readings: list[int] = []
    blocked = threading.Event()
    release = threading.Event()

    def read() -> Decimal:
        readings.append(1)
        if len(readings) == 1:
            blocked.set()
            assert release.wait(timeout=5)
        return Decimal("0.4")

    driver = _driver(read)

    # The first evaluation blocks inside the SDK usage read (SDK I/O with no
    # database transaction open); arrivals during an evaluation coalesce into
    # exactly one trailing re-run.
    worker = threading.Thread(target=driver.request_evaluation)
    worker.start()
    assert blocked.wait(timeout=5)
    driver.request_evaluation()
    driver.request_evaluation()
    release.set()
    worker.join(timeout=5)

    # Three live signals produced exactly two evaluations: the in-flight one
    # and one trailing coalesced re-run.
    assert len(readings) == 2
    assert [call["aggregate_total_cost"] for call in calls] == [Decimal("0.4"), Decimal("0.4")]
    driver.dispose()


def test_an_unavailable_reading_is_a_silent_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fail(**kwargs: Any) -> None:
        raise AssertionError("the service must not be called on an unknown reading")

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _fail)

    def _raise() -> Decimal:
        raise AgentRuntimeError("hub unavailable")

    # The failed reading is contained best-effort: the evaluation never
    # raises to the workflow interaction and never invents a decision.
    _driver(_raise).request_evaluation()


def test_a_crossing_dispatches_registered_interrupts_post_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = SimpleNamespace(task_agent_session_id=_SESSION, workflow_role="producer")
    dispatches: list[tuple[Any, str]] = []

    def _service(pool: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(interrupt_dispatches=((intent, "external-1"),))

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _service)
    driver = _driver(
        lambda: Decimal("9.0"),
        dispatch=lambda received_intent, external_session_id: dispatches.append(
            (received_intent, external_session_id)
        ),
    )

    driver.request_evaluation()

    assert dispatches == [(intent, "external-1")]


def test_dispatch_failure_never_fails_the_workflow_interaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        task_cost_accounting,
        "observe_session_usage",
        lambda pool, **kwargs: SimpleNamespace(
            interrupt_dispatches=((SimpleNamespace(), "external-1"),),
        ),
    )

    def _boom(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("unexpected dispatch failure")

    # Best-effort: the durable intent records the truth; the evaluation
    # never raises.
    _driver(lambda: Decimal("9.0"), dispatch=_boom).request_evaluation()


def test_service_failure_is_contained_at_the_engine_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A transient persistence failure, an account-operational refusal, or
    # any other application-service error must stay best-effort at the
    # engine boundary: it never propagates into the observation host's
    # delivery thread and never disrupts the workflow interaction. (Direct
    # application-service callers keep their typed errors untouched.)
    def _boom(pool: Any, **kwargs: Any) -> None:
        raise RuntimeError("transient persistence failure")

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _boom)

    _driver(lambda: Decimal("1.0")).request_evaluation()  # must not raise


class _ReleaseHookLock:
    """A lock wrapper that fires an armed hook exactly once, right after a release.

    The deterministic seam for the evaluator handoff race: arming the hook
    before the evaluator's exit-decision critical section makes the very
    next release — the handoff — run a concurrent emit inline.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._hook: Any = None

    def arm(self, hook: Any) -> None:
        self._hook = hook

    def __enter__(self) -> _ReleaseHookLock:
        self._lock.acquire()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self._lock.release()
        hook = self._hook
        if hook is not None:
            self._hook = None
            hook()


def test_the_evaluation_handoff_never_drops_a_pending_notification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Regression for the single-flight handoff race: the exit decision and
    # the in-evaluation reset are one atomic critical section. A usage
    # notification that arrives exactly in the handoff interval must be
    # handled by a newly admitted evaluator, never silently dropped while
    # an active turn may still be crossing its budget.
    calls: list[dict[str, Any]] = []
    _record_service(monkeypatch, calls)
    readings: list[int] = []
    main_blocked = threading.Event()
    second_read_started = threading.Event()
    release_first = threading.Event()
    release_second = threading.Event()

    def read() -> Decimal:
        readings.append(1)
        if len(readings) == 1:
            main_blocked.set()
            assert release_first.wait(timeout=5)
        elif len(readings) == 2:
            second_read_started.set()
            assert release_second.wait(timeout=5)
        return Decimal("0.4")

    driver = _driver(read)
    hook_lock = _ReleaseHookLock()
    # The deterministic handoff seam: swap in a lock wrapper that fires an
    # armed hook exactly once, right after a release. The single-flight
    # evaluation engine owns that lock.
    driver._lock = hook_lock  # type: ignore[assignment]

    worker = threading.Thread(target=driver.request_evaluation)
    worker.start()
    assert main_blocked.wait(timeout=5)

    def emit_second() -> None:
        # Coalesced into the first evaluator's trailing re-run; then, while
        # that trailing evaluation blocks in its SDK read, arm the handoff
        # hook and release it: the next lock release is the evaluator's
        # exit decision, and a notification arriving exactly there must be
        # handled by a newly admitted evaluator.
        driver.request_evaluation()
        release_first.set()
        assert second_read_started.wait(timeout=5)
        hook_lock.arm(driver.request_evaluation)
        release_second.set()

    second = threading.Thread(target=emit_second)
    second.start()
    second.join(timeout=5)
    worker.join(timeout=5)

    # Three evaluations ran: the blocked first, the trailing coalesced
    # second, and the handoff notification's own evaluation. With the
    # dropped-notification bug the handoff request would only set a pending
    # flag nobody consumes and the read count would stay at two.
    assert len(readings) == 3
    assert len(calls) == 3
    driver.dispose()


def test_engine_identity_shape_fails_closed() -> None:
    with pytest.raises(ValueError):
        SessionCostEvaluationDriver(
            SimpleNamespace(),  # type: ignore[arg-type]
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            task_id=_TASK,
            task_agent_session_id=_SESSION,
            connection_id=_CONN,
            read_cumulative_usage=lambda: None,
            dispatch_interrupt=lambda intent, external_session_id: None,
        )
    with pytest.raises(ValueError):
        SessionCostEvaluationDriver(
            SimpleNamespace(),  # type: ignore[arg-type]
            workspace_id=_WS,
            task_id=_TASK,
            task_agent_session_id=_SESSION,
            connection_id=_CONN,
            read_cumulative_usage=lambda: None,
            dispatch_interrupt="not-callable",  # type: ignore[arg-type]
        )


# --- the shared engine supplies no operation evidence without its seam -------


def test_an_evaluation_without_the_eligibility_seam_supplies_no_operation_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []
    _record_service(monkeypatch, calls)
    driver = _driver(lambda: Decimal("1.0"))

    # A composer without an eligibility seam — the only shape left after the
    # consolidation removed the attachment-era observer (issue #444, #446) —
    # never supplies observing-operation evidence and never attempts
    # enforcement.
    driver.request_evaluation()
    driver.request_evaluation()

    assert len(calls) == 2
    assert all(call["eligible_operation_receipt_id"] is None for call in calls)


# --- the checkpoint-only terminal evaluation mode (issue #445) ----------------------


def test_the_terminal_checkpoint_supplies_no_operation_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Even a live eligibility seam returning a durable receipt is ignored:
    # terminal accounting is unconditionally checkpoint-only, independent of
    # any successor operation's positively attributed start (issue #445).
    readings: list[Decimal | None] = []
    receipts: list[Any] = []

    def _record(pool: Any, **kwargs: Any) -> Any:
        readings.append(kwargs["aggregate_total_cost"])
        receipts.append(kwargs["eligible_operation_receipt_id"])
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _record)
    driver = _driver(lambda: Decimal("2.5"), eligible=lambda: uuid4())

    driver.run_terminal_checkpoint()

    assert readings == [Decimal("2.5")]
    assert receipts == [None]


def test_a_disposed_driver_skips_the_terminal_checkpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[int] = []

    def _fail(**kwargs: Any) -> None:
        raise AssertionError("the service must not be called from a disposed driver")

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _fail)
    driver = _driver(lambda: reads.append(1) or Decimal("1.0"))  # type: ignore[func-returns-value]

    driver.dispose()
    driver.run_terminal_checkpoint()

    assert reads == []  # a disposed observation skips the attempt honestly


def test_terminal_checkpoint_failures_are_contained(monkeypatch: pytest.MonkeyPatch) -> None:
    # An unavailable reading or a failed checkpoint is contained best-effort:
    # it never raises and never affects the caller's settlement, cleanup, or
    # continuation (issue #445).
    def _raise() -> Decimal:
        raise AgentRuntimeError("the hub attachment is unusable")

    _driver(_raise).run_terminal_checkpoint()  # must not raise

    def _boom(pool: Any, **kwargs: Any) -> None:
        raise RuntimeError("transient persistence failure")

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _boom)
    _driver(lambda: Decimal("1.0")).run_terminal_checkpoint()  # must not raise


def test_the_terminal_checkpoint_does_not_ride_the_single_flight_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Regression (issue #445 review): the terminal checkpoint bypasses the
    # coalescing engine. A usage evaluation already in flight must never
    # collapse or discard the explicit terminal read: the checkpoint runs
    # its own read immediately, without waiting for the in-flight
    # evaluation and without consuming or resetting its pending flag.
    calls: list[dict[str, Any]] = []

    def _record(pool: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return SimpleNamespace(interrupt_dispatches=())

    monkeypatch.setattr(task_cost_accounting, "observe_session_usage", _record)
    reads: list[int] = []
    blocked = threading.Event()
    release = threading.Event()

    def read() -> Decimal:
        reads.append(1)
        if len(reads) == 1:
            blocked.set()
            assert release.wait(timeout=5)
        return Decimal("1.0")

    driver = _driver(read, eligible=lambda: uuid4())
    worker = threading.Thread(target=driver.request_evaluation)
    worker.start()
    assert blocked.wait(timeout=5)

    # A live usage signal arriving during the blocked evaluation sets only
    # the pending flag — the unchanged single-flight behavior.
    driver.request_evaluation()

    # The terminal checkpoint still runs its own read immediately, and it
    # supplies no operation evidence.
    driver.run_terminal_checkpoint()
    assert len(reads) == 2
    assert len(calls) == 1
    assert calls[0]["eligible_operation_receipt_id"] is None

    release.set()
    worker.join(timeout=5)

    # The live evaluation and its trailing coalesced re-run then proceed
    # unchanged, each consulting the eligibility seam itself.
    assert len(reads) == 3
    assert len(calls) == 3
    assert calls[1]["eligible_operation_receipt_id"] is not None
    assert calls[2]["eligible_operation_receipt_id"] is not None
    driver.dispose()
