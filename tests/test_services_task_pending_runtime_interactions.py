"""Deterministic service tests for the read-only pending-interaction
projection (F2, issue #87).

The projection is the F2a input: one Task's current outstanding consequential
automated runtime interactions, composed from the durable claim facts with no
runtime-status probe. These tests prove the conservative eligibility rules —
current-work-only listing, honest-unknown ordering, and the empty result for
an idle READY session, an archived Task, or a terminal Task.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast
from uuid import uuid4

import pytest

from openorc.domain.connections import WorkflowRole
from openorc.domain.pending_interactions import (
    PendingTaskRuntimeInteractionOperation,
)
from openorc.domain.reviews import ReviewLoopPurpose
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import InvalidCommandError, NotFoundError
from openorc.services.task_pending_runtime_interactions import (
    TaskCurrentWork,
    list_pending_task_runtime_interactions,
    list_task_current_work,
)
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 10, 27, 9, 0, 0, tzinfo=UTC)
_WORKSPACE_ID = uuid4()
_TASK_ID = uuid4()
_REPOSITORY_ID = uuid4()
_STATE_TOKEN = uuid4()
_PRODUCER_SESSION_ID = uuid4()
_REVIEWER_SESSION_ID = uuid4()
_RECEIPT_ID = uuid4()
_CONNECTION_ID = uuid4()
_CLAIM_ID = uuid4()
_LOOP_ID = uuid4()
_ITERATION_ID = uuid4()
_EXECUTION_ID = uuid4()
_PR_ID = uuid4()
_HEAD_SHA = "1" * 40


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


def _role_is(predicate: _Predicate) -> _Predicate:
    """Narrow a session-read predicate to the role-parameterized SELECT."""
    return _Predicate(
        fn=lambda sql: predicate(sql) and "%s and role = %s" in " ".join(sql.split()).lower()
    )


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


class FakePool:
    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        conn = self._conn

        @contextmanager
        def managed() -> Any:
            yield conn

        return managed()

    def close(self) -> None:
        raise AssertionError("the projection tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


def _task_row(
    *,
    status: str = "planning",
    state_token: Any = _STATE_TOKEN,
    current_plan_revision_id: Any = None,
    gate_id: Any = None,
    archived: bool = False,
) -> tuple[Any, ...]:
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=503,
        status=status,
        archived_at=_OBSERVED if archived else None,
        state_token=state_token,
        current_plan_revision_id=current_plan_revision_id,
        current_owner_gate_id=gate_id,
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _session_row(role: str, session_id: Any) -> tuple[Any, ...]:
    return (
        session_id,
        _WORKSPACE_ID,
        _TASK_ID,
        role,
        _CONNECTION_ID,
        f"ext-{str(session_id)[:8]}",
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


def _claim_row(
    *,
    kind: str,
    status: str = "claimed",
    review_iteration_id: Any = None,
    owner_gate_id: Any = None,
    subject_head_sha: Any = None,
) -> tuple[Any, ...]:
    settled_at = _OBSERVED if status != "claimed" else None
    return (
        _CLAIM_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        kind,
        _PRODUCER_SESSION_ID,
        review_iteration_id,
        owner_gate_id,
        subject_head_sha,
        None,
        status,
        {},
        _OBSERVED,
        settled_at,
        _OBSERVED,
    )


def _loop_row(*, status: str = "open", purpose: str = "planning") -> tuple[Any, ...]:
    return (_LOOP_ID, _WORKSPACE_ID, _TASK_ID, purpose, 3, status, None, _OBSERVED)


def _iteration_row(
    *,
    iteration_id: Any = _ITERATION_ID,
    number: int = 1,
    plan_revision_id: Any = None,
    task_pull_request_id: Any = None,
    reviewed_head_sha: Any = None,
    outcome: Any = None,
) -> tuple[Any, ...]:
    finalized = outcome is not None
    return (
        iteration_id,
        _WORKSPACE_ID,
        _TASK_ID,
        _LOOP_ID,
        number,
        plan_revision_id,
        task_pull_request_id,
        reviewed_head_sha,
        outcome,
        "Needs work" if finalized else None,
        (("clarify",),) if finalized else None,
        _OBSERVED if finalized else None,
        _OBSERVED,
    )


def _pr_row(*, pr_id: Any = None, head_sha: Any = None, state: str = "open") -> tuple[Any, ...]:
    return (
        pr_id if pr_id is not None else _PR_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _REPOSITORY_ID,
        7001,
        5,
        "openorc/task-branch",
        "main",
        head_sha if head_sha is not None else _HEAD_SHA,
        state,
        None,
        _OBSERVED,
        _OBSERVED,
        # The #376-extended row shape: honest legacy-NULL presentation and
        # mergeability columns (the row shape the #376 migration carries).
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )


def _execution_row(*, status: str = "running", review_iteration_id: Any = None) -> tuple[Any, ...]:
    return (
        _EXECUTION_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _PRODUCER_SESSION_ID,
        1,
        status,
        _OBSERVED,
        _OBSERVED,
        None,
        review_iteration_id,
    )


_TASK_READ = _sql_has("from openorc.tasks where id = %s")
_EVIDENCE_READ = _sql_has("planning_bootstrap_claim_token")
_CLAIMS_LIST = _sql_has("from openorc.task_runtime_send_claims where task_id")
_SESSION_READ = _sql_has("from openorc.task_agent_sessions where task_id")
_RECEIPT_OUTSTANDING_READ = _sql_has("from openorc.task_hub_run_receipts")
_LOOPS_LIST = _sql_has("from openorc.review_loops where task_id")
_ITERATION_READ = _sql_has("from openorc.review_iterations where id = %s")
_ITERATIONS_LIST = _sql_has("from openorc.review_iterations where review_loop_id")
_EXECUTIONS_LIST = _sql_has("from openorc.executions where task_id")
_PR_READ = _sql_has("from openorc.task_pull_requests where task_id")


def _receipt_read_sequence(results: Sequence[Any]) -> Any:
    """Play back successive outstanding-receipt reads in call order.

    The bootstrap projection's initialization-receipt reads (issue #324)
    issue the same SQL per binding with different parameters; this scripted
    callable returns the next canned result for each read, repeating the
    last one once the list is exhausted.
    """
    counter = {"consumed": 0}

    def _select(_conn: ScriptedConnection) -> Any:
        index = counter["consumed"]
        counter["consumed"] += 1
        return results[index if index < len(results) else -1]

    return _select


def _script_projection(
    conn: ScriptedConnection,
    *,
    task: tuple[Any, ...],
    evidence: Any = None,
    claims: list[tuple[Any, ...]] | None = None,
    loops: list[tuple[Any, ...]] | None = None,
    iteration: Any = None,
    iterations: list[tuple[Any, ...]] | None = None,
    executions: list[tuple[Any, ...]] | None = None,
    pr_row: Any = None,
    producer_session: Any = None,
    reviewer_session: Any = None,
    receipt_reads: Sequence[Any] | None = None,
) -> None:
    """Script one read-only projection composition, in call order.

    ``receipt_reads`` plays back the bootstrap projection's outstanding
    initialization-receipt reads (issue #324) in call order — one per
    binding, Producer first.
    """
    conn.on(_TASK_READ, task)
    conn.on_repeat(_EVIDENCE_READ, evidence)
    conn.on_repeat(_CLAIMS_LIST, claims or [])
    if receipt_reads is not None:
        conn.on_repeat(_RECEIPT_OUTSTANDING_READ, _receipt_read_sequence(receipt_reads))
    if iteration is not None:
        conn.on_repeat(_ITERATION_READ, iteration)
    if producer_session is not None:
        conn.on_repeat(_role_is(_SESSION_READ), producer_session)
    conn.on_repeat(
        _role_is(_SESSION_READ),
        reviewer_session
        if reviewer_session is not None
        else _session_row("reviewer", _REVIEWER_SESSION_ID),
    )
    conn.on_repeat(_LOOPS_LIST, loops or [])
    if iterations is not None:
        conn.on_repeat(_ITERATIONS_LIST, iterations)
    conn.on_repeat(_EXECUTIONS_LIST, executions or [])
    conn.on_repeat(_PR_READ, pr_row)


# The focused current-work composition (issue #605): SQL-scoped reads that
# never load a full claim/execution/iteration history or a finalized review
# payload. The predicates key on the focused statements' distinctive
# fragments so they cannot silently match the full-history reads.
_CLAIMED_CLAIMS_LIST = _sql_has("from openorc.task_runtime_send_claims", "status = 'claimed'")
_RUNNING_EXECUTIONS_LIST = _sql_has("from openorc.executions", "status = 'running'")
_CURRENT_ITERATION_READ = _sql_has("max_iteration_number", "outcome is null")
_ITERATION_METADATA_READ = _sql_has("from openorc.review_iterations where id = %s")
_LOOP_BY_ID_READ = _sql_has("from openorc.review_loops where id = %s")
_LATER_ATTEMPT_EXISTS = _sql_has("iteration_number > %s")


def _iteration_metadata_row(
    *,
    iteration_id: Any = _ITERATION_ID,
    number: int = 1,
    plan_revision_id: Any = None,
    task_pull_request_id: Any = None,
    reviewed_head_sha: Any = None,
) -> tuple[Any, ...]:
    """The focused metadata-only iteration row: identity, numbering, and the
    exact subject binding — never the finalized review payload columns."""
    return (
        iteration_id,
        _LOOP_ID,
        number,
        plan_revision_id,
        task_pull_request_id,
        reviewed_head_sha,
    )


def _script_current_work(
    conn: ScriptedConnection,
    *,
    task: tuple[Any, ...],
    evidence: Any = None,
    claims: list[tuple[Any, ...]] | None = None,
    loops: list[tuple[Any, ...]] | None = None,
    current_iteration: Any = None,
    bound_iteration_metadata: Any = None,
    later_attempt_exists: bool = False,
    executions: list[tuple[Any, ...]] | None = None,
    pr_row: Any = None,
    producer_session: Any = None,
    loop_by_id: Any = None,
    receipt_reads: Sequence[Any] | None = None,
) -> None:
    """Script one focused current-work composition, in call order."""
    conn.on(_TASK_READ, task)
    conn.on_repeat(_EVIDENCE_READ, evidence)
    conn.on_repeat(_CLAIMED_CLAIMS_LIST, claims or [])
    if receipt_reads is not None:
        conn.on_repeat(_RECEIPT_OUTSTANDING_READ, _receipt_read_sequence(receipt_reads))
    if producer_session is not None:
        conn.on_repeat(_role_is(_SESSION_READ), producer_session)
    conn.on_repeat(_LOOPS_LIST, loops or [])
    if current_iteration is not None:
        conn.on_repeat(_CURRENT_ITERATION_READ, current_iteration)
    conn.on_repeat(_ITERATION_METADATA_READ, bound_iteration_metadata)
    if loop_by_id is not None:
        conn.on_repeat(_LOOP_BY_ID_READ, loop_by_id)
    conn.on_repeat(_LATER_ATTEMPT_EXISTS, (later_attempt_exists,))
    conn.on_repeat(_RUNNING_EXECUTIONS_LIST, executions or [])
    conn.on_repeat(_PR_READ, pr_row)


def test_current_work_reports_the_reviewers_exact_iteration() -> None:
    conn = ScriptedConnection()
    current_revision = uuid4()
    _script_current_work(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        loops=[_loop_row(purpose="planning")],
        current_iteration=(
            *_iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=2,
                plan_revision_id=current_revision,
            ),
            2,
        ),
    )

    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
            role=WorkflowRole.REVIEWER,
            review_purpose=ReviewLoopPurpose.PLANNING,
            review_iteration_number=2,
        )
    ]


def test_current_work_reports_the_current_pr_review_iteration() -> None:
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="reviewing"),
        loops=[_loop_row(purpose="pr_review")],
        current_iteration=(
            *_iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=1,
                task_pull_request_id=_PR_ID,
                reviewed_head_sha=_HEAD_SHA,
            ),
            1,
        ),
        pr_row=_pr_row(),
    )

    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
            role=WorkflowRole.REVIEWER,
            review_purpose=ReviewLoopPurpose.PR_REVIEW,
            review_iteration_number=1,
        )
    ]


def test_current_work_binds_the_planning_revision_to_the_preceding_review() -> None:
    conn = ScriptedConnection()
    current_revision = uuid4()
    _script_current_work(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        claims=[_claim_row(kind="planning_revise_dispatch", review_iteration_id=_ITERATION_ID)],
        bound_iteration_metadata=(
            _iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=2,
                plan_revision_id=current_revision,
            )
        ),
        later_attempt_exists=False,
        loop_by_id=_loop_row(purpose="planning"),
    )

    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH,
            role=WorkflowRole.PRODUCER,
            review_purpose=ReviewLoopPurpose.PLANNING,
            review_iteration_number=2,
        )
    ]


def test_current_work_never_lists_a_superseded_or_moved_on_revision() -> None:
    current_revision = uuid4()
    stale_revision = uuid4()

    # A later iteration addressing the same exact revision supersedes the
    # claimed planning REVISE: the ``exists`` scalar decides, never a
    # loaded history.
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        claims=[_claim_row(kind="planning_revise_dispatch", review_iteration_id=_ITERATION_ID)],
        bound_iteration_metadata=(
            _iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=2,
                plan_revision_id=current_revision,
            )
        ),
        later_attempt_exists=True,
        loop_by_id=_loop_row(purpose="planning"),
    )
    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == []

    # The bound iteration addresses a revision that is no longer current.
    conn2 = ScriptedConnection()
    _script_current_work(
        conn2,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        claims=[_claim_row(kind="planning_revise_dispatch", review_iteration_id=_ITERATION_ID)],
        bound_iteration_metadata=(
            _iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=2,
                plan_revision_id=stale_revision,
            )
        ),
        loop_by_id=_loop_row(purpose="planning"),
    )
    assert list_task_current_work(_pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == []


def test_current_work_reports_pr_remediation_with_its_bound_iteration() -> None:
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="reviewing"),
        executions=[_execution_row(status="running", review_iteration_id=_ITERATION_ID)],
        bound_iteration_metadata=(
            _iteration_metadata_row(
                iteration_id=_ITERATION_ID,
                number=2,
                task_pull_request_id=_PR_ID,
                reviewed_head_sha=_HEAD_SHA,
            )
        ),
        loop_by_id=_loop_row(purpose="pr_review"),
    )

    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION,
            role=WorkflowRole.PRODUCER,
            review_purpose=ReviewLoopPurpose.PR_REVIEW,
            review_iteration_number=2,
        )
    ]


def test_unknown_review_association_keeps_the_operation_listed() -> None:
    """An exact review association that cannot be established leaves the
    context honestly unknown — it never removes an otherwise-current
    operation."""
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="reviewing"),
        executions=[_execution_row(status="running", review_iteration_id=_ITERATION_ID)],
        bound_iteration_metadata=None,
    )
    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    ]


def test_current_work_never_fabricates_review_context() -> None:
    """Initial planning and authorized implementation carry no review
    context: the collection reports the operations without a fabricated
    iteration number or purpose."""
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="planning"),
        claims=[_claim_row(kind="initial_plan_dispatch")],
    )
    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    ]

    conn2 = ScriptedConnection()
    _script_current_work(
        conn2,
        task=_task_row(status="implementing", current_plan_revision_id=uuid4()),
        executions=[_execution_row(status="running")],
    )
    assert list_task_current_work(_pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    ]

    # The PR compose dispatch at the waiting-for-owner point: no review
    # context either.
    conn3 = ScriptedConnection()
    _script_current_work(
        conn3,
        task=_task_row(status="waiting_for_owner", current_plan_revision_id=uuid4()),
        claims=[
            _claim_row(
                kind="pr_compose_dispatch",
                owner_gate_id=uuid4(),
                subject_head_sha="3" * 40,
            )
        ],
        pr_row=None,
    )
    assert list_task_current_work(_pool(conn3), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PR_COMPOSE_DISPATCH,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    ]


def test_current_work_lists_the_bootstrap_interaction_without_review_context() -> None:
    conn = ScriptedConnection()
    _script_current_work(
        conn,
        task=_task_row(status="planning"),
        evidence=(_STATE_TOKEN, _OBSERVED, None, None),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
        receipt_reads=[[]],
    )
    assert list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == [
        TaskCurrentWork(
            operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            role=WorkflowRole.PRODUCER,
            review_purpose=None,
            review_iteration_number=None,
        )
    ]


def test_archived_blocked_and_terminal_tasks_list_no_current_work() -> None:
    for row in (
        _task_row(status="blocked"),
        _task_row(status="cancelled", archived=True),
        _task_row(status="completed", archived=True),
    ):
        conn = ScriptedConnection()
        conn.on(_TASK_READ, row)
        assert (
            list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID) == []
        )


def test_current_work_command_validation() -> None:
    conn = ScriptedConnection()
    with pytest.raises(InvalidCommandError):
        list_task_current_work(
            _pool(conn),
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            task_id=_TASK_ID,
        )
    with pytest.raises(NotFoundError):
        conn.on(_TASK_READ, None)
        list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID)
    with pytest.raises(NotFoundError):
        other_task = _task_row()
        foreign_row = (other_task[0], uuid4()) + other_task[2:]
        conn.on(_TASK_READ, foreign_row)
        list_task_current_work(_pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID)


def test_idle_ready_producer_session_lists_empty() -> None:
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning"),
        # The bootstrap claimed and settled into its stage evidence: the
        # preparation resolved into its later continuations and the bootstrap
        # itself is never listed again.
        evidence=(_STATE_TOKEN, _OBSERVED, "ready_for_planning", _OBSERVED),
    )

    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_claimed_initial_plan_dispatch_is_the_outstanding_send() -> None:
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=None),
        claims=[_claim_row(kind="initial_plan_dispatch")],
    )

    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert interaction.operation is PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH
    assert interaction.role is WorkflowRole.PRODUCER
    assert interaction.task_agent_session_id == _PRODUCER_SESSION_ID
    assert interaction.subject == {"send_claim_id": str(_CLAIM_ID)}
    assert interaction.started_at == _OBSERVED


def test_moved_on_subjects_are_never_listed() -> None:
    conn = ScriptedConnection()
    stale_revision = uuid4()
    _script_projection(
        conn,
        # The plan revision published: the initial-plan claim is a resolved
        # attempt; the revise claim's iteration addresses an older revision.
        task=_task_row(status="planning", current_plan_revision_id=uuid4()),
        claims=[
            _claim_row(kind="initial_plan_dispatch"),
            _claim_row(kind="planning_revise_dispatch", review_iteration_id=_ITERATION_ID),
            _claim_row(kind="initial_plan_dispatch", status="settled"),
        ],
        iteration=_iteration_row(plan_revision_id=stale_revision),
    )

    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_pr_compose_claim_lists_only_without_a_canonical_pr() -> None:
    gate_id = uuid4()
    head_sha = "0" * 40
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="waiting_for_owner", current_plan_revision_id=uuid4()),
        claims=[
            _claim_row(
                kind="pr_compose_dispatch",
                owner_gate_id=gate_id,
                subject_head_sha=head_sha,
            )
        ],
        pr_row=None,
    )
    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert interaction.operation is PendingTaskRuntimeInteractionOperation.PR_COMPOSE_DISPATCH
    assert interaction.subject == {
        "send_claim_id": str(_CLAIM_ID),
        "owner_gate_id": str(gate_id),
        "subject_head_sha": head_sha,
    }

    # The canonical PR already exists: the compose attempt is resolved.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(status="waiting_for_owner", current_plan_revision_id=uuid4()),
        claims=[
            _claim_row(
                kind="pr_compose_dispatch",
                owner_gate_id=gate_id,
                subject_head_sha=head_sha,
            )
        ],
        pr_row=(
            uuid4(),
            _WORKSPACE_ID,
            _TASK_ID,
            _REPOSITORY_ID,
            7001,
            5,
            "openorc/task-branch",
            "main",
            "1" * 40,
            "open",
            None,
            _OBSERVED,
            _OBSERVED,
            # The #376-extended row shape: honest legacy-NULL presentation
            # and mergeability columns.
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ),
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_unstaged_bootstrap_is_outstanding_and_resolved_is_not() -> None:
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=None),
        evidence=(_STATE_TOKEN, _OBSERVED, None, None),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
        receipt_reads=[None, None],
    )
    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert (
        interaction.operation is PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE
    )
    assert interaction.started_at == _OBSERVED
    assert interaction.subject == {
        "planning_bootstrap_claim_token": str(_STATE_TOKEN),
        "formal_result_outstanding": True,
    }

    # Residue claimed before the instant evidence existed carries None.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(status="planning", current_plan_revision_id=None),
        evidence=(_STATE_TOKEN, None, None, None),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
        receipt_reads=[None, None],
    )
    (residue,) = list_pending_task_runtime_interactions(
        _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert residue.started_at is None

    # A published plan revision resolves the bootstrap at any stage.
    conn3 = ScriptedConnection()
    _script_projection(
        conn3,
        task=_task_row(status="planning", current_plan_revision_id=uuid4()),
        evidence=(_STATE_TOKEN, _OBSERVED, "prepared", _OBSERVED),
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn3), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_outstanding_initialization_receipts_project_the_detached_establishment() -> None:
    """Issue #324: a stage-less claimed bootstrap whose initialization turns
    are durably enqueued projects the detached establishment interaction —
    the PREPARE control has not been sent and is never reported outstanding
    while the initialization is still unobserved."""
    receipt_row = _initialization_receipt_row(_PRODUCER_SESSION_ID)
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=None),
        evidence=(_STATE_TOKEN, _OBSERVED, None, None),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
        receipt_reads=[[receipt_row]],
    )
    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert interaction.operation is PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION
    assert interaction.task_agent_session_id == _PRODUCER_SESSION_ID
    assert interaction.started_at == receipt_row[12]
    assert interaction.subject == {
        "planning_bootstrap_claim_token": str(_STATE_TOKEN),
        "formal_result_outstanding": True,
    }


def _initialization_receipt_row(task_agent_session_id: Any) -> tuple[Any, ...]:
    """One claimed ``session_initialization`` receipt row in the projection's
    19-column read order."""
    return (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        task_agent_session_id,
        "session_initialization",
        "planning_bootstrap_claim",
        _STATE_TOKEN,
        "session_ready",
        None,
        "claimed",
        {},
        None,
        _OBSERVED,
        None,
        None,
        _OBSERVED,
        "ext-session-7",
        {"adapter": "clin", "configuration": {}},
        None,
        None,
    )


def test_prepared_stage_reports_the_outstanding_context_transition() -> None:
    """Issue #87 review fix: a settled ``prepared`` stage is NOT completion
    of the bootstrap — the effectful planning-context transition it
    authorized is still potentially unfinished and must be projected, or
    F2a could never observe a stall between the stage settlement and the
    transition."""
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=None),
        evidence=(_STATE_TOKEN, _OBSERVED, "prepared", _OBSERVED),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
    )
    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert (
        interaction.operation
        is PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION
    )
    assert interaction.role is WorkflowRole.PRODUCER
    # The exact Producer binding and the existing bootstrap claim identity.
    assert interaction.task_agent_session_id == _PRODUCER_SESSION_ID
    assert interaction.subject == {
        "planning_bootstrap_claim_token": str(_STATE_TOKEN),
        # No formal result is outstanding: the PREPARE result already
        # validated; the transition itself is the unsettled effect.
        "formal_result_outstanding": False,
    }
    # The committed start evidence: the stage settlement instant is the
    # instant the validated PREPARE result started the transition.
    assert interaction.started_at == _OBSERVED


def test_ready_for_planning_stage_is_never_an_outstanding_bootstrap() -> None:
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=None),
        evidence=(_STATE_TOKEN, _OBSERVED, "ready_for_planning", _OBSERVED),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_reviewer_review_and_running_execution_are_outstanding() -> None:
    current_revision = uuid4()
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        loops=[_loop_row()],
        iterations=[
            _iteration_row(
                iteration_id=uuid4(),
                number=1,
                plan_revision_id=current_revision,
                outcome="changes_requested",
            ),
            _iteration_row(iteration_id=_ITERATION_ID, number=2, plan_revision_id=current_revision),
        ],
        reviewer_session=_session_row("reviewer", _REVIEWER_SESSION_ID),
    )
    (review,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert review.operation is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
    assert review.role is WorkflowRole.REVIEWER
    assert review.task_agent_session_id == _REVIEWER_SESSION_ID
    assert review.subject == {
        "review_loop_id": str(_LOOP_ID),
        "review_iteration_id": str(_ITERATION_ID),
        "iteration_number": 2,
        "purpose": "planning",
        "plan_revision_id": str(current_revision),
    }

    # A RUNNING authorized-implementation attempt is current work in its own
    # active phase (IMPLEMENTING), with the deterministic ordering by start
    # instant, then operation, then subject identity.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(status="implementing", current_plan_revision_id=current_revision),
        executions=[_execution_row(status="running")],
    )
    (execution,) = list_pending_task_runtime_interactions(
        _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert execution.operation is PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION
    assert execution.started_at == _OBSERVED


def test_a_superseded_unfinalized_attempt_is_never_listed() -> None:
    """Issue #87 review fix: a newer iteration — finalized or not —
    supersedes an older unfinalized attempt; the projection lists the latest
    iteration of the loop overall, never a superseded one."""
    conn = ScriptedConnection()
    current_revision = uuid4()
    _script_projection(
        conn,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        loops=[_loop_row()],
        iterations=[
            _iteration_row(
                iteration_id=_ITERATION_ID,
                number=1,
                plan_revision_id=current_revision,
            ),
            _iteration_row(
                iteration_id=uuid4(),
                number=2,
                plan_revision_id=current_revision,
                outcome="changes_requested",
            ),
        ],
        reviewer_session=_session_row("reviewer", _REVIEWER_SESSION_ID),
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_a_review_off_the_current_phase_or_subject_is_never_listed() -> None:
    """Issue #87 review fix: the outstanding REVIEW projection mirrors the
    dispatch services' currentness proofs — the eligible active phase and
    the exact current workflow subject."""
    current_revision = uuid4()
    stale_revision = uuid4()
    reviewer = _session_row("reviewer", _REVIEWER_SESSION_ID)

    # An implementing Task's planning loop is not a live review.
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="implementing", current_plan_revision_id=current_revision),
        loops=[_loop_row()],
        iterations=[
            _iteration_row(iteration_id=_ITERATION_ID, number=1, plan_revision_id=current_revision)
        ],
        reviewer_session=reviewer,
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # An Owner-gated waiting Task has no live review either.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(
            status="waiting_for_owner",
            current_plan_revision_id=current_revision,
            gate_id=uuid4(),
        ),
        loops=[_loop_row()],
        iterations=[
            _iteration_row(iteration_id=_ITERATION_ID, number=1, plan_revision_id=current_revision)
        ],
        reviewer_session=reviewer,
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # A planning attempt addressing a revision that is no longer current.
    conn3 = ScriptedConnection()
    _script_projection(
        conn3,
        task=_task_row(status="planning", current_plan_revision_id=current_revision),
        loops=[_loop_row()],
        iterations=[
            _iteration_row(iteration_id=_ITERATION_ID, number=1, plan_revision_id=stale_revision)
        ],
        reviewer_session=reviewer,
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn3), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_a_current_pr_review_attempt_is_listed_and_a_moved_on_one_is_not() -> None:
    """Issue #87 review fix: a PR-review attempt is current work only while
    the Task is REVIEWING with no current Owner gate, the canonical PR is
    exactly the addressed one, and the reviewed head is still the PR's
    head."""
    reviewer = _session_row("reviewer", _REVIEWER_SESSION_ID)
    pr_iteration = _iteration_row(
        iteration_id=_ITERATION_ID,
        number=1,
        task_pull_request_id=_PR_ID,
        reviewed_head_sha=_HEAD_SHA,
    )

    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="reviewing"),
        loops=[_loop_row(purpose="pr_review")],
        iterations=[pr_iteration],
        pr_row=_pr_row(),
        reviewer_session=reviewer,
    )
    (interaction,) = list_pending_task_runtime_interactions(
        _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert interaction.operation is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
    assert interaction.subject == {
        "review_loop_id": str(_LOOP_ID),
        "review_iteration_id": str(_ITERATION_ID),
        "iteration_number": 1,
        "purpose": "pr_review",
        "task_pull_request_id": str(_PR_ID),
        "reviewed_head_sha": _HEAD_SHA,
    }

    # The reviewed head is no longer the PR's head: a stale attempt.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(status="reviewing"),
        loops=[_loop_row(purpose="pr_review")],
        iterations=[pr_iteration],
        pr_row=_pr_row(head_sha="2" * 40),
        reviewer_session=reviewer,
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # A current Owner gate suspends the review dispatch.
    conn3 = ScriptedConnection()
    _script_projection(
        conn3,
        task=_task_row(status="reviewing", gate_id=uuid4()),
        loops=[_loop_row(purpose="pr_review")],
        iterations=[pr_iteration],
        pr_row=_pr_row(),
        reviewer_session=reviewer,
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn3), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_a_blocked_task_retains_its_claims_but_lists_no_active_work() -> None:
    """Issue #87 review fix: an Owner-blocked Task's unresolved durable
    claims are preserved untouched for later recovery (F4b) — but they are
    never returned as eligible active work. The concrete scenario: the
    Owner aborts the Task after the initial PLAN send was claimed but
    before its formal result settles; the claim row stays ``claimed`` in
    persistence (the persistence layer lists the whole claim history,
    claimed rows included — proven against real Postgres by the
    integration suite), while the projection reports nothing."""
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="blocked"),
        claims=[_claim_row(kind="initial_plan_dispatch")],
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )


def test_phase_ineligible_operations_are_never_listed() -> None:
    """Issue #87 review fix: every projected operation must sit in the
    active phase its dispatch service requires — the unresolved durable
    facts stay claimed, but a moved-on phase is never reported as active
    work."""
    # The bootstrap interaction only projects on a PLANNING Task.
    conn = ScriptedConnection()
    _script_projection(
        conn,
        task=_task_row(status="reviewing", current_plan_revision_id=uuid4()),
        evidence=(_STATE_TOKEN, _OBSERVED, None, None),
        producer_session=_session_row("producer", _PRODUCER_SESSION_ID),
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # A claimed initial PLAN on a Task that has moved past PLANNING.
    conn2 = ScriptedConnection()
    _script_projection(
        conn2,
        task=_task_row(status="implementing", current_plan_revision_id=uuid4()),
        claims=[_claim_row(kind="initial_plan_dispatch")],
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn2), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # A claimed planning REVISE on a Task that has moved past PLANNING.
    conn3 = ScriptedConnection()
    _script_projection(
        conn3,
        task=_task_row(status="waiting_for_owner", current_plan_revision_id=uuid4()),
        claims=[_claim_row(kind="planning_revise_dispatch", review_iteration_id=_ITERATION_ID)],
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn3), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )

    # A RUNNING authorized-implementation attempt only projects on an
    # IMPLEMENTING Task; its remediation counterpart only on a REVIEWING
    # Task — and vice versa.
    conn4 = ScriptedConnection()
    _script_projection(
        conn4,
        task=_task_row(status="reviewing", current_plan_revision_id=uuid4()),
        executions=[_execution_row(status="running")],
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn4), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )
    conn5 = ScriptedConnection()
    _script_projection(
        conn5,
        task=_task_row(status="implementing", current_plan_revision_id=uuid4()),
        executions=[_execution_row(status="running", review_iteration_id=_ITERATION_ID)],
    )
    assert (
        list_pending_task_runtime_interactions(
            _pool(conn5), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
        == []
    )
    # ...while the remediation attempt on a REVIEWING Task is eligible.
    conn6 = ScriptedConnection()
    _script_projection(
        conn6,
        task=_task_row(status="reviewing", current_plan_revision_id=uuid4()),
        executions=[_execution_row(status="running", review_iteration_id=_ITERATION_ID)],
    )
    (remediation,) = list_pending_task_runtime_interactions(
        _pool(conn6), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
    )
    assert remediation.operation is PendingTaskRuntimeInteractionOperation.PR_REMEDIATION_EXECUTION


def test_archived_and_terminal_tasks_never_list_history() -> None:
    conn = ScriptedConnection()
    for row in (
        _task_row(status="cancelled", archived=True),
        _task_row(status="completed", archived=True),
        _task_row(status="cancelled", archived=True),
    ):
        conn = ScriptedConnection()
        conn.on(_TASK_READ, row)
        assert (
            list_pending_task_runtime_interactions(
                _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
            )
            == []
        )


def test_command_validation() -> None:
    conn = ScriptedConnection()
    with pytest.raises(InvalidCommandError):
        list_pending_task_runtime_interactions(
            _pool(conn),
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            task_id=_TASK_ID,
        )
    with pytest.raises(NotFoundError):
        conn.on(_TASK_READ, None)
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
    with pytest.raises(NotFoundError):
        other_task = _task_row()
        foreign_row = (other_task[0], uuid4()) + other_task[2:]
        conn.on(_TASK_READ, foreign_row)
        list_pending_task_runtime_interactions(
            _pool(conn), workspace_id=_WORKSPACE_ID, task_id=_TASK_ID
        )
