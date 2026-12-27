"""The Owner's controlled abandonment command (issue #575): focused tests.

The positive path proves the controlled release condition end to end on the
scripted durable shape: the bounded run-activity inspection, the explicit
acknowledgement, the guarded gate resolution, the atomic CANCELLED
terminalization, the auditable Owner decision event, the untouched claim and
receipt, and the explicitly archive-only final finalization. The negatives
prove every eligibility fact and every inspection refusal class, and that a
second abandonment is a truthful refusal on the committed subject.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from openorc.domain.detached_turns import SessionRunActivityVerdict
from openorc.persistence.pool import DatabasePool
from openorc.services import task_owner_abandon
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.task_owner_abandon import abandon_task
from tests.fakes.task_rows import task_row as _fake_task_row
from tests.test_services_task_abort import _intent_row
from tests.test_services_task_detached_turn_correlation import (
    _execution_row,
    _staged_row,
)
from tests.test_services_task_pr_review_decision import (
    _EVENT_INSERT,
    _event_returned_row,
    _event_types,
)
from tests.test_services_task_pr_review_dispatch import (
    _ACCOUNT_BARRIER,
    _ACCOUNT_OPERATIONAL_ROW,
    _OWNER_PROFILE_ID,
    _SESSION_READ,
    _STATE_TOKEN,
    _TASK_ID,
    _TASK_READ,
    _TASK_READ_LOCKED,
    _WORKSPACE_ID,
    _WORKSPACE_READ,
    ScriptedConnection,
    _pool,
    _pr_row,
    _session_row,
    _sql_has,
    _sql_lacks,
    _task_row,
    _ws_row,
)

_OBSERVED = datetime(2026, 12, 23, 12, 0, 0, tzinfo=UTC)
_GATE_ID = uuid4()
_BLOCK_ID = uuid4()
_CLAIM_ID = uuid4()
_RECEIPT_ID = uuid4()
_EPISODE_ID = uuid4()
_REVIEW_ITERATION_ID = uuid4()
_NEXT_TOKEN = uuid4()
_PRODUCER_EXTERNAL = "fake-producer-1"
_REVIEWER_EXTERNAL = "fake-reviewer-1"
_CONNECTION_ID = uuid4()
_PRODUCER_SESSION_ID = uuid4()
_REVIEWER_SESSION_ID = uuid4()

_STRANDED_CONTEXT: dict[str, Any] = {
    "operation_family": "planning_revise_dispatch",
    "error_code": "runtime_delivery_uncertain",
    "effect_evidence": "effect_unclassified",
    "failure_episode_id": str(_EPISODE_ID),
}

_BLOCKED_TASK_ROW = _task_row(
    status="blocked",
    state_token=_STATE_TOKEN,
    current_gate_id=_GATE_ID,
)

_GATE_READ = _sql_has("from openorc.owner_gates where id = %s")
_BLOCK_READ = _sql_has("from openorc.task_blocks where id = %s")
_EPISODE_READ = _sql_has("from openorc.operational_failure_episodes where id = %s")
_INTENTS_LIST = _sql_has("from openorc.task_interrupt_intents")
_RESUME_OPEN_LIST = _sql_has(
    "from openorc.task_resume_intents", "status in ('authorized', 'dispatched')"
)
_RESUME_ALL_LIST = _sql_lacks(_sql_has("from openorc.task_resume_intents"), "status in")
_RUNTIME_REQUESTS_LIST = _sql_has("from openorc.runtime_requests", "where task_id = %s order by")
_ATTEMPTS_LIST = _sql_has(
    "from openorc.operational_failure_attempts", "where episode_id = %s order by"
)
_BOOTSTRAP_EVIDENCE_READ = _sql_has(
    "select planning_bootstrap_claim_token", "from openorc.tasks where id = %s"
)
_CURRENT_BLOCKS_LIST = _sql_has("from openorc.task_blocks", "resolved_at is null order by")
_REVIEW_ITERATION_READ = _sql_has("from openorc.review_iterations where id = %s")
_LOOP_ITERATIONS_READ = _sql_has("from openorc.review_iterations where review_loop_id = %s")
_PR_READ = _sql_has("from openorc.task_pull_requests", "where task_id = %s")
_EXECUTIONS_LIST = _sql_has("from openorc.executions")
_CLAIMS_LIST = _sql_has("from openorc.task_runtime_send_claims", "where task_id = %s order by")
_CLAIM_LOCK = _sql_has("from openorc.task_runtime_send_claims", "where id = %s for update")
_RECEIPTS_LIST = _sql_has("from openorc.task_hub_run_receipts", "original_attempt_id = %s")
_RECEIPT_LOCK = _sql_has("from openorc.task_hub_run_receipts", "where id = %s for update")
_STAGED_PLAIN = _sql_lacks(_sql_has("from openorc.task_hub_run_early_completions"), "for update")
_STAGED_LOCK = _sql_has("from openorc.task_hub_run_early_completions", "for update")
_LOOP_LIST = _sql_has("from openorc.review_loops")
_GATE_RESOLVE = _sql_has("update openorc.owner_gates", "set status = %s")
_GATE_TASK_CLEAR = _sql_has("update openorc.tasks", "current_owner_gate_id = null")
_TERMINALIZATION_COMMIT = _sql_has(
    "update openorc.tasks",
    "terminalization_outcome = %s",
)
_GATE_ROW = (
    _GATE_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    "block_resolution",
    "pending",
    None,
    None,
    None,
    _BLOCK_ID,
    None,
    _OBSERVED,
)

_RESOLVED_GATE_ROW = (
    _GATE_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    "block_resolution",
    "cancelled",
    None,
    None,
    None,
    _BLOCK_ID,
    _OBSERVED,
    _OBSERVED,
)

_BLOCK_ROW = (
    _BLOCK_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    "runtime_failure",
    _STRANDED_CONTEXT,
    None,
    _OBSERVED,
)

_EPISODE_ROW = (
    _EPISODE_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    "planning_revise_dispatch",
    "runtime_send_claim",
    _CLAIM_ID,
    {},
    _BLOCK_ID,
    _OBSERVED,
)

_CLAIM_ROW = (
    _CLAIM_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    "planning_revise_dispatch",
    _PRODUCER_SESSION_ID,
    _REVIEW_ITERATION_ID,
    None,
    None,
    None,
    "claimed",
    {},
    _OBSERVED,
    None,
    _OBSERVED,
)

_RECEIPT_ROW = (
    _RECEIPT_ID,
    _WORKSPACE_ID,
    _TASK_ID,
    _PRODUCER_SESSION_ID,
    "planning_revise_dispatch",
    "runtime_send_claim",
    _CLAIM_ID,
    "plan_result",
    None,
    "claimed",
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
    None,
)

_COMMITTED_TASK_ROW = _task_row(
    status="blocked",
    state_token=_NEXT_TOKEN,
    terminalization_outcome="cancelled",
    terminalization_origin="owner_cancelled",
    terminalization_established_at=_OBSERVED,
)

_CLEARED_TASK_ROW = _task_row(
    status="blocked",
    state_token=_NEXT_TOKEN,
    current_gate_id=None,
)


class _FakeInspectionSource:
    """The inspection seam recording the exact consultations."""

    def __init__(
        self,
        verdicts: dict[str, SessionRunActivityVerdict] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.consulted: list[str] = []
        self._verdicts = verdicts or {}
        self._error = error

    def consult_session_run_activity(
        self, *, workspace_id: UUID, connection_id: UUID, external_session_id: str
    ) -> SessionRunActivityVerdict:
        self.consulted.append(external_session_id)
        if self._error is not None:
            raise self._error
        return self._verdicts.get(external_session_id, SessionRunActivityVerdict.NO_KNOWN_ACTIVITY)


def _script_phase_a0(conn: ScriptedConnection, *, task_row: Any = _BLOCKED_TASK_ROW) -> None:
    """Script the Phase-A0 authorization pass (before any runtime I/O)."""
    conn.on(_ACCOUNT_BARRIER, _ACCOUNT_OPERATIONAL_ROW)
    conn.on(_WORKSPACE_READ, _ws_row())
    # require_workspace_task's task read plus require_current_task's re-read.
    conn.on(_TASK_READ, task_row)
    conn.on(_TASK_READ, task_row)


def _script_phase_a(conn: ScriptedConnection) -> None:
    """Script both role bindings' read-only Phase-A resolution reads."""
    producer, reviewer = (
        _session_row("producer", _PRODUCER_SESSION_ID, _PRODUCER_EXTERNAL),
        _session_row("reviewer", _REVIEWER_SESSION_ID, _REVIEWER_EXTERNAL),
    )
    conn.on(_SESSION_READ, producer)
    conn.on(_SESSION_READ, reviewer)


def _script_stranded_decision(
    conn: ScriptedConnection,
    *,
    task_row: Any = _BLOCKED_TASK_ROW,
    gate_row: Any = _GATE_ROW,
    block_row: Any = _BLOCK_ROW,
    episode_row: Any = _EPISODE_ROW,
    attempts: Any = None,
    intents: Any = None,
    resume_intents: Any = None,
    runtime_requests: Any = None,
    pull_request: Any = None,
    executions: Any = None,
    claims: Any = None,
    receipts: Any = None,
    claim_row: Any = _CLAIM_ROW,
    receipt_row: Any = _RECEIPT_ROW,
    staged: Any = None,
    loops: Any = None,
    current_blocks: Any = None,
    resolved_gate_row: Any = _RESOLVED_GATE_ROW,
    cleared_task_row: Any = _CLEARED_TASK_ROW,
    committed_task_row: Any = _COMMITTED_TASK_ROW,
) -> None:
    # The bootstrap-evidence read's SQL also satisfies the plain Task-read
    # predicate, so its handler is registered first and outranks it.
    conn.on(_BOOTSTRAP_EVIDENCE_READ, None)
    """Script the full authorized command sequence, in consumption order:
    the Phase-A0 authorization pass, the Phase-A session reads, and the one
    shared decision transaction (the reused cancellation accounting guard's
    reads included, with its publication and review-dispatch families)."""
    # --- Phase A0: authorization and currentness before any runtime I/O ---
    _script_phase_a0(conn, task_row=task_row)
    # --- Phase A: both exact bound sessions' reads ---
    # --- Phase A: both exact bound sessions' reads ---
    _script_phase_a(conn)
    # --- Phase B: the one shared short decision transaction ---
    conn.on(_ACCOUNT_BARRIER, _ACCOUNT_OPERATIONAL_ROW)
    conn.on(_WORKSPACE_READ, _ws_row())
    conn.on_repeat(_TASK_READ, task_row)
    conn.on_repeat(_TASK_READ_LOCKED, task_row)
    conn.on_repeat(_GATE_READ, gate_row)
    conn.on(_BLOCK_READ, block_row)
    conn.on(_EPISODE_READ, episode_row)
    conn.on(_ATTEMPTS_LIST, [] if attempts is None else attempts)
    conn.on(_PR_READ, pull_request)
    conn.on(_EXECUTIONS_LIST, [] if executions is None else executions)
    producer_row, reviewer_row = (
        _session_row("producer", _PRODUCER_SESSION_ID, _PRODUCER_EXTERNAL),
        _session_row("reviewer", _REVIEWER_SESSION_ID, _REVIEWER_EXTERNAL),
    )
    conn.on(_SESSION_READ, producer_row)
    conn.on(_SESSION_READ, reviewer_row)
    conn.on(_CLAIMS_LIST, [claim_row] if claims is None else claims)
    conn.on(_RECEIPTS_LIST, [receipt_row] if receipts is None else receipts)
    conn.on(_STAGED_PLAIN, staged)
    # --- the reused cancellation accounting guard's reads ---
    conn.on(_PR_READ, pull_request)
    conn.on(_INTENTS_LIST, [] if intents is None else intents)
    conn.on(_RESUME_OPEN_LIST, [] if resume_intents is None else resume_intents)
    conn.on(_RESUME_ALL_LIST, [] if resume_intents is None else resume_intents)
    conn.on(_EXECUTIONS_LIST, [] if executions is None else executions)
    conn.on(_RUNTIME_REQUESTS_LIST, [] if runtime_requests is None else runtime_requests)
    conn.on(_CLAIMS_LIST, [claim_row] if claims is None else claims)
    conn.on(_BOOTSTRAP_EVIDENCE_READ, None)
    conn.on(_LOOP_LIST, [] if loops is None else loops)
    conn.on(_CURRENT_BLOCKS_LIST, [] if current_blocks is None else current_blocks)
    # --- the locked claim/receipt re-verification ---
    conn.on(_CLAIM_LOCK, claim_row)
    conn.on(_RECEIPT_LOCK, receipt_row)
    conn.on(_STAGED_LOCK, staged)
    conn.on(_GATE_RESOLVE, resolved_gate_row)
    conn.on(_GATE_TASK_CLEAR, cleared_task_row)
    conn.on_repeat(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    conn.on(_LOOP_LIST, [] if loops is None else loops)
    conn.on(_TERMINALIZATION_COMMIT, committed_task_row)


def _abandon(
    conn: ScriptedConnection,
    source: Any,
    *,
    acknowledge: bool = True,
    token: Any = _STATE_TOKEN,
) -> Any:
    return abandon_task(
        _pool(conn),
        source,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        expected_state_token=token,
        acknowledge_uncertain_delivery=acknowledge,
    )


# --- the positive controlled-abandonment path -----------------------------------


def test_the_controlled_abandonment_commits_and_finalizes_archive_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arranged: list[tuple[str, Any, Any | None]] = []

    def _arrange(
        pool: DatabasePool, submission: Any, *, workspace_id: UUID, task_id: UUID, **kwargs: Any
    ) -> Any:
        arranged.append((str(task_id), submission, kwargs.get("queue_wake")))
        return None

    monkeypatch.setattr(task_owner_abandon, "arrange_task_terminal_finalization", _arrange)
    conn = ScriptedConnection()
    _script_stranded_decision(conn)
    source = _FakeInspectionSource()

    outcome = _abandon(conn, source)

    assert outcome.kind is task_owner_abandon.TaskAbandonOutcomeKind.ABANDONED
    assert outcome.task.terminalization_outcome is not None
    assert outcome.owner_gate.status.value == "cancelled"
    # The bounded inspection consulted both exact bound sessions.
    assert source.consulted == [_PRODUCER_EXTERNAL, _REVIEWER_EXTERNAL]
    # The committed decision is the auditable Owner abandonment audit.
    assert _event_types(conn) == ["owner_gate_resolved", "task_abandoned"]
    # The claim and its receipt are never written: uncertainty stays durable.
    executed = [" ".join(sql.split()) for sql, _ in conn.executed]
    assert not any("update openorc.task_runtime_send_claims" in sql for sql in executed)
    assert not any("update openorc.task_hub_run_receipts" in sql for sql in executed)
    # The final finalization is explicitly archive-only: no cleanup submission.
    assert arranged == [(str(_TASK_ID), None, None)]


def test_a_missing_or_false_acknowledgement_refuses_before_any_effect() -> None:
    conn = ScriptedConnection()
    with pytest.raises(InvalidCommandError, match="acknowledge_uncertain_delivery"):
        _abandon(conn, _FakeInspectionSource(), acknowledge=False)
    assert conn.executed == []


def test_a_stale_state_token_is_a_truthful_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    arranged: list[Any] = []
    monkeypatch.setattr(
        task_owner_abandon,
        "arrange_task_terminal_finalization",
        lambda *a, **k: arranged.append(a),
    )
    conn = ScriptedConnection()
    _script_stranded_decision(
        conn, task_row=_task_row(status="blocked", state_token=uuid4(), current_gate_id=_GATE_ID)
    )
    with pytest.raises(StaleOperationError):
        _abandon(conn, _FakeInspectionSource())
    assert arranged == []


# --- the inspection release condition -------------------------------------------


def test_an_active_or_queued_run_refuses_without_any_effect() -> None:
    conn = ScriptedConnection()
    _script_phase_a0(conn)
    _script_phase_a(conn)
    source = _FakeInspectionSource(
        verdicts={_PRODUCER_EXTERNAL: SessionRunActivityVerdict.ACTIVE_OR_QUEUED_RUN}
    )
    with pytest.raises(ConflictError, match="active or queued"):
        _abandon(conn, source)
    assert source.consulted == [_PRODUCER_EXTERNAL]
    executed = [" ".join(sql.split()) for sql, _ in conn.executed]
    assert not any(sql.startswith("insert") or sql.startswith("update") for sql in executed)


def test_an_inconclusive_inspection_refuses_fail_closed() -> None:
    conn = ScriptedConnection()
    _script_phase_a0(conn)
    _script_phase_a(conn)
    source = _FakeInspectionSource(
        verdicts={_PRODUCER_EXTERNAL: SessionRunActivityVerdict.UNRESOLVED_ACTIVITY}
    )
    with pytest.raises(ConflictError, match="inconclusive"):
        _abandon(conn, source)


def test_a_failed_consultation_refuses_fail_closed() -> None:
    conn = ScriptedConnection()
    _script_phase_a0(conn)
    _script_phase_a(conn)
    source = _FakeInspectionSource(error=RuntimeError("transport down"))
    with pytest.raises(ConflictError, match="inspection failed"):
        _abandon(conn, source)


def test_an_unavailable_inspection_seam_refuses_fail_closed() -> None:
    conn = ScriptedConnection()
    _script_phase_a0(conn)
    with pytest.raises(ConflictError, match="inspection seam is unavailable"):
        _abandon(conn, None)
    assert not any("task_agent_sessions" in sql for sql, _ in conn.executed)


# --- the stranded-shape eligibility negatives ------------------------------------


@contextmanager
def _stranded_refusal(monkeypatch: pytest.MonkeyPatch, match: str, **overrides: Any) -> Any:
    """Run one refusal case against the scripted stranded composition."""
    arranged: list[Any] = []
    monkeypatch.setattr(
        task_owner_abandon,
        "arrange_task_terminal_finalization",
        lambda *a, **k: arranged.append(a),
    )
    conn = ScriptedConnection()
    _script_stranded_decision(conn, **overrides)
    with pytest.raises((ConflictError, StaleOperationError), match=match):
        yield conn
    assert arranged == []


def test_a_non_block_resolution_gate_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "block_resolution gate",
        gate_row=(
            _GATE_ID,
            _WORKSPACE_ID,
            _TASK_ID,
            "cost_limit",
            "pending",
            None,
            None,
            None,
            _BLOCK_ID,
            None,
            _OBSERVED,
        ),
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_non_uncertain_effect_evidence_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "unclassified effect evidence",
        block_row=(
            _BLOCK_ID,
            _WORKSPACE_ID,
            _TASK_ID,
            "runtime_failure",
            {**_STRANDED_CONTEXT, "effect_evidence": "known_failed"},
            None,
            _OBSERVED,
        ),
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_an_escalation_episode_mismatch_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "failure episode",
        episode_row=(
            _EPISODE_ID,
            _WORKSPACE_ID,
            _TASK_ID,
            "planning_revise_dispatch",
            "runtime_send_claim",
            uuid4(),
            {},
            _BLOCK_ID,
            _OBSERVED,
        ),
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_an_outstanding_owner_interrupt_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "not settled",
        intents=[_intent_row(status="unsettled")],
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_canonical_pull_request_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(monkeypatch, "canonical pull request", pull_request=_pr_row()) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_an_open_execution_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch, "open implementation execution", executions=[_execution_row()]
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_second_outstanding_claim_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    second = (
        uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "planning_revise_dispatch",
        _PRODUCER_SESSION_ID,
        _REVIEW_ITERATION_ID,
        None,
        None,
        None,
        "claimed",
        {},
        _OBSERVED,
        None,
        _OBSERVED,
    )
    with _stranded_refusal(monkeypatch, "exactly one claimed", claims=[_CLAIM_ROW, second]) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_an_acknowledged_admission_receipt_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    admitted = (
        _RECEIPT_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        _PRODUCER_SESSION_ID,
        "planning_revise_dispatch",
        "runtime_send_claim",
        _CLAIM_ID,
        "plan_result",
        "hub-run-7",
        "admitted",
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
        None,
    )
    with _stranded_refusal(
        monkeypatch,
        "acknowledged admission",
        receipts=[admitted],
        receipt_row=admitted,
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_staged_completion_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "staged completion evidence",
        staged=_staged_row(candidate="done"),
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_committed_terminalization_is_a_truthful_second_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _stranded_refusal(
        monkeypatch,
        "stale",
        task_row=_COMMITTED_TASK_ROW,
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


# --- the reused accounting safeguards' representative regressions ---------------


def test_an_unconsumed_authorized_retry_attempt_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _stranded_refusal(
        monkeypatch,
        "unconsumed authorized retry attempt",
        attempts=[
            (
                uuid4(),
                _WORKSPACE_ID,
                _TASK_ID,
                _EPISODE_ID,
                2,
                "prior_authorized",
                _CLAIM_ID,
                "runtime_delivery_uncertain",
                _OBSERVED,
                None,
                None,
                _OBSERVED,
                "retry",
                None,
                None,
            )
        ],
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_an_open_resume_record_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "session-resume record",
        resume_intents=[
            (
                uuid4(),
                _WORKSPACE_ID,
                _TASK_ID,
                _PRODUCER_SESSION_ID,
                _BLOCK_ID,
                "producer",
                _PRODUCER_EXTERNAL,
                _OWNER_PROFILE_ID,
                "authorized",
                {},
                {},
                _OBSERVED,
                _OBSERVED,
            )
        ],
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_pending_runtime_request_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    with _stranded_refusal(
        monkeypatch,
        "pending runtime request",
        runtime_requests=[
            (
                uuid4(),
                _WORKSPACE_ID,
                _TASK_ID,
                _PRODUCER_SESSION_ID,
                "action_approval",
                "ext-approval-1",
                "pending",
                None,
                None,
                _OBSERVED,
            )
        ],
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_another_claimed_send_claim_of_a_different_family_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    other = (
        uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "initial_plan_dispatch",
        _PRODUCER_SESSION_ID,
        None,
        None,
        None,
        None,
        "claimed",
        {},
        _OBSERVED,
        None,
        _OBSERVED,
    )
    with _stranded_refusal(
        monkeypatch,
        "unsettled runtime send claim",
        claims=[_CLAIM_ROW, other],
    ) as conn:
        _abandon(conn, _FakeInspectionSource())


def test_a_superseded_planning_revision_subject_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _stranded_refusal(
        monkeypatch,
        "no longer addresses the task's current subject",
        task_row=_fake_task_row(
            id=_TASK_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=uuid4(),
            github_issue_id=503,
            status="blocked",
            state_token=_STATE_TOKEN,
            current_owner_gate_id=_GATE_ID,
            current_plan_revision_id=uuid4(),
            source_requirements_fingerprint="a" * 64,
            created_at=_OBSERVED,
            updated_at=_OBSERVED,
        ),
    ) as conn:
        conn.on(
            _REVIEW_ITERATION_READ,
            (
                _REVIEW_ITERATION_ID,
                _WORKSPACE_ID,
                _TASK_ID,
                uuid4(),
                1,
                uuid4(),
                None,
                None,
                "changes_requested",
                "revise please",
                ["fix the stranded dispatch"],
                _OBSERVED,
                _OBSERVED,
            ),
        )
        _abandon(conn, _FakeInspectionSource())


# --- the authorization-first boundary -------------------------------------------


def test_a_foreign_workspace_refuses_before_any_runtime_consultation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arranged: list[Any] = []
    monkeypatch.setattr(
        task_owner_abandon,
        "arrange_task_terminal_finalization",
        lambda *a, **k: arranged.append(a),
    )
    conn = ScriptedConnection()
    conn.on(_ACCOUNT_BARRIER, _ACCOUNT_OPERATIONAL_ROW)
    conn.on(_WORKSPACE_READ, _ws_row(owner=uuid4()))
    source = _FakeInspectionSource()
    with pytest.raises(NotFoundError):
        _abandon(conn, source)
    assert source.consulted == []
    assert not any("task_agent_sessions" in sql for sql, _ in conn.executed)
    assert arranged == []
