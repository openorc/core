"""Deterministic tests for the E10b unified Task-cancellation command (issue #228).

Scripted SQL-connection seams, a stubbed B7 reconciliation, and a fake
GitHub close client prove the unified Owner Cancel command on its critical
paths:

- the lifecycle ordering: the available authoritative canonical-PR facts are
  established BEFORE any irreversible mutation — a PR already authoritatively
  confirmed merged at the point of decision routes to E10a's shared
  completion path (never an Owner CANCELLED claim), while a read failure
  still allows cancellation with a durable unresolved PR-close obligation;
- the one shared decision transaction applies the gate ``CANCELLED``
  resolution (exact current pending gate of any type, no fabricated gate),
  the OPEN ReviewLoop closures, the exact-Task terminalization commitment
  (preserving the authorized CANCELLED outcome and its origin across the
  bounded external cleanup interaction), and the one-shot PR-close intent
  atomically; the terminal finalization handoff follows strictly after the
  commit;
- the one bounded pre-archival closure attempt (issue #608): already
  closed-unmerged records no-action with no write; a PR observed merged
  after terminal cancellation preserves the terminalization outcome; an
  open PR is closed exactly once under the recorded Profile's credential;
  definitive rejections record ``failed`` and uncertain outcomes record
  ``unknown`` — never blindly replayed; positively proven non-deliveries
  (a failed authoritative read or a pre-delivery condition) record
  ``failed`` with their ``delivery: not_sent`` evidence instead of
  retaining a pending obligation, and the finalizer's archival commit
  settles a hypothetically still-pending intent as ``unknown``;
- the accounted-runtime veto (unsettled interrupts, open executions,
  pending runtime requests) and the inapplicable/stale classifications
  mutate nothing;
- the positive-accounting repairs (issue #510): an ordinary attributable
  bootstrap-establishment failure, a terminal or refused PREPARE dispatch,
  a positively accounted prepared-context transition failure, an exact
  receipt-backed terminal Reviewer failure, and a claimed send/Review/
  PREPARE turn interrupted by a settled current-episode stop or Resume
  lineage offer and execute safe Cancel — while missing, contradicted,
  uncertain, or foreign evidence, and mere failure classification without
  receipt-backed accounting, keep both the offer and the action vetoed.

No live GitHub or Postgres access; the reconciliation, the completion seam,
the credential resolution, and the route resolution are stubbed at their
module seams (their own modules own those matrices).
"""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from openorc.adapters.github import (
    GitHubOutcomeUncertainError,
    GitHubPullRequestCloseOperation,
    GitHubPullRequestCloseResult,
    GitHubRepositoryObservation,
)
from openorc.domain.detached_turns import (
    SETTLEMENT_INTERRUPTED_TURN,
    SETTLEMENT_OBSERVED_FAILURE,
    SETTLEMENT_OUTCOME_LABEL_KEY,
    TaskDetachedTurnReceiptStatus,
)
from openorc.domain.executions import ExecutionStatus
from openorc.domain.gates import OwnerGateStatus
from openorc.domain.intents import (
    TaskInterruptIntentStatus,
    TaskPullRequestCloseIntent,
    TaskPullRequestCloseIntentStatus,
    TaskResumeIntentStatus,
)
from openorc.domain.operational_failures import (
    FailureEffectEvidence,
    OriginalAttemptKind,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.pull_requests import TaskPullRequest, TaskPullRequestState
from openorc.domain.reviews import ReviewLoopPurpose, ReviewLoopStatus
from openorc.domain.runtime_requests import RuntimeRequestStatus
from openorc.domain.send_claims import TaskRuntimeSendClaimKind, TaskRuntimeSendClaimStatus
from openorc.domain.tasks import TaskPlanningBootstrapStage, TaskStatus
from openorc.persistence import blocks as block_records
from openorc.persistence import executions as execution_records
from openorc.persistence import gates as gate_records
from openorc.persistence import intents as intent_records
from openorc.persistence import operational_failures as failure_records
from openorc.persistence import reviews as review_records
from openorc.persistence import runtime_requests as runtime_request_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import tasks as task_records
from openorc.persistence.pool import DatabasePool
from openorc.services import task_cancellation, task_subject_guards
from openorc.services.errors import (
    AuthorizationError,
    ConflictError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.task_cancellation import (
    TaskCancellationOutcomeKind,
    TaskPrClosureOutcomeKind,
    cancel_task,
    cancel_task_composition,
    cancel_task_for_confirmed_pr_closure,
)
from openorc.services.task_terminal_finalization import TerminalFinalizationSubmissionOutcome
from tests.fakes.task_rows import task_row
from tests.test_services_task_pr_review_decision import (
    _EVENT_INSERT,
    _event_returned_row,
    _event_types,
    _gate_row,
)
from tests.test_services_task_pr_review_dispatch import (
    _ACCOUNT_BARRIER,
    _ACCOUNT_OPERATIONAL_ROW,
    _GITHUB_REPOSITORY_ID,
    _HEAD_SHA,
    _OWNER_PROFILE_ID,
    _PR_ID,
    _PR_NUMBER,
    _REPOSITORY_ID,
    _STATE_TOKEN,
    _TASK_ID,
    _TASK_READ,
    _TASK_READ_LOCKED,
    _WORKSPACE_ID,
    _WORKSPACE_READ,
    ScriptedConnection,
    _count,
    _pool,
    _sql_has,
    _ws_row,
)

_OBSERVED = datetime(2026, 10, 23, 12, 0, 0, tzinfo=UTC)
_CANCELLED_TOKEN = uuid4()
_GATE_ID = uuid4()
_OTHER_GATE_ID = uuid4()
_LOOP_ID = uuid4()
_GITHUB_PR_ID = 555
_REVISION_ID = uuid4()
_LATER_REVISION_ID = uuid4()
_ITERATION_ID = uuid4()
_LATER_ITERATION_ID = uuid4()
_BLOCK_ID = uuid4()
_OTHER_BLOCK_ID = uuid4()
_EPISODE_ID = uuid4()

_GATE_READ = _sql_has("from openorc.owner_gates where id")
_GATE_UPDATE = _sql_has("update openorc.owner_gates")
_GATE_POINTER_CLEAR = _sql_has("update openorc.tasks", "current_owner_gate_id")
_COMMIT_WRITE = _sql_has("update openorc.tasks", "terminalization_outcome = %s")
_CLOSE_INTENT_INSERT = _sql_has("insert into openorc.task_pull_request_close_intents")
_CLOSE_INTENT_UPDATE = _sql_has("update openorc.task_pull_request_close_intents")


def _task_values(
    *,
    status: str = "waiting_for_owner",
    state_token: Any = _STATE_TOKEN,
    current_gate_id: Any = None,
    archived: bool = False,
    queued: bool = False,
    fingerprint: Any = "a" * 64,
    cause: Any = None,
    current_plan_revision: Any = None,
    terminalization_outcome: Any = None,
    terminalization_origin: Any = None,
    terminalization_established_at: Any = None,
    cleanup_send_claimed_at: Any = None,
    cleanup_send_settled_at: Any = None,
) -> tuple[Any, ...]:
    """One full ``openorc.tasks`` row shaped like the durable model."""
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=503,
        status=status,
        archived_at=_OBSERVED if archived else None,
        canonical_feature_branch="openorc/task-42-implementation",
        state_token=state_token,
        current_plan_revision_id=current_plan_revision,
        current_owner_gate_id=current_gate_id,
        source_requirements_fingerprint=fingerprint,
        queued_at=_OBSERVED if queued else None,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        terminal_cause=cause,
        terminalization_outcome=terminalization_outcome,
        terminalization_origin=terminalization_origin,
        terminalization_established_at=terminalization_established_at,
        cleanup_send_claimed_at=cleanup_send_claimed_at,
        cleanup_send_settled_at=cleanup_send_settled_at,
    )


def _committed_cancelled_row(
    *,
    status: str = "waiting_for_owner",
    fingerprint: Any = "a" * 64,
    queued: bool = False,
    current_gate_id: Any = None,
    outcome: str = "cancelled",
    origin: str = "owner_cancelled",
    **overrides: Any,
) -> tuple[Any, ...]:
    """The commitment write's returned row: pre-terminal status, commitment set.

    The exact-Task terminalization commitment rotates only the state token
    and sets the commitment facts — the status, the queued-at admission
    obligation, and the current-gate pointer are untouched until the
    terminal finalizer's archival (issue #317).
    """
    return _task_values(
        status=status,
        state_token=uuid4(),
        queued=queued,
        fingerprint=fingerprint,
        current_gate_id=current_gate_id,
        terminalization_outcome=outcome,
        terminalization_origin=origin,
        terminalization_established_at=_OBSERVED,
        **overrides,
    )


def _pull_request(
    *,
    state: TaskPullRequestState = TaskPullRequestState.OPEN,
    merged_at: datetime | None = None,
    workspace_id: Any = _WORKSPACE_ID,
) -> TaskPullRequest:
    return TaskPullRequest(
        id=_PR_ID,
        workspace_id=workspace_id,
        task_id=_TASK_ID,
        repository_id=_REPOSITORY_ID,
        github_pr_id=_GITHUB_PR_ID,
        github_pr_number=_PR_NUMBER,
        head_ref="openorc/task-42-implementation",
        base_ref="main",
        head_sha=_HEAD_SHA,
        state=state,
        merged_at=merged_at,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _reconciled(*, pull_request: TaskPullRequest) -> Any:
    from openorc.services.task_pull_request_reconciliation import (
        TaskPullRequestReconciliation,
    )

    return TaskPullRequestReconciliation(
        pull_request=pull_request,
        updated=False,
        head_changed=False,
        base_changed=False,
        state_changed=False,
        previous_head_sha=None,
        previous_base_ref=None,
        previous_state=None,
    )


def _close_intent_row(
    *,
    status: str = "pending",
    outcome: dict[str, Any] | None = None,
) -> tuple[Any, ...]:
    return (
        uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        _PR_ID,
        _GITHUB_PR_ID,
        _PR_NUMBER,
        _OWNER_PROFILE_ID,
        status,
        outcome if outcome is not None else {},
        _OBSERVED,
        _OBSERVED,
    )


class _ReconcileStub:
    """The stubbed B7 reconciliation seam recording each invocation."""

    def __init__(self, *results: Any) -> None:
        self._results = list(results)
        self.calls: list[dict[str, Any]] = []

    def __call__(self, pool: Any, github: Any, *, workspace_id: Any, task_id: Any) -> Any:
        self.calls.append({"workspace_id": workspace_id, "task_id": task_id})
        result = self._results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class _CloseGithub:
    """The fake GitHub client recording the exact close routing arguments."""

    def __init__(self, *, close_results: tuple[Any, ...] = ()) -> None:
        self.repository_calls: list[dict[str, int]] = []
        self.close_calls: list[dict[str, Any]] = []
        self._close_results = list(close_results)

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> Any:
        self.repository_calls.append(
            {
                "github_installation_id": github_installation_id,
                "github_repository_id": github_repository_id,
            }
        )
        return GitHubRepositoryObservation(
            github_repository_id=github_repository_id,
            owner_login="octocat",
            name="hello-world",
            html_url="https://github.com/octocat/hello-world",
            is_private=False,
            default_branch="main",
        )

    def close_pull_request(self, **kwargs: Any) -> Any:
        self.close_calls.append(dict(kwargs))
        result = self._close_results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    *,
    reconcile: _ReconcileStub | None = None,
    completion: Any = None,
    pull_request: TaskPullRequest | None = None,
    interrupt_intents: list[Any] | None = None,
    executions: list[Any] | None = None,
    runtime_requests: list[Any] | None = None,
    loops: list[Any] | None = None,
    send_claims: list[Any] | None = None,
    bootstrap_evidence: Any = None,
    loop_iterations: list[Any] | None = None,
    review_iteration: Any = None,
    episode: Any = None,
    escalated_block: Any = None,
    block: Any = None,
    veto_gate: Any = None,
    current_blocks: list[Any] | None = None,
    resume_intents: list[Any] | None = None,
    resume_record: Any = None,
    resume_records: list[Any] | None = None,
    initialization_receipts: list[Any] | None = None,
    role_bindings: dict[str, Any] | None = None,
    latest_initialization_receipts: dict[str, Any] | None = None,
    turn_receipts: list[Any] | None = None,
    receipt_by_id: Any = None,
) -> None:
    if reconcile is not None:
        monkeypatch.setattr(task_cancellation, "reconcile_task_pull_request", reconcile)
    if completion is not None:
        monkeypatch.setattr(task_cancellation, "complete_confirmed_task_merge", completion)
    monkeypatch.setattr(
        task_cancellation,
        "get_task_pull_request_for_task",
        lambda pool, *, task_id: pull_request,
    )
    monkeypatch.setattr(
        intent_records,
        "list_task_interrupt_intents",
        lambda pool, *, task_id: list(interrupt_intents or []),
    )
    monkeypatch.setattr(
        intent_records,
        "list_open_task_resume_intents",
        lambda pool, *, task_id: list(resume_intents or []),
    )
    monkeypatch.setattr(
        intent_records,
        "get_task_resume_intent",
        lambda pool, *, task_resume_intent_id: resume_record,
    )
    monkeypatch.setattr(
        intent_records,
        "list_task_resume_intents",
        lambda pool, *, task_id: list(resume_records or []),
    )
    monkeypatch.setattr(
        execution_records,
        "list_task_executions",
        lambda pool, *, task_id: list(executions or []),
    )
    monkeypatch.setattr(
        runtime_request_records,
        "list_task_runtime_requests",
        lambda pool, *, task_id: list(runtime_requests or []),
    )
    monkeypatch.setattr(
        review_records,
        "list_task_review_loops",
        lambda pool, *, task_id, status: list(loops or []),
    )
    monkeypatch.setattr(
        send_claim_records,
        "list_task_runtime_send_claims",
        lambda pool, *, task_id: list(send_claims or []),
    )
    monkeypatch.setattr(
        task_records,
        "get_task_planning_bootstrap_evidence",
        lambda pool, *, task_id: bootstrap_evidence,
    )
    monkeypatch.setattr(
        task_cancellation,
        "list_outstanding_session_initialization_receipts",
        lambda pool, *, task_id: list(initialization_receipts or []),
    )
    monkeypatch.setattr(
        task_cancellation.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: (role_bindings or {}).get(role.value),
    )
    monkeypatch.setattr(
        task_cancellation,
        "get_latest_session_initialization_receipt",
        lambda pool, *, task_agent_session_id: (latest_initialization_receipts or {}).get(
            str(task_agent_session_id)
        ),
    )

    def _turn_receipts_for_attempt(
        pool: Any,
        *,
        workspace_id: Any,
        task_id: Any,
        original_attempt_kind: Any,
        original_attempt_id: Any,
    ) -> list[Any]:
        return [
            receipt
            for receipt in (turn_receipts or [])
            if receipt.original_attempt_kind == original_attempt_kind
            and receipt.original_attempt_id == original_attempt_id
        ]

    monkeypatch.setattr(
        task_cancellation,
        "list_task_detached_turn_receipts_for_original_attempt",
        _turn_receipts_for_attempt,
    )
    monkeypatch.setattr(
        task_cancellation,
        "get_task_detached_turn_receipt",
        lambda pool, *, receipt_id: receipt_by_id,
    )
    monkeypatch.setattr(
        review_records,
        "get_review_iteration",
        lambda pool, *, review_iteration_id: review_iteration,
    )
    monkeypatch.setattr(
        review_records,
        "list_review_loop_iterations",
        lambda pool, *, review_loop_id: list(loop_iterations or []),
    )
    monkeypatch.setattr(
        failure_records,
        "get_operational_failure_episode_by_original_attempt",
        lambda pool, *, original_attempt_kind, original_attempt_id: episode,
    )
    monkeypatch.setattr(
        block_records,
        "get_task_block",
        lambda pool, *, task_block_id: escalated_block,
    )
    monkeypatch.setattr(
        block_records,
        "list_current_task_blocks",
        lambda pool, *, task_id: list(current_blocks or []),
    )
    monkeypatch.setattr(
        task_subject_guards,
        "get_task_block",
        lambda pool, *, task_block_id: block,
    )
    if veto_gate is not None:
        # Only the veto's own current-gate read goes through the module
        # attribute; the guard and the resolution keep their scripted reads.
        monkeypatch.setattr(
            gate_records, "get_owner_gate", lambda pool, *, owner_gate_id: veto_gate
        )

    def _close(pool: Any, *, review_loop_id: Any) -> Any:
        for loop in loops or []:
            if loop.id == review_loop_id:
                return SimpleNamespace(
                    id=loop.id,
                    workspace_id=_WORKSPACE_ID,
                    task_id=_TASK_ID,
                    purpose=loop.purpose,
                    iteration_limit=loop.iteration_limit,
                    status="closed",
                    closed_at=_OBSERVED,
                    created_at=_OBSERVED,
                )
        return None

    monkeypatch.setattr(review_records, "close_review_loop", _close)


def _credential_stub(monkeypatch: pytest.MonkeyPatch, *, error: Exception | None = None) -> None:
    def _resolve(pool: Any, resolver: Any, github: Any, *, profile_id: Any, route: Any) -> Any:
        if error is not None:
            raise error
        return object()

    monkeypatch.setattr(task_cancellation, "resolve_owner_write_credential", _resolve)
    monkeypatch.setattr(
        task_cancellation, "resolve_owner_write_credential_after_rejection", _resolve
    )
    monkeypatch.setattr(
        task_cancellation,
        "resolve_system_repository_installation_route",
        lambda pool, *, workspace_id, repository_id: SimpleNamespace(
            github_installation_id=501,
            repository=SimpleNamespace(
                identity=SimpleNamespace(github_repository_id=_GITHUB_REPOSITORY_ID)
            ),
        ),
    )


class _AcceptedFinalization:
    """The wired finalization seam: accepted delivery, no in-process fallback.

    Every cancellation-flow test wires this stub so the post-commitment
    arrangement is accepted for delivery and the archive-only fallback never
    runs inside the test's scripted connection. The finalizer's own behavior
    matrix lives in tests/test_services_task_terminal_finalization.py.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def submit(self, *, workspace_id: Any, task_id: Any) -> Any:
        self.calls.append({"workspace_id": workspace_id, "task_id": task_id})
        return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY


def _cancel_call(
    pool: DatabasePool,
    github: Any,
    *,
    expected_state_token: Any = _STATE_TOKEN,
    finalization: Any = None,
) -> Any:
    return cancel_task(
        pool,
        cast(Any, github),
        cast(Any, object()),
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        expected_state_token=expected_state_token,
        terminal_finalization_submission=finalization
        if finalization is not None
        else _AcceptedFinalization(),
    )


# --- script helpers (in service call order) --------------------------------------


def _script_authorization(
    conn: ScriptedConnection,
    *,
    row: tuple[Any, ...],
) -> None:
    """The account/Owner/currentness head shared by every cancel phase."""
    conn.on_repeat(_ACCOUNT_BARRIER, _ACCOUNT_OPERATIONAL_ROW)
    conn.on_repeat(_WORKSPACE_READ, _ws_row())
    conn.on(_TASK_READ, row)  # the Workspace guard task read
    conn.on(_TASK_READ_LOCKED, row)  # get_task_for_update
    conn.on(_TASK_READ, row)  # require_current_task


def _script_gate_resolution(
    conn: ScriptedConnection,
    *,
    row: tuple[Any, ...],
    gate_id: Any = _GATE_ID,
) -> None:
    conn.on(  # require_current_owner_gate
        _GATE_READ, _gate_row(gate_id=gate_id, gate_type="merge_decision")
    )
    conn.on(  # the resolution gate read
        _GATE_READ, _gate_row(gate_id=gate_id, gate_type="merge_decision")
    )
    conn.on(_TASK_READ_LOCKED, row)  # the resolution Task row lock
    conn.on(
        _GATE_UPDATE,
        _gate_row(gate_id=gate_id, gate_type="merge_decision", status="cancelled"),
    )
    conn.on(
        _GATE_POINTER_CLEAR,
        _task_values(status="waiting_for_owner", state_token=uuid4(), current_gate_id=None),
    )


# --- no-PR cancel paths -----------------------------------------------------------


def test_cancel_archives_a_ready_to_plan_task_directly(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    # A never-started ready_to_plan Task (issue #233) carries NO baseline:
    # the cancellation must accept the null fingerprint, archive CANCELLED
    # without inventing one, and require no fresh issue reconciliation, no
    # runtime sessions, and no canonical PR (zero GitHub calls).
    _script_authorization(conn, row=_task_values(status="ready_to_plan", fingerprint=None))
    _script_authorization(conn, row=_task_values(status="ready_to_plan", fingerprint=None))
    conn.on(
        _COMMIT_WRITE,
        _committed_cancelled_row(status="ready_to_plan", fingerprint=None),
    )
    _wire(monkeypatch)

    github = _CloseGithub()
    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.task.source_requirements_fingerprint is None
    # The authorized outcome is not reported as committed until the
    # finalizer's archival commits; the decision Task stays current.
    assert outcome.task.archived_at is None
    assert outcome.owner_gate is None
    assert outcome.close_intent is None
    assert _event_types(conn) == []
    assert _count(conn, _GATE_READ) == 0
    assert _count(conn, _GATE_UPDATE) == 0
    assert github.repository_calls == []
    assert github.close_calls == []


def test_cancel_archives_a_queued_task_and_clears_its_admission_obligation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="queued", queued=True))
    _script_authorization(conn, row=_task_values(status="queued", queued=True))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(status="queued", queued=True))
    _wire(monkeypatch)

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    # A queued Task has started (issue #233): its frozen baseline is
    # immutable through the cancellation — never erased, never invented.
    assert outcome.task.source_requirements_fingerprint == "a" * 64
    commit_params = [
        params for sql, params in conn.executed if "terminalization_outcome = %s" in sql
    ]
    assert len(commit_params) == 1
    assert _event_types(conn) == []


def test_cancel_resolves_the_exact_current_pending_gate_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    waiting = _task_values(status="waiting_for_owner", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=waiting)
    _script_authorization(conn, row=waiting)
    _script_gate_resolution(conn, row=waiting)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _wire(monkeypatch)

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.owner_gate is not None
    gate_updates = [params for sql, params in conn.executed if "update openorc.owner_gates" in sql]
    assert gate_updates[0] is not None
    assert gate_updates[0][0] == "cancelled"
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_cancel_closes_every_open_review_loop_as_actually_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="ready_to_plan"))
    _script_authorization(conn, row=_task_values(status="ready_to_plan"))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    loops = [
        SimpleNamespace(
            id=_LOOP_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            purpose="planning",
            iteration_limit=2,
            status="open",
            closed_at=None,
            created_at=_OBSERVED,
        )
    ]
    _wire(monkeypatch, loops=loops)

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert len(outcome.closed_loops) == 1
    assert outcome.closed_loops[0].status == "closed"


def test_cancel_from_a_settled_blocked_task_applies_directly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _script_authorization(conn, row=_task_values(status="blocked"))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.SETTLED)],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert _event_types(conn) == []


# --- the canonical-PR lifecycle ordering (issue #228 §4) -------------------------


def _script_blocked_cancel_with_close_intent(
    conn: ScriptedConnection,
) -> None:
    """A settled BLOCKED Task with an open canonical PR: Phases A+B script."""
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_CLOSE_INTENT_INSERT, _close_intent_row())
    # Phase C's archived-Task read for the close-attempt routing.
    conn.on(_TASK_READ, _committed_cancelled_row())
    # The outcome recording's archival-boundary serialization (issue #608):
    # the still-current terminalized-but-unarchived Task under the row lock
    # before every close-intent outcome write.
    conn.on(_TASK_READ_LOCKED, _committed_cancelled_row())


def _wire_open_pr(monkeypatch: pytest.MonkeyPatch, reconcile: _ReconcileStub) -> None:
    _wire(
        monkeypatch,
        reconcile=reconcile,
        pull_request=_pull_request(),
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.SETTLED)],
    )
    _credential_stub(monkeypatch)


def test_a_confirmed_merge_at_the_point_of_decision_takes_the_completion_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _task_values(status="completed", archived=True, state_token=uuid4()))
    conn.on(_EVENT_INSERT, _event_returned_row("task_completed"))
    reconcile = _ReconcileStub(
        _reconciled(
            pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED)
        )
    )

    def _completion(pool: Any, *, workspace_id: Any, task_id: Any, **_forwarded: Any) -> Any:
        return SimpleNamespace(
            task=SimpleNamespace(status=TaskStatus.COMPLETED, archived_at=_OBSERVED),
            pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED),
        )

    _wire(
        monkeypatch,
        reconcile=reconcile,
        completion=_completion,
        pull_request=_pull_request(),
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.SETTLED)],
    )
    github = _CloseGithub()

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.COMPLETED
    # No Owner CANCELLED claim over an already-confirmed merge: no close
    # request, and the completion seam consumed the decision.
    assert github.close_calls == []
    # One pre-decision observation established the confirmed merge.
    assert len(reconcile.calls) == 1
    assert _event_types(conn) == []
    assert _count(conn, _CLOSE_INTENT_INSERT) == 0


def test_an_open_pr_is_closed_exactly_once_and_the_outcome_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=None)),
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub(
        close_results=(
            GitHubPullRequestCloseResult(
                outcome=GitHubPullRequestCloseOperation.CLOSED,
                pull_request=None,
            ),
        )
    )
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(status="close_requested", outcome={"confirmed": True}),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    # Exactly one close request under the recorded Profile, addressed to the
    # stable PR identity; the observed outcome confirmed closed-unmerged.
    assert len(github.close_calls) == 1
    assert github.close_calls[0]["pull_number"] == _PR_NUMBER
    assert github.close_calls[0]["owner_login"] == "octocat"
    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.CLOSE_REQUESTED
    assert len(reconcile.calls) == 3
    assert _count(conn, _CLOSE_INTENT_INSERT) == 1
    assert _count(conn, _CLOSE_INTENT_UPDATE) == 1


def test_a_pr_observed_merged_after_cancellation_preserves_the_archived_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(
            pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED)
        ),
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub()
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(status="no_action", outcome={"observed_state": "merged"}),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    # The post-cancellation merge observation never requests closure and
    # never rewrites the archived terminal outcome.
    assert github.close_calls == []
    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.NO_ACTION
    assert _count(conn, _COMMIT_WRITE) == 1


def test_an_already_closed_unmerged_pr_records_no_action_with_no_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub()

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    # No close obligation for an already closed-unmerged canonical PR.
    assert github.close_calls == []
    assert outcome.close_intent is None
    assert _count(conn, _CLOSE_INTENT_INSERT) == 0
    # One pre-decision observation established the closed-unmerged state.
    assert len(reconcile.calls) == 1


def test_a_read_failure_records_truthful_non_delivery_and_still_cancels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(AuthorizationError("access lost"), AuthorizationError("access lost"))
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub()
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(
            status="failed", outcome={"delivery": "not_sent", "stage": "observation"}
        ),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    # The authoritative read failed before any close request was sent: the
    # non-delivery is positively proven, so the truthful terminal outcome is
    # recorded before the archival (issue #608) — no outcome fact about the
    # PR itself is fabricated and no blind replay happens.
    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.FAILED
    assert github.close_calls == []
    assert _count(conn, _CLOSE_INTENT_INSERT) == 1
    assert _count(conn, _CLOSE_INTENT_UPDATE) == 1


# --- the one-shot closure attempt outcome classes ----------------------------------


def test_a_definitive_close_rejection_records_failed_without_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub(
        close_results=(
            GitHubPullRequestCloseResult(
                outcome=GitHubPullRequestCloseOperation.REJECTED, pull_request=None
            ),
        )
    )
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(status="failed", outcome={"close": "rejected"}),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.FAILED
    assert len(github.close_calls) == 1
    assert _count(conn, _CLOSE_INTENT_UPDATE) == 1


def test_an_uncertain_close_outcome_records_unknown_without_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub(close_results=(GitHubOutcomeUncertainError("lost"),))
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(status="unknown", outcome={"close": "uncertain"}),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.UNKNOWN
    assert len(github.close_calls) == 1


def test_a_known_success_without_durable_confirmation_records_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        AuthorizationError("reconciliation failed"),
    )
    _wire_open_pr(monkeypatch, reconcile)
    github = _CloseGithub(
        close_results=(
            GitHubPullRequestCloseResult(
                outcome=GitHubPullRequestCloseOperation.CLOSED, pull_request=None
            ),
        )
    )
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(status="unknown", outcome={"close": "unconfirmed"}),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.UNKNOWN
    # The close request is never repeated after the unconfirmed success.
    assert len(github.close_calls) == 1


def test_a_pre_delivery_credential_failure_records_truthful_non_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_blocked_cancel_with_close_intent(conn)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN)),
    )
    _wire(
        monkeypatch,
        reconcile=reconcile,
        pull_request=_pull_request(),
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.SETTLED)],
    )
    _credential_stub(monkeypatch, error=AuthorizationError("user authorization unavailable"))
    github = _CloseGithub()
    conn.on(
        _CLOSE_INTENT_UPDATE,
        _close_intent_row(
            status="failed", outcome={"delivery": "not_sent", "stage": "pre_delivery"}
        ),
    )

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    # The admitted close request never went out: the non-delivery is
    # positively proven, so the truthful terminal outcome is recorded before
    # the archival (issue #608) — no actionable pending obligation survives,
    # and the Owner manages a remaining open PR directly in GitHub.
    assert outcome.close_intent is not None
    assert outcome.close_intent.status is TaskPullRequestCloseIntentStatus.FAILED
    assert github.close_calls == []
    assert github.repository_calls == []
    assert _count(conn, _CLOSE_INTENT_UPDATE) == 1


def test_a_late_close_settlement_cannot_rewrite_archived_history(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Issue #608 serialization regression: the outcome recording is
    # serialized against the archival commit under the Task row lock. A
    # settlement branch that would land after the archival — a result that
    # returns after the Task archived — observes the committed archival
    # under the lock and applies nothing: the archived attempt's
    # close-intent record is retained history, and the archival-boundary
    # settlement owns any still-pending outcome.
    conn = ScriptedConnection()
    conn.on(_TASK_READ_LOCKED, _task_values(status="cancelled", archived=True))
    intent = TaskPullRequestCloseIntent(  # type: ignore[call-arg]
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_pull_request_id=_PR_ID,
        github_pr_id=_GITHUB_PR_ID,
        github_pr_number=_PR_NUMBER,
        requested_by_profile_id=_OWNER_PROFILE_ID,
        status=TaskPullRequestCloseIntentStatus.PENDING,
        outcome={},
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )

    recorded = task_cancellation._record_close_outcome(
        cast(DatabasePool, _pool(conn)),
        intent,
        status=TaskPullRequestCloseIntentStatus.CLOSE_REQUESTED,
        outcome={"confirmed": True},
    )

    assert recorded is intent
    assert not any(
        "update openorc.task_pull_request_close_intents" in sql for sql, _ in conn.executed
    )


# --- the accounted-runtime veto and inapplicable classifications -------------------


def test_a_concurrent_cancel_loser_never_sends_or_records_a_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Issue #608 one-shot authorization regression: the decision
    # transaction's terminalization commitment plus the unique per-Task
    # close-intent row is the durable authorization for the single close
    # delivery. A concurrent Cancel with the same valid state token loses
    # the Task row lock, finds the terminalization committed, and exits
    # through the typed stale refusal — with zero close requests and zero
    # close-intent writes — so two Cancels can never both send.
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN))
    )
    _wire_open_pr(monkeypatch, reconcile)
    _script_authorization(conn, row=blocked)
    # The winner's conditional terminalization write committed first: the
    # loser's guarded write rejects and the locked re-read proves it.
    conn.on(_COMMIT_WRITE, None)
    conn.on(_TASK_READ_LOCKED, _committed_cancelled_row())
    github = _CloseGithub()

    with pytest.raises(StaleOperationError, match="terminalization was committed"):
        _cancel_call(_pool(conn), github)

    assert github.close_calls == []
    assert github.repository_calls == []
    assert _count(conn, _CLOSE_INTENT_INSERT) == 0
    assert _count(conn, _CLOSE_INTENT_UPDATE) == 0


def test_an_unsettled_interruption_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(
        monkeypatch,
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.UNSETTLED)],
    )

    with pytest.raises(ConflictError, match="not settled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_failed_or_unknown_interruption_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    for status in (TaskInterruptIntentStatus.FAILED, TaskInterruptIntentStatus.UNKNOWN):
        conn = ScriptedConnection()
        _script_authorization(conn, row=_task_values(status="blocked"))
        _wire(monkeypatch, interrupt_intents=[SimpleNamespace(status=status)])

        with pytest.raises(ConflictError, match="not settled"):
            _cancel_call(_pool(conn), _CloseGithub())

        assert _count(conn, _COMMIT_WRITE) == 0


def test_an_open_execution_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="waiting_for_owner", current_gate_id=_GATE_ID)
    )
    _wire(
        monkeypatch,
        executions=[SimpleNamespace(status=ExecutionStatus.RUNNING)],
    )

    with pytest.raises(ConflictError, match="open execution"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_pending_runtime_request_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="waiting_for_owner", current_gate_id=_GATE_ID)
    )
    _wire(
        monkeypatch,
        runtime_requests=[SimpleNamespace(status=RuntimeRequestStatus.PENDING)],
    )

    with pytest.raises(ConflictError, match="pending runtime request"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


# --- F7-prep (issue #278): exceptional BLOCKED gates and the completed veto -------


def _exceptional_blocked_gate_row(
    *,
    gate_id: Any = _GATE_ID,
    gate_type: str = "block_resolution",
    status: str = "pending",
    task_block_id: Any = _BLOCK_ID,
) -> tuple[Any, ...]:
    row = list(
        _gate_row(gate_id=gate_id, gate_type=gate_type, head_sha=None, pr_id=None, status=status)
    )
    row[8] = task_block_id  # the gate's TaskBlock subject
    return tuple(row)


def _script_exceptional_gate_resolution(
    conn: ScriptedConnection,
    *,
    row: tuple[Any, ...],
    gate_type: str = "block_resolution",
) -> None:
    """The blocked-gate resolution sequence inside the decision transaction."""
    conn.on(  # require_current_owner_gate
        _GATE_READ,
        _exceptional_blocked_gate_row(gate_type=gate_type),
    )
    conn.on(  # the resolution gate read
        _GATE_READ,
        _exceptional_blocked_gate_row(gate_type=gate_type),
    )
    conn.on(_TASK_READ_LOCKED, row)  # the resolution Task row lock
    conn.on(
        _GATE_UPDATE,
        _exceptional_blocked_gate_row(gate_type=gate_type, status="cancelled"),
    )
    conn.on(
        _GATE_POINTER_CLEAR,
        _task_values(status="blocked", state_token=uuid4(), current_gate_id=None),
    )


def _ordinary_subject_gate_row(gate_type: str) -> tuple[Any, ...]:
    """One valid ordinary-subject gate row (no TaskBlock binding)."""
    row = list(_gate_row(gate_id=_GATE_ID, gate_type=gate_type, head_sha=None, pr_id=None))
    row[5] = _REVISION_ID  # the gate's PlanRevision subject
    return tuple(row)


def _unresolved_block(*, block_id: Any = _BLOCK_ID, resolved: bool = False) -> Any:
    return SimpleNamespace(
        id=block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="owner_action_required",
        resolved_at=_OBSERVED if resolved else None,
        context={},
    )


def _send_claim(
    kind: TaskRuntimeSendClaimKind,
    *,
    status: TaskRuntimeSendClaimStatus = TaskRuntimeSendClaimStatus.CLAIMED,
    review_iteration_id: Any | None = None,
) -> Any:
    return SimpleNamespace(
        id=uuid4(),
        kind=kind,
        status=status,
        review_iteration_id=review_iteration_id,
    )


def _review_iteration(
    *,
    iteration_id: Any = _ITERATION_ID,
    iteration_number: int = 1,
    outcome: Any = None,
    plan_revision_id: Any | None = _REVISION_ID,
    task_pull_request_id: Any | None = None,
    reviewed_head_sha: str | None = None,
) -> Any:
    return SimpleNamespace(
        id=iteration_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        review_loop_id=_LOOP_ID,
        iteration_number=iteration_number,
        plan_revision_id=plan_revision_id,
        task_pull_request_id=task_pull_request_id,
        reviewed_head_sha=reviewed_head_sha,
        outcome=outcome,
    )


def _escalation_episode(*, escalated_block_id: Any | None = _BLOCK_ID) -> Any:
    return SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=_ITERATION_ID,
        escalated_task_block_id=escalated_block_id,
    )


def _escalated_block(
    *,
    block_id: Any = _BLOCK_ID,
    effect_evidence: str = "pre_effect_not_applied",
) -> Any:
    return SimpleNamespace(
        id=block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        resolved_at=None,
        context={
            "failure_episode_id": str(_EPISODE_ID),
            "operation_family": "reviewer_review",
            "original_attempt_kind": "review_iteration",
            "original_attempt_id": str(_ITERATION_ID),
            "effect_evidence": effect_evidence,
        },
    )


def _planning_loop() -> Any:
    return SimpleNamespace(
        id=_LOOP_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PLANNING,
        iteration_limit=5,
        status="open",
        closed_at=None,
        created_at=_OBSERVED,
    )


def _pr_review_loop() -> Any:
    return SimpleNamespace(
        id=_LOOP_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=5,
        status="open",
        closed_at=None,
        created_at=_OBSERVED,
    )


def test_cancel_resolves_each_current_exceptional_blocked_gate_cancelled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for gate_type in ("block_resolution", "github_issue_change", "github_state_mismatch"):
        conn = ScriptedConnection()
        blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
        _script_authorization(conn, row=blocked)
        _script_authorization(conn, row=blocked)
        _script_exceptional_gate_resolution(conn, row=blocked, gate_type=gate_type)
        conn.on(_COMMIT_WRITE, _committed_cancelled_row())
        conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
        _wire(monkeypatch, block=_unresolved_block())

        outcome = _cancel_call(_pool(conn), _CloseGithub())

        assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
        assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
        assert outcome.owner_gate is not None
        gate_updates = [
            params for sql, params in conn.executed if "update openorc.owner_gates" in sql
        ]
        assert len(gate_updates) == 1
        assert gate_updates[0] is not None
        assert gate_updates[0][0] == "cancelled"
        assert _event_types(conn) == ["owner_gate_resolved"]


def test_a_wrong_kind_current_gate_on_a_blocked_task_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(
        _GATE_READ,
        _ordinary_subject_gate_row("implementation_authorization"),
    )
    _wire(monkeypatch)

    with pytest.raises(ConflictError, match="exceptional blocked-task gate"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_blocked_gate_bound_to_a_resolved_block_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_GATE_READ, _exceptional_blocked_gate_row())
    _wire(monkeypatch, block=_unresolved_block(resolved=True))

    with pytest.raises(StaleOperationError, match="block subject has already resolved"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_blocked_gate_bound_to_a_missing_block_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_GATE_READ, _exceptional_blocked_gate_row())
    _wire(monkeypatch)

    with pytest.raises(NotFoundError, match="block subject is not available"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_superseded_blocked_gate_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    # The currentness guard reads a pending gate that is no longer the
    # Task's current one: a superseded gate is never resolved as if the
    # Owner cancelled through it.
    conn.on(_GATE_READ, _exceptional_blocked_gate_row(gate_id=_OTHER_GATE_ID))
    _wire(monkeypatch, block=_unresolved_block())

    with pytest.raises(StaleOperationError, match="no longer the task's current gate"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_the_delegating_gate_composition_refuses_a_blocked_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The E5/E7 delegation seam stays WAITING_FOR_OWNER-only (issue #278).

    A blocked Task with a current exceptional gate is refused at the
    delegating entrypoint — rechecked under the Task lock — because that
    seam records no canonical-PR close obligation and performs no
    confirmed-merge preflight; the unified ``cancel_task`` command owns
    those safeguards and is the only blocked-cancellation admission path.
    """
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))
    _wire(monkeypatch, block=_unresolved_block())

    with pytest.raises(ConflictError, match="delegating gate-cancellation entrypoint"):
        cancel_task_composition(
            _pool(conn),
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            expected_state_token=_STATE_TOKEN,
            owner_gate_id=_GATE_ID,
        )

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_a_claimed_send_dispatch_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(
        monkeypatch,
        send_claims=[_send_claim(TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH)],
    )

    with pytest.raises(ConflictError, match="unsettled runtime send claim"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_claimed_planning_revise_dispatch_on_its_current_subject_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="blocked", current_plan_revision=_REVISION_ID)
    )
    _wire(
        monkeypatch,
        send_claims=[
            _send_claim(
                TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH,
                review_iteration_id=_ITERATION_ID,
            )
        ],
        review_iteration=iteration,
        loop_iterations=[iteration],
    )

    with pytest.raises(ConflictError, match="unsettled runtime send claim"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_superseded_planning_revise_claim_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration(iteration_id=_ITERATION_ID, iteration_number=1)
    later = _review_iteration(iteration_id=_LATER_ITERATION_ID, iteration_number=2)
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_plan_revision=_REVISION_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        send_claims=[
            _send_claim(
                TaskRuntimeSendClaimKind.PLANNING_REVISE_DISPATCH,
                review_iteration_id=_ITERATION_ID,
            )
        ],
        review_iteration=iteration,
        loop_iterations=[iteration, later],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


def test_a_claimed_pr_compose_dispatch_without_a_canonical_pr_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(
        monkeypatch,
        send_claims=[_send_claim(TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH)],
    )

    with pytest.raises(ConflictError, match="unsettled runtime send claim"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_claimed_pr_compose_dispatch_with_a_canonical_pr_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        send_claims=[_send_claim(TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH)],
        pull_request=_pull_request(),
        reconcile=_ReconcileStub(
            _reconciled(pull_request=_pull_request(state=TaskPullRequestState.CLOSED))
        ),
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.close_intent is None
    assert _event_types(conn) == []


def test_terminal_send_claims_permits_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        send_claims=[
            _send_claim(
                TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
                status=TaskRuntimeSendClaimStatus.SETTLED,
            ),
            _send_claim(
                TaskRuntimeSendClaimKind.PR_COMPOSE_DISPATCH,
                status=TaskRuntimeSendClaimStatus.KNOWN_NON_DELIVERY,
            ),
            _send_claim(
                TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
                status=TaskRuntimeSendClaimStatus.KNOWN_FAILED,
            ),
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


def test_an_unsettled_planning_bootstrap_vetoes_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(monkeypatch, bootstrap_evidence=SimpleNamespace(stage=None, claim_token=uuid4()))

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_published_plan_revision_resolves_the_bootstrap_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_plan_revision=_REVISION_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(monkeypatch, bootstrap_evidence=SimpleNamespace(stage=None, claim_token=uuid4()))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


# --- the stranded-initialization accounting refinement (issue #496) ------------------

_STRANDED_PRODUCER_SESSION_ID = uuid4()
_STRANDED_REVIEWER_SESSION_ID = uuid4()


def _bootstrap_escalation_episode(
    claim_token: UUID,
    *,
    escalated_block_id: Any | None = _BLOCK_ID,
    family: PendingTaskRuntimeInteractionOperation = (
        PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE
    ),
) -> Any:
    return SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=family,
        original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
        original_attempt_id=claim_token,
        escalated_task_block_id=escalated_block_id,
    )


def _bootstrap_escalated_block(
    claim_token: UUID,
    *,
    effect_evidence: str = "known_failed",
    block_id: Any = _BLOCK_ID,
    context_family: str = "planning_bootstrap_prepare",
) -> Any:
    return SimpleNamespace(
        id=block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        resolved_at=None,
        context={
            "failure_episode_id": str(_EPISODE_ID),
            "operation_family": context_family,
            "original_attempt_kind": "planning_bootstrap_claim",
            "original_attempt_id": str(claim_token),
            "effect_evidence": effect_evidence,
        },
    )


def _connecting_role_binding() -> Any:
    return SimpleNamespace(
        id=_STRANDED_PRODUCER_SESSION_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )


def _terminal_initialization_receipt(
    *, status: str = "settled", session_id: UUID | None = None
) -> Any:
    return SimpleNamespace(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=(
            session_id if session_id is not None else _STRANDED_PRODUCER_SESSION_ID
        ),
        status=status,
    )


def _stranded_cancel_wiring(
    monkeypatch: pytest.MonkeyPatch,
    claim_token: UUID,
    *,
    producer_receipt: Any,
    reviewer_receipt: Any,
    current_blocks: list[Any] | None,
    veto_gate: Any,
    episode: Any | None = None,
    escalated_block: Any | None = None,
    initialization_receipts: list[Any] | None = None,
) -> None:
    """Wire the full positive stranded-initialization accounting shape."""
    producer_binding = _connecting_role_binding()
    reviewer_binding = SimpleNamespace(
        id=_STRANDED_REVIEWER_SESSION_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(stage=None, claim_token=claim_token),
        episode=episode if episode is not None else _bootstrap_escalation_episode(claim_token),
        escalated_block=(
            escalated_block
            if escalated_block is not None
            else _bootstrap_escalated_block(claim_token)
        ),
        current_blocks=current_blocks,
        veto_gate=veto_gate,
        block=_unresolved_block(),
        initialization_receipts=initialization_receipts,
        role_bindings={"producer": producer_binding, "reviewer": reviewer_binding},
        latest_initialization_receipts={
            str(producer_binding.id): producer_receipt,
            str(reviewer_binding.id): reviewer_receipt,
        },
    )


def test_an_accounted_stranded_initialization_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #496: a blocked Task whose stranded initialization effects are
    all positively accounted — both roles' initialization receipts terminal,
    the bootstrap-claim failure episode terminally escalated to the exact
    current blocking composition with coherent identity evidence — resolves
    through the existing Owner Cancel path."""
    claim_token = uuid4()
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED


def test_an_outstanding_initialization_receipt_still_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
        initialization_receipts=[object()],
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_role_without_a_terminal_initialization_receipt_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both roles' effects must be positively terminal: a missing binding or
    a latest initialization receipt that is missing, claimed, or admitted is
    unaccounted runtime work (fail closed), never silently absorbed."""
    claim_token = uuid4()
    veto_gate = SimpleNamespace(
        id=_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        status=OwnerGateStatus.PENDING,
        task_block_id=_BLOCK_ID,
    )
    for broken_receipt in (
        None,
        _terminal_initialization_receipt(status="claimed"),
        _terminal_initialization_receipt(status="admitted"),
    ):
        conn = ScriptedConnection()
        _script_authorization(conn, row=_task_values(status="blocked"))
        _stranded_cancel_wiring(
            monkeypatch,
            claim_token,
            producer_receipt=_terminal_initialization_receipt(),
            reviewer_receipt=broken_receipt,
            current_blocks=[_unresolved_block()],
            veto_gate=veto_gate,
        )

        with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
            _cancel_call(_pool(conn), _CloseGithub())

        assert _count(conn, _COMMIT_WRITE) == 0

    # A missing Reviewer binding is equally unaccounted.
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=veto_gate,
    )
    monkeypatch.setattr(
        task_cancellation.session_records,
        "get_task_agent_session",
        lambda pool, *, task_id, role: _connecting_role_binding() if role == "producer" else None,
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_dispatched_bootstrap_stage_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The pristine stage is part of the initialization-accounting shape: a
    bootstrap whose PREPARE control was durably dispatched (or any later
    stage) carries a different outstanding effect this exemption never
    covers, whatever the receipts' terminality."""
    from openorc.domain.tasks import TaskPlanningBootstrapStage

    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
    )
    monkeypatch.setattr(
        task_records,
        "get_task_planning_bootstrap_evidence",
        lambda pool, *, task_id: SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
        ),
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_an_unescalated_bootstrap_failure_episode_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
        episode=None,
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_an_escalated_block_outside_the_current_blocking_composition_keeps_the_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The accounting reads the Task's exact current blocking composition: an
    episode escalated to a block that is no longer the Task's sole current
    unresolved block — or whose bound gate is not the Task's current pending
    exceptional gate — never accounts the stranded initialization."""
    claim_token = uuid4()
    veto_gate = SimpleNamespace(
        id=_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        status=OwnerGateStatus.PENDING,
        task_block_id=_BLOCK_ID,
    )
    for broken_blocks in ([], [_unresolved_block(block_id=_OTHER_BLOCK_ID)]):
        conn = ScriptedConnection()
        _script_authorization(conn, row=_task_values(status="blocked"))
        _stranded_cancel_wiring(
            monkeypatch,
            claim_token,
            producer_receipt=_terminal_initialization_receipt(),
            reviewer_receipt=_terminal_initialization_receipt(),
            current_blocks=broken_blocks,
            veto_gate=veto_gate,
        )

        with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
            _cancel_call(_pool(conn), _CloseGithub())

        assert _count(conn, _COMMIT_WRITE) == 0

    # The current gate is bound to a different block than the escalation's.
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_OTHER_BLOCK_ID,
        ),
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_mismatched_escalation_context_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The accounting reads the escalated block's own context: an episode
    rooted at a different claim (or carrying incoherent evidence) never
    accounts this bootstrap's initialization."""
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
        escalated_block=_bootstrap_escalated_block(uuid4()),
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_non_failed_escalation_evidence_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _stranded_cancel_wiring(
        monkeypatch,
        claim_token,
        producer_receipt=_terminal_initialization_receipt(),
        reviewer_receipt=_terminal_initialization_receipt(),
        current_blocks=[_unresolved_block()],
        veto_gate=SimpleNamespace(
            id=_GATE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            status=OwnerGateStatus.PENDING,
            task_block_id=_BLOCK_ID,
        ),
        escalated_block=_bootstrap_escalated_block(
            claim_token, effect_evidence="pre_effect_not_applied"
        ),
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_an_unfinalized_review_iteration_on_the_current_subject_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="blocked", current_plan_revision=_REVISION_ID)
    )
    _wire(monkeypatch, loops=[_planning_loop()], loop_iterations=[iteration])

    with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_an_escalated_post_send_uncertain_review_failure_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="blocked", current_plan_revision=_REVISION_ID)
    )
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(),
        escalated_block=_escalated_block(effect_evidence="effect_unclassified"),
    )

    with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_an_escalated_known_failed_review_failure_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    conn = ScriptedConnection()
    _script_authorization(
        conn, row=_task_values(status="blocked", current_plan_revision=_REVISION_ID)
    )
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(),
        escalated_block=_escalated_block(effect_evidence="known_failed"),
    )

    with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_an_escalated_review_failure_on_a_different_block_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    conn = ScriptedConnection()
    _script_authorization(
        conn,
        row=_task_values(
            status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
        ),
    )
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(escalated_block_id=_OTHER_BLOCK_ID),
        escalated_block=_escalated_block(
            block_id=_OTHER_BLOCK_ID, effect_evidence="pre_effect_not_applied"
        ),
        veto_gate=SimpleNamespace(
            id=_GATE_ID, workspace_id=_WORKSPACE_ID, task_id=_TASK_ID, task_block_id=_BLOCK_ID
        ),
    )

    with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_pr_review_iteration_on_the_current_head_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration(
        plan_revision_id=None, task_pull_request_id=_PR_ID, reviewed_head_sha=_HEAD_SHA
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(
        monkeypatch,
        loops=[_pr_review_loop()],
        loop_iterations=[iteration],
        pull_request=_pull_request(),
    )

    with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_positively_proven_pre_send_review_failure_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    iteration = _review_iteration()
    blocked = _task_values(
        status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(),
        escalated_block=_escalated_block(effect_evidence="pre_effect_not_applied"),
        veto_gate=SimpleNamespace(
            id=_GATE_ID, workspace_id=_WORKSPACE_ID, task_id=_TASK_ID, task_block_id=_BLOCK_ID
        ),
        block=_unresolved_block(),
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.owner_gate is not None
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_a_finalized_newer_iteration_supersedes_the_unfinalized_attempt_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unfinalized = _review_iteration(iteration_id=_ITERATION_ID, iteration_number=1)
    finalized_newer = _review_iteration(
        iteration_id=_LATER_ITERATION_ID, iteration_number=2, outcome="accepted"
    )
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_plan_revision=_REVISION_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[unfinalized, finalized_newer],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


def test_a_finalized_review_iteration_permits_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_plan_revision=_REVISION_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[_review_iteration(outcome="accepted")],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


def test_a_review_iteration_on_a_moved_on_subject_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_plan_revision=_REVISION_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[_review_iteration(plan_revision_id=_LATER_REVISION_ID)],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == []


def test_cancel_is_inapplicable_during_autonomous_progression(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for status in ("planning", "implementing", "reviewing"):
        conn = ScriptedConnection()
        _script_authorization(conn, row=_task_values(status=status))
        _wire(monkeypatch)

        with pytest.raises(ConflictError, match="autonomous progression"):
            _cancel_call(_pool(conn), _CloseGithub())

        assert _count(conn, _COMMIT_WRITE) == 0
        assert _event_types(conn) == []


def test_cancel_of_an_archived_task_is_stale(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="cancelled", archived=True))
    _wire(monkeypatch)

    with pytest.raises(StaleOperationError):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0


def test_a_stale_token_cancels_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="ready_to_plan", state_token=uuid4()))
    _wire(monkeypatch)

    with pytest.raises(StaleOperationError):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_merge_confirmed_under_the_final_lock_routes_to_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B7 reconciliation persists a confirmed merge between the pre-decision
    observation and the final Task lock (no Task token rotation): the
    composition's locked PR re-read observes it, the read-only decision
    transaction rolls back, and E10a's completion path applies."""
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked")
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    reconcile = _ReconcileStub(
        _reconciled(pull_request=_pull_request(state=TaskPullRequestState.OPEN))
    )
    pr_sequence = [
        _pull_request(state=TaskPullRequestState.OPEN),
        _pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED),
    ]
    pr_reads: list[int] = []

    def _pr_read(pool: Any, *, task_id: Any) -> Any:
        pr_reads.append(task_id)
        return pr_sequence[min(len(pr_reads), len(pr_sequence)) - 1]

    completion_calls: list[tuple[Any, Any]] = []

    def _completion(pool: Any, *, workspace_id: Any, task_id: Any, **_forwarded: Any) -> Any:
        completion_calls.append((workspace_id, task_id))
        return SimpleNamespace(
            task=SimpleNamespace(status=TaskStatus.COMPLETED, archived_at=_OBSERVED),
            pull_request=_pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED),
        )

    _wire(monkeypatch, reconcile=reconcile)
    monkeypatch.setattr(task_cancellation, "get_task_pull_request_for_task", _pr_read)
    monkeypatch.setattr(task_cancellation, "complete_confirmed_task_merge", _completion)
    github = _CloseGithub()

    outcome = _cancel_call(_pool(conn), github)

    assert outcome.kind is TaskCancellationOutcomeKind.COMPLETED
    assert len(completion_calls) == 1
    # No Owner CANCELLED claim, no close obligation, no archival.
    assert github.close_calls == []
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _count(conn, _CLOSE_INTENT_INSERT) == 0
    assert _event_types(conn) == []


def test_the_complete_implementing_abort_settlement_path_cancels_with_terminal_accounting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The full Owner path after the settlement correction (issue #298) and
    the Cancel-after-Abort remediation (issue #299): IMPLEMENTING → Abort
    dispatch → positive settlement records the settled Interrupt intent
    alone → the same Owner Cancel action applies, finalizing the exact
    affected Execution terminal CANCELLED inside the one decision
    transaction, atomically with the exact gate resolution and the
    archival, with no SDK Interrupt ever sent."""
    from openorc.services.task_abort import (
        TaskAbortOutcomeKind as _AbortOutcomeKind,
    )
    from openorc.services.task_abort import (
        TaskInterruptSettlement as _TaskInterruptSettlement,
    )
    from tests.test_services_task_abort import (
        _INTENT_INSERT as _ABORT_INTENT_INSERT,
    )
    from tests.test_services_task_abort import (
        _INTENT_UPDATE as _ABORT_INTENT_UPDATE,
    )
    from tests.test_services_task_abort import (
        _INTENTS_LIST as _ABORT_INTENTS_LIST,
    )
    from tests.test_services_task_abort import (
        _SESSION_ID as _ABORT_SESSION_ID,
    )
    from tests.test_services_task_abort import (
        _dispatch_call as _abort_dispatch_call,
    )
    from tests.test_services_task_abort import (
        _FakeClineAdapter,
    )
    from tests.test_services_task_abort import (
        _intent_row as _abort_intent_row,
    )
    from tests.test_services_task_abort import (
        _ready_session_row as _abort_ready_session_row,
    )
    from tests.test_services_task_abort import (
        _script_block_composition as _abort_script_block_composition,
    )
    from tests.test_services_task_abort import (
        _script_dispatch_head as _abort_script_dispatch_head,
    )
    from tests.test_services_task_abort import (
        _script_settlement_head as _abort_script_settlement_head,
    )
    from tests.test_services_task_abort import (
        _settlement_call as _abort_settlement_call,
    )

    execution = SimpleNamespace(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        producer_session_id=_ABORT_SESSION_ID,
        execution_number=1,
        status=ExecutionStatus.RUNNING,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        implementation_result=None,
        review_iteration_id=None,
    )
    transitions: list[tuple[Any, Any, Any]] = []

    def _list_executions(pool: Any, *, task_id: Any) -> list[Any]:
        return [execution]

    def _update_execution(
        pool: Any, *, execution_id: Any, expected_status: Any, next_status: Any
    ) -> Any:
        transitions.append((execution_id, expected_status, next_status))
        if execution.id == execution_id and execution.status is expected_status:
            execution.status = next_status
            return execution
        return None

    monkeypatch.setattr(execution_records, "list_task_executions", _list_executions)
    monkeypatch.setattr(execution_records, "update_execution_status", _update_execution)

    conn = ScriptedConnection()
    # --- Phase 1: the Abort dispatch over the IMPLEMENTING Task ---
    _abort_script_dispatch_head(conn, status="implementing", session=_abort_ready_session_row())
    conn.on(_ABORT_INTENTS_LIST, [])
    _abort_script_block_composition(conn, status="implementing")
    conn.on(_ABORT_INTENT_INSERT, _abort_intent_row())
    conn.on(_ABORT_INTENT_UPDATE, _abort_intent_row(outcome={"dispatch": "acknowledged"}))
    adapter = _FakeClineAdapter()

    abort_outcome = _abort_dispatch_call(_pool(conn), adapter)

    assert abort_outcome.kind is _AbortOutcomeKind.INTERRUPTED
    assert adapter.abort_calls != []

    # --- Phase 2: the Owner re-issues Abort with positive D6b evidence ---
    _abort_script_settlement_head(conn, intents=[_abort_intent_row()])
    conn.on(
        _ABORT_INTENT_UPDATE,
        _abort_intent_row(status="settled", outcome={"settlement": "confirmed"}),
    )

    settlement_outcome = _abort_settlement_call(
        _pool(conn),
        adapter,
        settlement=_TaskInterruptSettlement(
            runtime_work_settled=True, operation_accounted_for=True
        ),
    )

    assert settlement_outcome.kind is _AbortOutcomeKind.SETTLED
    # Settlement records the Interrupt intent alone (issue #298): no
    # Execution finalization, the attempt stays truthfully open.
    assert transitions == []
    assert execution.status is ExecutionStatus.RUNNING

    # --- Phase 3: the same Owner Cancel action now applies (issue #299) ---
    current_block = _unresolved_block()
    settled_intent = SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=_ABORT_SESSION_ID,
        task_block_id=_BLOCK_ID,
    )
    _wire(
        monkeypatch,
        interrupt_intents=[settled_intent],
        executions=[execution],
        current_blocks=[current_block],
        block=current_block,
    )
    conn2 = ScriptedConnection()
    blocked = _task_values(status="blocked", state_token=_CANCELLED_TOKEN, current_gate_id=_GATE_ID)
    _script_authorization(conn2, row=blocked)
    _script_authorization(conn2, row=blocked)
    _script_exceptional_gate_resolution(conn2, row=blocked, gate_type="owner_abort")
    conn2.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn2.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    conn2.on(_EVENT_INSERT, _event_returned_row("execution_cancelled"))

    outcome = cancel_task(
        _pool(conn2),
        cast(Any, _CloseGithub()),
        cast(Any, object()),
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        expected_state_token=_CANCELLED_TOKEN,
        terminal_finalization_submission=_AcceptedFinalization(),
    )

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.owner_gate is not None
    # The exact affected Execution is finalized terminal CANCELLED in the
    # same decision transaction: exactly one guarded transition, no other
    # status ever touched, and the three audit facts commit together.
    assert transitions == [(execution.id, ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED)]
    assert execution.status is ExecutionStatus.CANCELLED
    assert _event_types(conn2) == ["owner_gate_resolved", "execution_cancelled"]


def _settled_episode_intent(*, session_id: Any, block_id: Any | None = _BLOCK_ID) -> Any:
    """One positively settled Interrupt intent with its episode linkage."""
    return SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=session_id,
        task_block_id=block_id,
    )


def _open_producer_execution(*, session_id: Any) -> Any:
    """One open RUNNING Execution anchored in the named Producer session."""
    return SimpleNamespace(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        producer_session_id=session_id,
        execution_number=1,
        status=ExecutionStatus.RUNNING,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        implementation_result=None,
        review_iteration_id=None,
    )


def test_a_historical_settlement_cannot_authorize_cancelling_later_work(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settled Interrupt intent from an earlier blocking episode — a
    different TaskBlock linkage than the Task's current unresolved block —
    is historical evidence: an open Execution in the same reused session
    binding still vetoes Cancel (issue #299)."""
    current_block = _unresolved_block()
    reused_session_id = uuid4()
    historical_intent = _settled_episode_intent(
        session_id=reused_session_id, block_id=_OTHER_BLOCK_ID
    )
    _wire(
        monkeypatch,
        interrupt_intents=[historical_intent],
        executions=[_open_producer_execution(session_id=reused_session_id)],
        current_blocks=[current_block],
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))

    with pytest.raises(ConflictError, match="open execution"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_legacy_unlinked_settled_intent_cannot_authorize_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A settled Interrupt intent predating the episode linkage (NULL
    ``task_block_id``) is never current-episode evidence: the open
    Execution keeps vetoing (issue #299)."""
    current_block = _unresolved_block()
    reused_session_id = uuid4()
    legacy_intent = _settled_episode_intent(session_id=reused_session_id, block_id=None)
    _wire(
        monkeypatch,
        interrupt_intents=[legacy_intent],
        executions=[_open_producer_execution(session_id=reused_session_id)],
        current_blocks=[current_block],
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))

    with pytest.raises(ConflictError, match="open execution"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_settled_interruption_of_another_session_cannot_cover_an_open_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coverage is exact-session: a settled intent bound to the current
    blocking episode but for a different session binding never covers an
    Execution anchored in another session (issue #299)."""
    current_block = _unresolved_block()
    other_session_intent = _settled_episode_intent(session_id=uuid4())
    _wire(
        monkeypatch,
        interrupt_intents=[other_session_intent],
        executions=[_open_producer_execution(session_id=uuid4())],
        current_blocks=[current_block],
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))
    _script_authorization(conn, row=_task_values(status="blocked", current_gate_id=_GATE_ID))

    with pytest.raises(ConflictError, match="open execution"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_settled_cost_limit_interruption_follows_the_same_cancel_accounting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cause-independent rule: a COST_LIMIT-triggered settled
    interruption follows the same Owner Cancel accounting — identical
    episode-identity exemption, identical terminal CANCELLED finalization,
    identical gate resolution and audit events — with no branching by
    cause (issue #299)."""
    current_block = _unresolved_block()
    session_id = uuid4()
    execution = _open_producer_execution(session_id=session_id)
    transitions: list[tuple[Any, Any, Any]] = []

    def _update_execution(
        pool: Any, *, execution_id: Any, expected_status: Any, next_status: Any
    ) -> Any:
        transitions.append((execution_id, expected_status, next_status))
        return SimpleNamespace(id=execution_id, status=next_status)

    monkeypatch.setattr(execution_records, "update_execution_status", _update_execution)
    _wire(
        monkeypatch,
        interrupt_intents=[_settled_episode_intent(session_id=session_id)],
        executions=[execution],
        current_blocks=[current_block],
        block=current_block,
    )
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="cost_limit")
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    conn.on(_EVENT_INSERT, _event_returned_row("execution_cancelled"))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.owner_gate is not None
    assert transitions == [(execution.id, ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED)]
    assert _event_types(conn) == ["owner_gate_resolved", "execution_cancelled"]


def test_an_unexpected_interruption_block_accounts_the_retained_execution_for_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #537 lineage origin (issue #537): the current block's own
    unexpected-turn-interruption evidence — its settled ``interrupted_turn``
    receipt naming exactly the retained Execution's identity and session —
    positively accounts the interrupted work without any Owner Interrupt
    intent, and the one-shot Cancel decision finalizes the retained attempt."""
    session_id = uuid4()
    execution = _open_producer_execution(session_id=session_id)
    receipt_id = uuid4()
    interruption_block = SimpleNamespace(
        id=_BLOCK_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="runtime_failure",
        resolved_at=None,
        context={
            "control": "unexpected_turn_interruption",
            "target_roles": ["producer"],
            "task_agent_session_ids": [str(session_id)],
            "operation_family": "implementation_execution",
            "original_attempt_kind": "execution",
            "original_attempt_id": str(execution.id),
            "expected_formal_family": "implementation_result",
            "interrupted_turn_receipt_id": str(receipt_id),
        },
    )
    receipt = _turn_receipt(
        operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        original_attempt_kind=OriginalAttemptKind.EXECUTION,
        original_attempt_id=execution.id,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        session_id=session_id,
    )
    receipt.id = receipt_id
    transitions: list[tuple[Any, Any, Any]] = []

    def _update_execution(
        pool: Any, *, execution_id: Any, expected_status: Any, next_status: Any
    ) -> Any:
        transitions.append((execution_id, expected_status, next_status))
        return SimpleNamespace(id=execution_id, status=next_status)

    monkeypatch.setattr(execution_records, "update_execution_status", _update_execution)
    _wire(
        monkeypatch,
        interrupt_intents=[],
        executions=[execution],
        current_blocks=[interruption_block],
        block=interruption_block,
        veto_gate=_bound_veto_gate(),
        receipt_by_id=receipt,
    )
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="block_resolution")
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    conn.on(_EVENT_INSERT, _event_returned_row("execution_cancelled"))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert transitions == [(execution.id, ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED)]
    assert _event_types(conn) == ["owner_gate_resolved", "execution_cancelled"]


def test_a_failed_resume_from_an_interruption_origin_accounts_its_subject_for_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A Resume authorized at a #537 BLOCK_RESOLUTION gate whose continued
    turn definitively failed — the record's terminal ``failed`` outcome with
    its Level 2 escalation — accounts the original claimed dispatch through
    the Resume lineage even though the record's OWN authorization episode
    was an unexpected interruption with no Owner Interrupt intent (issue
    #537); the one-shot Cancel decision applies."""
    claim = _send_claim(TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH)
    session_id = uuid4()
    record_id = uuid4()
    original_block_id = uuid4()
    escalated_block_id = uuid4()
    record = SimpleNamespace(
        id=record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=session_id,
        task_block_id=original_block_id,
        status=TaskResumeIntentStatus.FAILED,
        routing={
            "control": "owner_resume",
            "operation": "initial_plan_dispatch",
            "expected_response_family": "plan_result",
            "subject_kind": "runtime_send_claim",
            "subject_id": str(claim.id),
            "restored_status": "planning",
            "authorized_state_token": str(_STATE_TOKEN),
        },
    )
    episode = SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=PendingTaskRuntimeInteractionOperation.SESSION_RESUME,
        original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
        original_attempt_id=record_id,
        escalated_task_block_id=escalated_block_id,
    )
    escalated_block = SimpleNamespace(
        id=escalated_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="runtime_failure",
        resolved_at=None,
        context={
            "failure_episode_id": str(_EPISODE_ID),
            "effect_evidence": "known_failed",
            "original_attempt_id": str(record_id),
        },
    )
    interruption_block = SimpleNamespace(
        id=original_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="runtime_failure",
        resolved_at=None,
        context={
            "control": "unexpected_turn_interruption",
            "target_roles": ["producer"],
            "task_agent_session_ids": [str(session_id)],
            "operation_family": "initial_plan_dispatch",
            "original_attempt_kind": "runtime_send_claim",
            "original_attempt_id": str(claim.id),
            "expected_formal_family": "plan_result",
            "interrupted_turn_receipt_id": str(uuid4()),
        },
    )
    interruption_receipt = _turn_receipt(
        operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        original_attempt_id=claim.id,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        session_id=session_id,
        expected_formal_family="plan_result",
    )

    def _get_block(pool: Any, *, task_block_id: Any) -> Any:
        if task_block_id == escalated_block_id:
            return escalated_block
        if task_block_id == original_block_id:
            return interruption_block
        return None

    _wire(
        monkeypatch,
        send_claims=[claim],
        interrupt_intents=[],
        resume_records=[record],
        episode=episode,
        current_blocks=[escalated_block],
        block=escalated_block,
        veto_gate=_bound_veto_gate(),
        receipt_by_id=interruption_receipt,
    )
    monkeypatch.setattr(block_records, "get_task_block", _get_block)
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="block_resolution")
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_a_concurrently_finalized_accounted_execution_is_a_truthful_no_op(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected conditional finalize is never assumed to be concurrent
    finalization: the row is re-read and only a positively terminal status
    makes the transition a truthful no-op — no event, no manufactured
    outcome, and the cancellation still applies (issue #299)."""
    current_block = _unresolved_block()
    session_id = uuid4()
    execution = _open_producer_execution(session_id=session_id)
    terminal = SimpleNamespace(
        id=execution.id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        producer_session_id=session_id,
        execution_number=1,
        status=ExecutionStatus.CANCELLED,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        implementation_result=None,
        review_iteration_id=None,
    )
    monkeypatch.setattr(
        execution_records,
        "update_execution_status",
        lambda pool, *, execution_id, expected_status, next_status: None,
    )
    monkeypatch.setattr(
        execution_records,
        "get_execution",
        lambda pool, *, execution_id: terminal,
    )
    _wire(
        monkeypatch,
        interrupt_intents=[_settled_episode_intent(session_id=session_id)],
        executions=[execution],
        current_blocks=[current_block],
        block=current_block,
    )
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="owner_abort")
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    # The genuinely finalized historical Execution records no second
    # cancellation event.
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_unresolved_accounted_execution_rejection_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A rejected conditional finalize whose re-read shows the Execution
    still open is never overridden: the decision transaction fails closed
    and rolls back with nothing archived, nothing resolved, and no close
    obligation (issue #299)."""
    current_block = _unresolved_block()
    session_id = uuid4()
    execution = _open_producer_execution(session_id=session_id)
    monkeypatch.setattr(
        execution_records,
        "update_execution_status",
        lambda pool, *, execution_id, expected_status, next_status: None,
    )
    monkeypatch.setattr(
        execution_records,
        "get_execution",
        lambda pool, *, execution_id: execution,
    )
    _wire(
        monkeypatch,
        interrupt_intents=[_settled_episode_intent(session_id=session_id)],
        executions=[execution],
        current_blocks=[current_block],
        block=current_block,
    )
    conn = ScriptedConnection()
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="owner_abort")
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))

    with pytest.raises(ConflictError, match="could not be applied"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    # The decision transaction rolls back everything it executed — the fake
    # connection records the statements, the durable graph never commits
    # them: no execution event, no terminal archival event, no close intent.
    assert _event_types(conn) == ["owner_gate_resolved"]


# --- E10c: the trusted GitHub-observation cancellation (issue #229) ---------------


def _closure_call(pool: DatabasePool) -> Any:
    return cancel_task_for_confirmed_pr_closure(
        pool,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        terminal_finalization_submission=_AcceptedFinalization(),
    )


def _script_closure_authorization(
    conn: ScriptedConnection,
    *,
    row: tuple[Any, ...],
) -> None:
    """The trusted path's head: the workspace-derived barrier and locked Task."""
    conn.on_repeat(_ACCOUNT_BARRIER, _ACCOUNT_OPERATIONAL_ROW)
    conn.on_repeat(_WORKSPACE_READ, _ws_row())
    conn.on(_TASK_READ_LOCKED, row)  # get_task_for_update


def _lock_evidence(monkeypatch: pytest.MonkeyPatch, pull_request: TaskPullRequest | None) -> None:
    """Script the row-locked canonical PR evidence read (issue #229)."""
    monkeypatch.setattr(
        task_subject_guards,
        "get_task_pull_request_for_task_for_update",
        lambda pool, *, workspace_id, task_id: pull_request,
    )


def _event_params_of_type(conn: Any, event_type: str) -> list[tuple[Any, ...]]:
    matched: list[tuple[Any, ...]] = []
    for sql, params in conn.executed:
        if _EVENT_INSERT(sql, None) and params is not None and params[2] == event_type:
            matched.append(params)
    return matched


def test_a_confirmed_closed_unmerged_observation_cancels_the_current_task(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The one trusted admission path (issue #229): the durable canonical PR
    # evidence is re-proved under the PR row lock, the shared archival core
    # applies, and the terminal event carries truthful GITHUB provenance
    # with the canonical pr_closed_unmerged terminal cause. A pending
    # OwnerGate is never resolved as if its Owner chose Cancel, and no
    # PR-close intent exists — the external closure already happened.
    conn = ScriptedConnection()
    _script_closure_authorization(
        conn,
        row=_task_values(status="waiting_for_owner", current_gate_id=_GATE_ID),
    )
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(origin="github_closed_unmerged"))
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))

    outcome = _closure_call(_pool(conn))

    assert outcome.kind is TaskPrClosureOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.task.terminalization_origin.value == "github_closed_unmerged"
    assert outcome.pull_request is not None
    assert outcome.pull_request.state is TaskPullRequestState.CLOSED
    assert outcome.closed_loops == ()
    assert _count(conn, _GATE_UPDATE) == 0
    assert _count(conn, _CLOSE_INTENT_INSERT) == 0
    assert _event_types(conn) == []


@pytest.mark.parametrize(
    "status",
    [
        "ready_to_plan",
        "queued",
        "planning",
        "waiting_for_owner",
        "implementing",
        "reviewing",
        "blocked",
    ],
)
def test_the_trusted_closure_admits_every_non_archived_status(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    # Unlike the Owner command, the externally confirmed terminal closure is
    # not gated on runtime idleness or safe inactivity: every non-archived
    # status is cancellable when the evidence holds.
    conn = ScriptedConnection()
    _script_closure_authorization(
        conn, row=_task_values(status=status, queued=(status == "queued"))
    )
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(origin="github_closed_unmerged"))
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))

    outcome = _closure_call(_pool(conn))

    assert outcome.kind is TaskPrClosureOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED


def test_the_trusted_closure_closes_open_review_loops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loops = [SimpleNamespace(id=_LOOP_ID, purpose="pr_review", iteration_limit=5)]
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status="reviewing"))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(origin="github_closed_unmerged"))
    _wire(monkeypatch, loops=loops)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))

    outcome = _closure_call(_pool(conn))

    assert outcome.kind is TaskPrClosureOutcomeKind.CANCELLED
    assert len(outcome.closed_loops) == 1
    assert outcome.closed_loops[0].status == "closed"


def test_outstanding_runtime_work_does_not_veto_the_external_closure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The external closure is not gated on runtime idleness: an unsettled
    # interrupt intent, an open Execution, and a pending RuntimeRequest do
    # not veto it. Late results cannot advance the archived Task, and the
    # F4c cleanup waits for safe accounting independently.
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status="implementing"))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(origin="github_closed_unmerged"))
    _wire(
        monkeypatch,
        interrupt_intents=[SimpleNamespace(status=TaskInterruptIntentStatus.UNSETTLED)],
        executions=[SimpleNamespace(status=ExecutionStatus.RUNNING)],
        runtime_requests=[SimpleNamespace(status=RuntimeRequestStatus.PENDING)],
    )
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))

    outcome = _closure_call(_pool(conn))

    assert outcome.kind is TaskPrClosureOutcomeKind.CANCELLED
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED


def test_an_open_canonical_pull_request_causes_no_terminal_effect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values())
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.OPEN))

    with pytest.raises(StaleOperationError):
        _closure_call(_pool(conn))

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_confirmed_merged_canonical_pull_request_refuses_the_closure_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Confirmed merged facts are E10a's territory: a merge confirmed under
    # the evidence lock (the raced-reconciliation case) refuses fail-closed
    # and applies nothing; the retryable read/reconciliation paths
    # re-classify and route it to the completion seam instead.
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status="reviewing"))
    _wire(monkeypatch)
    _lock_evidence(
        monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=_OBSERVED)
    )

    with pytest.raises(StaleOperationError):
        _closure_call(_pool(conn))

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


@pytest.mark.parametrize("status", ["cancelled", "completed"])
def test_an_already_archived_task_is_the_idempotent_no_op(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    # Archived history is immutable whatever its terminal outcome: duplicate
    # webhook/sweep deliveries find the Task already archived and rewrite
    # nothing — no second archival, cause stamp, loop closure, or event.
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status=status, archived=True))
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))

    outcome = _closure_call(_pool(conn))

    assert outcome.kind is TaskPrClosureOutcomeKind.ALREADY_TERMINAL
    assert outcome.task.status is TaskStatus(status)
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_newly_applied_closure_arranges_one_terminal_finalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status="implementing"))
    conn.on(_COMMIT_WRITE, _committed_cancelled_row(origin="github_closed_unmerged"))
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))
    submissions: list[tuple[Any, Any]] = []

    class _RecordingSubmission:
        def submit(
            self, *, workspace_id: Any, task_id: Any
        ) -> TerminalFinalizationSubmissionOutcome:
            submissions.append((workspace_id, task_id))
            return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY

    outcome = cancel_task_for_confirmed_pr_closure(
        _pool(conn),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        terminal_finalization_submission=_RecordingSubmission(),
    )

    assert outcome.kind is TaskPrClosureOutcomeKind.CANCELLED
    # Exactly one bounded terminal finalization arrangement for the newly
    # committed terminalization — the decision itself is untouched.
    assert submissions == [(_WORKSPACE_ID, _TASK_ID)]


def test_an_already_terminal_replay_arranges_no_finalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values(status="cancelled", archived=True))
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, merged_at=None))
    submissions: list[tuple[Any, Any]] = []

    class _RecordingSubmission:
        def submit(
            self, *, workspace_id: Any, task_id: Any
        ) -> TerminalFinalizationSubmissionOutcome:
            submissions.append((workspace_id, task_id))
            return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY

    outcome = cancel_task_for_confirmed_pr_closure(
        _pool(conn),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        terminal_finalization_submission=_RecordingSubmission(),
    )

    assert outcome.kind is TaskPrClosureOutcomeKind.ALREADY_TERMINAL
    # Duplicate terminal observations never arrange a second finalization.
    assert submissions == []


def test_a_missing_canonical_pull_request_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values())
    _wire(monkeypatch)
    _lock_evidence(monkeypatch, None)

    with pytest.raises(NotFoundError):
        _closure_call(_pool(conn))

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_cross_workspace_canonical_pull_request_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = ScriptedConnection()
    _script_closure_authorization(conn, row=_task_values())
    _wire(monkeypatch)
    _lock_evidence(
        monkeypatch, _pull_request(state=TaskPullRequestState.CLOSED, workspace_id=uuid4())
    )

    with pytest.raises(NotFoundError):
        _closure_call(_pool(conn))

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_proven_non_delivered_reviewer_resume_lineage_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The F8g failure path (issue #292): the Type B gate's Cancel proceeds.

    A positively non-delivered resumed Reviewer REVIEW escalates to the Type
    B diagnostic block with the original review iteration still unfinalized;
    the accounting recognizes the NON_DELIVERED record's lineage — the
    positively settled original Abort episode for the record's own session —
    so the gate's only Owner action stays reachable.
    """
    from openorc.domain.reviews import ReviewIteration, ReviewLoop, ReviewLoopPurpose

    reviewer_session_id = uuid4()
    original_block_id = uuid4()
    escalated_block_id = uuid4()
    episode_id = uuid4()
    record_id = uuid4()

    def _pull_request() -> Any:
        return TaskPullRequest(
            id=uuid4(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            repository_id=uuid4(),
            github_pr_id=91,
            github_pr_number=9,
            head_ref="feature",
            base_ref="main",
            head_sha="b" * 40,
            state=TaskPullRequestState.OPEN,
            merged_at=None,
            created_at=_OBSERVED,
            updated_at=_OBSERVED,
        )

    pull_request_row = _pull_request()
    loop = ReviewLoop(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=5,
        status=ReviewLoopStatus.OPEN,
        closed_at=None,
        created_at=_OBSERVED,
    )
    iteration = ReviewIteration(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=None,
        task_pull_request_id=pull_request_row.id,
        reviewed_head_sha=pull_request_row.head_sha,
        outcome=None,
        summary=None,
        findings=None,
        decided_at=None,
        created_at=_OBSERVED,
    )
    lineage_record = SimpleNamespace(
        id=record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=reviewer_session_id,
        task_block_id=original_block_id,
        workflow_role=SimpleNamespace(value="reviewer"),
        status=TaskResumeIntentStatus.NON_DELIVERED,
        routing={
            "control": "owner_resume",
            "operation": "reviewer_review",
            "subject_kind": "review_iteration",
            "subject_id": str(iteration.id),
            "restored_status": "reviewing",
            "authorized_state_token": str(uuid4()),
        },
        outcome={},
    )
    escalated_block = SimpleNamespace(
        id=escalated_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        context={
            "failure_episode_id": str(episode_id),
            "effect_evidence": "pre_effect_not_applied",
            "original_attempt_kind": "owner_control_intent",
            "original_attempt_id": str(record_id),
        },
    )
    episode = SimpleNamespace(
        id=episode_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        escalated_task_block_id=escalated_block_id,
    )
    settled_reviewer_intent = SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=reviewer_session_id,
        task_block_id=original_block_id,
    )

    _wire(
        monkeypatch,
        pull_request=pull_request_row,
        loops=[loop],
        loop_iterations=[iteration],
        interrupt_intents=[settled_reviewer_intent],
        resume_records=[lineage_record],
    )
    monkeypatch.setattr(
        task_cancellation.failure_records,
        "get_operational_failure_episode_by_original_attempt",
        lambda pool, *, original_attempt_kind, original_attempt_id: (
            episode if original_attempt_id == record_id else None
        ),
    )
    monkeypatch.setattr(
        task_cancellation.block_records,
        "get_task_block",
        lambda pool, *, task_block_id: (
            escalated_block if task_block_id == escalated_block_id else None
        ),
    )

    # The full accounting guard passes: no veto remains for the proven
    # non-delivered resumed review interaction.
    task_cancellation._require_runtime_work_accounted(
        cast(DatabasePool, object()),
        task=_blocked_task(),
    )


def test_a_positively_failed_reviewer_resume_lineage_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #343 failure path: the Type B gate's Cancel proceeds.

    A positively observed post-effect terminal failure of the resumed
    Reviewer REVIEW escalates to the Type B diagnostic block with the
    original review iteration still unfinalized; the accounting recognizes
    the FAILED record's lineage — the record's truthful terminal outcome
    pairs with the escalation block's ``known_failed`` effect evidence and
    the positively settled original Abort episode for the record's own
    session — so the gate's only Owner action, Cancel Task, is never vetoed
    solely by the record (the run definitively ended).
    """
    from openorc.domain.reviews import ReviewIteration, ReviewLoop, ReviewLoopPurpose

    reviewer_session_id = uuid4()
    original_block_id = uuid4()
    escalated_block_id = uuid4()
    episode_id = uuid4()
    record_id = uuid4()

    def _pull_request() -> Any:
        return TaskPullRequest(
            id=uuid4(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            repository_id=uuid4(),
            github_pr_id=91,
            github_pr_number=9,
            head_ref="feature",
            base_ref="main",
            head_sha="b" * 40,
            state=TaskPullRequestState.OPEN,
            merged_at=None,
            created_at=_OBSERVED,
            updated_at=_OBSERVED,
        )

    pull_request_row = _pull_request()
    loop = ReviewLoop(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        purpose=ReviewLoopPurpose.PR_REVIEW,
        iteration_limit=5,
        status=ReviewLoopStatus.OPEN,
        closed_at=None,
        created_at=_OBSERVED,
    )
    iteration = ReviewIteration(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=None,
        task_pull_request_id=pull_request_row.id,
        reviewed_head_sha=pull_request_row.head_sha,
        outcome=None,
        summary=None,
        findings=None,
        decided_at=None,
        created_at=_OBSERVED,
    )
    lineage_record = SimpleNamespace(
        id=record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=reviewer_session_id,
        task_block_id=original_block_id,
        workflow_role=SimpleNamespace(value="reviewer"),
        status=TaskResumeIntentStatus.FAILED,
        routing={
            "control": "owner_resume",
            "operation": "reviewer_review",
            "subject_kind": "review_iteration",
            "subject_id": str(iteration.id),
            "restored_status": "reviewing",
            "authorized_state_token": str(uuid4()),
        },
        outcome={
            "result": "observed_failure",
            "failure_kind": "observed_run_failure",
            "error_code": "external_operation_failed",
        },
    )
    escalated_block = SimpleNamespace(
        id=escalated_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        context={
            "failure_episode_id": str(episode_id),
            "effect_evidence": FailureEffectEvidence.KNOWN_FAILED.value,
            "original_attempt_kind": "owner_control_intent",
            "original_attempt_id": str(record_id),
        },
    )
    episode = SimpleNamespace(
        id=episode_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        escalated_task_block_id=escalated_block_id,
    )
    settled_reviewer_intent = SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=reviewer_session_id,
        task_block_id=original_block_id,
    )

    _wire(
        monkeypatch,
        pull_request=pull_request_row,
        loops=[loop],
        loop_iterations=[iteration],
        interrupt_intents=[settled_reviewer_intent],
        resume_records=[lineage_record],
    )
    monkeypatch.setattr(
        task_cancellation.failure_records,
        "get_operational_failure_episode_by_original_attempt",
        lambda pool, *, original_attempt_kind, original_attempt_id: (
            episode if original_attempt_id == record_id else None
        ),
    )
    monkeypatch.setattr(
        task_cancellation.block_records,
        "get_task_block",
        lambda pool, *, task_block_id: (
            escalated_block if task_block_id == escalated_block_id else None
        ),
    )

    # The full accounting guard passes: no veto remains for the positively
    # observed terminal failure of the resumed review interaction.
    task_cancellation._require_runtime_work_accounted(
        cast(DatabasePool, object()),
        task=_blocked_task(),
    )


def _blocked_task(*, current_plan_revision_id: Any = None) -> Any:
    from openorc.domain.tasks import Task

    return Task(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=uuid4(),
        github_issue_id=123,
        github_issue_number=7,
        status=TaskStatus.BLOCKED,
        archived_at=None,
        queued_at=None,
        canonical_feature_branch=None,
        state_token=uuid4(),
        current_plan_revision_id=current_plan_revision_id,
        current_owner_gate_id=uuid4(),
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _scripted_connection(monkeypatch: pytest.MonkeyPatch) -> Any:
    """A connection stub; every accounting read is monkeypatched above."""

    class _Stub:
        def execute(self, sql: str, params: Any = None) -> Any:
            raise AssertionError(f"unexpected SQL: {sql}")

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def transaction(self) -> Any:
            return self

        def cursor(self) -> Any:
            return self

    return _Stub()


# --- the positive-accounting repairs (issue #510) -----------------------------------


def _turn_receipt(
    *,
    operation: PendingTaskRuntimeInteractionOperation,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: Any,
    status: TaskDetachedTurnReceiptStatus = TaskDetachedTurnReceiptStatus.SETTLED,
    outcome: dict[str, Any] | None = None,
    session_id: Any | None = None,
    expected_formal_family: str = "implementation_result",
) -> Any:
    """One detached-turn receipt rooted at an exact durable attempt identity."""
    return SimpleNamespace(
        id=uuid4(),
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=session_id if session_id is not None else uuid4(),
        operation=operation,
        original_attempt_kind=original_attempt_kind,
        original_attempt_id=original_attempt_id,
        expected_formal_family=expected_formal_family,
        status=status,
        outcome=outcome if outcome is not None else {},
    )


def _settled_current_episode_intent(*, session_id: Any, block_id: Any = _BLOCK_ID) -> Any:
    """One settled Interrupt intent bound to the current blocking episode."""
    return SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=session_id,
        task_block_id=block_id,
    )


def _bound_veto_gate() -> Any:
    """The current pending exceptional gate bound to the escalated block."""
    return SimpleNamespace(
        id=_GATE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        status=OwnerGateStatus.PENDING,
        task_block_id=_BLOCK_ID,
    )


def _script_blocked_cancel(conn: ScriptedConnection) -> None:
    """The blocked-Task cancel head: authorization, resolution, commitment."""
    blocked = _task_values(status="blocked", current_gate_id=_GATE_ID)
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))


def test_a_receipt_backed_known_failed_review_failure_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The exact receipt-backed terminal accounting (issue #510): the escalated
    known-failed classification settles only together with the iteration's
    REVIEW receipt settled with a terminal outcome. Classification alone
    never permits Cancel; the receipt-backed fact does."""
    iteration = _review_iteration()
    blocked = _task_values(
        status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(),
        escalated_block=_escalated_block(effect_evidence="known_failed"),
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
                original_attempt_id=_ITERATION_ID,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_OBSERVED_FAILURE},
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_a_refused_review_receipt_accounts_the_unclassified_escalation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proven pre-effect admission refusal never ran (issue #510): the
    refused receipt is positive accounting even where the coordinator's
    escalation classification stayed conservatively unclassified."""
    iteration = _review_iteration()
    blocked = _task_values(
        status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        episode=_escalation_episode(),
        escalated_block=_escalated_block(effect_evidence="effect_unclassified"),
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
                original_attempt_id=_ITERATION_ID,
                status=TaskDetachedTurnReceiptStatus.REFUSED,
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_interrupted_review_turn_with_settled_stop_lineage_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #299 lineage extended to the reserved review attempt (issue #510):
    the governed stop that settled the current blocking episode also
    interrupted the exact REVIEW turn — the receipt's ``interrupted_turn``
    evidence with the session-exact settled current-episode intent accounts
    the unfinalized iteration, and Cancel applies."""
    iteration = _review_iteration()
    session_id = uuid4()
    current_block = _unresolved_block()
    blocked = _task_values(
        status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
    )
    conn = ScriptedConnection()
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked)
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))
    _wire(
        monkeypatch,
        loops=[_planning_loop()],
        loop_iterations=[iteration],
        interrupt_intents=[_settled_current_episode_intent(session_id=session_id)],
        current_blocks=[current_block],
        block=current_block,
        veto_gate=_bound_veto_gate(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
                original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
                original_attempt_id=_ITERATION_ID,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
                session_id=session_id,
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_interrupted_review_turn_without_the_current_episode_settlement_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Coverage is exact-session and exact-episode (issue #510): an
    interrupted-turn receipt without the session's settled current-episode
    intent — no settlement, another session, or a historical episode — never
    accounts the reserved iteration, and one session's cessation never
    covers other work."""
    receipt_session = uuid4()
    iteration = _review_iteration()
    receipt = _turn_receipt(
        operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=_ITERATION_ID,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        session_id=receipt_session,
    )
    for intents in (
        [],
        [_settled_current_episode_intent(session_id=uuid4())],
        [_settled_current_episode_intent(session_id=receipt_session, block_id=_OTHER_BLOCK_ID)],
    ):
        _wire(
            monkeypatch,
            loops=[_planning_loop()],
            loop_iterations=[iteration],
            interrupt_intents=intents,
            current_blocks=[_unresolved_block()],
            turn_receipts=[receipt],
        )

        with pytest.raises(ConflictError, match="outstanding reviewer review dispatch"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(current_plan_revision_id=_REVISION_ID),
            )


def test_an_interrupted_send_claim_with_settled_stop_lineage_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A claimed send dispatch whose exact turn the settled current-episode
    stop positively interrupted — the receipt's ``interrupted_turn`` evidence
    for the intent-covered session — is accounted work (issue #510), and the
    one-shot Cancel decision applies."""
    claim = _send_claim(TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH)
    session_id = uuid4()
    current_block = _unresolved_block()
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        send_claims=[claim],
        interrupt_intents=[_settled_current_episode_intent(session_id=session_id)],
        current_blocks=[current_block],
        block=current_block,
        veto_gate=_bound_veto_gate(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
                original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
                original_attempt_id=claim.id,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
                session_id=session_id,
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_interrupted_send_claim_without_the_current_episode_settlement_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The interrupted send-claim accounting is session-exact and
    current-episode bound (issue #510): without the receipt session's settled
    intent on the Task's current unresolved block — no settlement, another
    session, or a historical episode — the claimed dispatch keeps vetoing."""
    claim = _send_claim(TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH)
    receipt_session = uuid4()
    receipt = _turn_receipt(
        operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        original_attempt_id=claim.id,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        session_id=receipt_session,
    )
    for intents in (
        [],
        [_settled_current_episode_intent(session_id=uuid4())],
        [_settled_current_episode_intent(session_id=receipt_session, block_id=_OTHER_BLOCK_ID)],
    ):
        _wire(
            monkeypatch,
            send_claims=[claim],
            interrupt_intents=intents,
            current_blocks=[_unresolved_block()],
            turn_receipts=[receipt],
        )

        with pytest.raises(ConflictError, match="unsettled runtime send claim"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )


def test_a_send_claim_resume_lineage_subject_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The #292/#509 lineage generalized to send-claim subjects (issue #510):
    a terminal session-resume record whose routing names exactly the claimed
    dispatch, with its congruent escalation and the settled original-episode
    intent for the record's own session, accounts the claim."""
    claim = _send_claim(TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH)
    record_session = uuid4()
    original_block_id = uuid4()
    escalated_block_id = uuid4()
    record_id = uuid4()
    lineage_record = SimpleNamespace(
        id=record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=record_session,
        task_block_id=original_block_id,
        workflow_role=SimpleNamespace(value="producer"),
        status=TaskResumeIntentStatus.FAILED,
        routing={
            "control": "owner_resume",
            "operation": "initial_plan_dispatch",
            "subject_kind": "runtime_send_claim",
            "subject_id": str(claim.id),
            "restored_status": "planning",
            "authorized_state_token": str(uuid4()),
        },
        outcome={
            "result": "observed_failure",
            "failure_kind": "observed_run_failure",
            "error_code": "external_operation_failed",
        },
    )
    escalated_block = SimpleNamespace(
        id=escalated_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        context={
            "failure_episode_id": str(_EPISODE_ID),
            "effect_evidence": FailureEffectEvidence.KNOWN_FAILED.value,
            "original_attempt_kind": "owner_control_intent",
            "original_attempt_id": str(record_id),
        },
    )
    episode = SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        escalated_task_block_id=escalated_block_id,
    )
    settled_intent = SimpleNamespace(
        status=TaskInterruptIntentStatus.SETTLED,
        task_agent_session_id=record_session,
        task_block_id=original_block_id,
    )

    _wire(
        monkeypatch,
        send_claims=[claim],
        interrupt_intents=[settled_intent],
        resume_records=[lineage_record],
    )
    monkeypatch.setattr(
        task_cancellation.failure_records,
        "get_operational_failure_episode_by_original_attempt",
        lambda pool, *, original_attempt_kind, original_attempt_id: (
            episode if original_attempt_id == record_id else None
        ),
    )
    monkeypatch.setattr(
        task_cancellation.block_records,
        "get_task_block",
        lambda pool, *, task_block_id: (
            escalated_block if task_block_id == escalated_block_id else None
        ),
    )

    task_cancellation._require_runtime_work_accounted(
        cast(DatabasePool, object()),
        task=_blocked_task(),
    )


def test_a_terminally_failed_prepare_dispatch_receipt_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``prepare_dispatched`` bootstrap whose exact current-subject PREPARE
    receipt settled with the observed terminal failure, under the bootstrap
    claim's congruently escalated episode, is positively accounted work
    (issue #510), and the one-shot Cancel decision applies."""
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
        ),
        episode=_bootstrap_escalation_episode(claim_token),
        escalated_block=_bootstrap_escalated_block(claim_token, effect_evidence="known_failed"),
        current_blocks=[_unresolved_block()],
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
                original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
                original_attempt_id=claim_token,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_OBSERVED_FAILURE},
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


@pytest.mark.parametrize(
    "effect_evidence",
    ["effect_unclassified", "pre_effect_not_applied"],
)
def test_a_refused_prepare_dispatch_receipt_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
    effect_evidence: str,
) -> None:
    """A proven pre-effect refusal of the current bootstrap subject's PREPARE
    dispatch (issue #510): the refused receipt never ran, and the congruent
    escalation accounts the definitively failed control. The coordinator's
    bootstrap evidence classification recognizes only selected runtime
    exception classes as positive pre-effect proof, so the registration
    refusal escalates conservatively unclassified despite the durable REFUSED
    receipt — the receipt is the positive accounting fact, never the
    classification alone."""
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
        ),
        episode=_bootstrap_escalation_episode(
            claim_token, family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE
        ),
        escalated_block=_bootstrap_escalated_block(claim_token, effect_evidence=effect_evidence),
        current_blocks=[_unresolved_block()],
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
                original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
                original_attempt_id=claim_token,
                status=TaskDetachedTurnReceiptStatus.REFUSED,
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_unsettled_prepare_dispatch_receipt_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The PREPARE-dispatch accounting is exact-receipt and positive-evidence
    bound (issue #510): no receipt, a claimed or admitted receipt, a
    validated-success settlement, and uncertain escalation evidence all keep
    the veto — missing evidence is never proof, and a success never advances
    the accounting by itself."""
    claim_token = uuid4()
    evidence = SimpleNamespace(
        stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
    )

    def _prepare_receipt(
        *,
        status: TaskDetachedTurnReceiptStatus = TaskDetachedTurnReceiptStatus.SETTLED,
        outcome: dict[str, Any] | None = None,
    ) -> Any:
        return _turn_receipt(
            operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=claim_token,
            status=status,
            outcome=outcome,
        )

    for receipts, effect_evidence in (
        ([], "known_failed"),
        ([], "effect_unclassified"),
        ([_prepare_receipt(status=TaskDetachedTurnReceiptStatus.CLAIMED)], "known_failed"),
        ([_prepare_receipt(status=TaskDetachedTurnReceiptStatus.ADMITTED)], "known_failed"),
        (
            [_prepare_receipt(outcome={SETTLEMENT_OUTCOME_LABEL_KEY: "validated_result"})],
            "known_failed",
        ),
        (
            [_prepare_receipt(outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_OBSERVED_FAILURE})],
            "effect_unclassified",
        ),
    ):
        _wire(
            monkeypatch,
            bootstrap_evidence=evidence,
            episode=_bootstrap_escalation_episode(claim_token),
            escalated_block=_bootstrap_escalated_block(
                claim_token, effect_evidence=effect_evidence
            ),
            current_blocks=[_unresolved_block()],
            veto_gate=_bound_veto_gate(),
            turn_receipts=receipts,
        )

        with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )


def test_a_positively_accounted_bootstrap_transition_failure_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``prepared`` bootstrap whose successful PREPARE settlement is followed
    by a positively accounted transition failure — the claim-rooted
    ``planning_bootstrap_transition`` episode terminally escalated to the
    exact current blocking composition with a positive effect class — is
    positively accounted work (issue #510), and the one-shot Cancel decision
    applies. The failed PREPARE dispatch accounting does not cover this
    shape: the transition reports under its own family."""
    claim_token = uuid4()
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARED, claim_token=claim_token
        ),
        episode=_bootstrap_escalation_episode(
            claim_token,
            family=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION,
        ),
        escalated_block=_bootstrap_escalated_block(
            claim_token,
            effect_evidence="known_failed",
            context_family="planning_bootstrap_transition",
        ),
        current_blocks=[_unresolved_block()],
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_uncertain_bootstrap_transition_failure_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The transition accounting is family- and evidence-exact (issue #510):
    uncertain effect evidence keeps the veto, and a PREPARE-family episode at
    the prepared stage is never re-read as transition accounting — uncertain
    reconstruction effects never count as safe."""
    claim_token = uuid4()
    evidence = SimpleNamespace(stage=TaskPlanningBootstrapStage.PREPARED, claim_token=claim_token)
    for family, context_family, effect_evidence in (
        (
            PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_TRANSITION,
            "planning_bootstrap_transition",
            "effect_unclassified",
        ),
        (
            PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
            "planning_bootstrap_prepare",
            "known_failed",
        ),
    ):
        _wire(
            monkeypatch,
            bootstrap_evidence=evidence,
            episode=_bootstrap_escalation_episode(claim_token, family=family),
            escalated_block=_bootstrap_escalated_block(
                claim_token,
                effect_evidence=effect_evidence,
                context_family=context_family,
            ),
            current_blocks=[_unresolved_block()],
            veto_gate=_bound_veto_gate(),
        )

        with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )


@pytest.mark.parametrize(
    ("producer_receipt_status", "effect_evidence"),
    [
        # The registration-refusal shape: the failed first role's receipt is
        # durably REFUSED and the coordinator's classification stays
        # conservatively unclassified — the receipt is the positive fact.
        (TaskDetachedTurnReceiptStatus.REFUSED, "effect_unclassified"),
        (TaskDetachedTurnReceiptStatus.REFUSED, "pre_effect_not_applied"),
        # The positively settled first-role failure/success shapes.
        (TaskDetachedTurnReceiptStatus.SETTLED, "known_failed"),
        # The definitive pre-allocation shape: the allocation boundary failed
        # before any receipt was recorded, under the positive pre-effect
        # classification (a proven unavailable runtime).
        (None, "pre_effect_not_applied"),
    ],
)
def test_an_ordinary_attributable_initialization_failure_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
    producer_receipt_status: TaskDetachedTurnReceiptStatus | None,
    effect_evidence: str,
) -> None:
    """An ordinary attributable definitive establishment failure at the
    pristine stage (issue #510), over the actual bootstrap sequence: BOTH role
    bindings are admitted before the bootstrap claim, the first role's
    establishment effect is positively terminal — refused, settled-failed, or
    successfully settled, each positive accounting evidence that never
    advances the workflow by itself — and the never-dispatched second role's
    CONNECTING binding carries no initialization receipt, accounted by the
    escalated episode's attribution (the dispatch records its receipt after
    the external allocation and strictly before any admission, so a
    definitive pre-receipt failure or a never-reached role leaves none)."""
    claim_token = uuid4()
    producer_session_id = uuid4()
    reviewer_session_id = uuid4()
    producer_binding = SimpleNamespace(
        id=producer_session_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )
    reviewer_binding = SimpleNamespace(
        id=reviewer_session_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )
    latest: dict[str, Any] = {}
    if producer_receipt_status is not None:
        latest[str(producer_session_id)] = SimpleNamespace(
            id=uuid4(),
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            task_agent_session_id=producer_session_id,
            status=producer_receipt_status,
            outcome={},
        )
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(stage=None, claim_token=claim_token),
        episode=_bootstrap_escalation_episode(claim_token),
        escalated_block=_bootstrap_escalated_block(claim_token, effect_evidence=effect_evidence),
        current_blocks=[_unresolved_block()],
        veto_gate=_bound_veto_gate(),
        block=_unresolved_block(),
        initialization_receipts=[],
        role_bindings={"producer": producer_binding, "reviewer": reviewer_binding},
        latest_initialization_receipts=latest,
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_uncertain_ordinary_initialization_failure_keeps_the_cancel_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ordinary initialization accounting is positive-evidence bound
    (issue #510): uncertain escalation evidence without the failing
    operation's own positively attributable refusal receipt keeps the veto —
    a successfully settled receipt accounts only its own role and can never
    establish another role's unaccounted allocation outcome — as do an
    outstanding (claimed or admitted) role receipt and a Task-wide
    outstanding initialization receipt; an admission is potentially active
    work."""
    claim_token = uuid4()
    producer_session_id = uuid4()
    reviewer_session_id = uuid4()
    producer_binding = SimpleNamespace(
        id=producer_session_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )
    reviewer_binding = SimpleNamespace(
        id=reviewer_session_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        lifecycle_status="connecting",
    )

    def _wiring(
        *,
        effect_evidence: str,
        initialization_receipts: list[Any],
        latest: dict[str, Any],
    ) -> None:
        _wire(
            monkeypatch,
            bootstrap_evidence=SimpleNamespace(stage=None, claim_token=claim_token),
            episode=_bootstrap_escalation_episode(claim_token),
            escalated_block=_bootstrap_escalated_block(
                claim_token, effect_evidence=effect_evidence
            ),
            current_blocks=[_unresolved_block()],
            veto_gate=_bound_veto_gate(),
            initialization_receipts=initialization_receipts,
            role_bindings={"producer": producer_binding, "reviewer": reviewer_binding},
            latest_initialization_receipts=latest,
        )

    for kwargs in (
        # The named uncertain-allocation shape: the Producer's initialization
        # settled successfully, then the Reviewer's allocation raised the
        # uncertain outcome before any receipt was recorded. The Producer's
        # success receipt accounts only its own role — the Reviewer's
        # allocation outcome is unaccounted and the veto holds.
        {
            "effect_evidence": "effect_unclassified",
            "initialization_receipts": [],
            "latest": {
                str(producer_session_id): SimpleNamespace(
                    id=uuid4(),
                    workspace_id=_WORKSPACE_ID,
                    task_id=_TASK_ID,
                    task_agent_session_id=producer_session_id,
                    status=TaskDetachedTurnReceiptStatus.SETTLED,
                    outcome={},
                )
            },
        },
        # Uncertain classification with no positively attributable refusal:
        # both admitted bindings carry no receipt, and receipt absence alone
        # is never the proof.
        {"effect_evidence": "effect_unclassified", "initialization_receipts": [], "latest": {}},
        # A Task-wide outstanding initialization receipt is conservatively
        # outstanding runtime work.
        {
            "effect_evidence": "known_failed",
            "initialization_receipts": [object()],
            "latest": {},
        },
        # An admitted role receipt is potentially active work.
        {
            "effect_evidence": "known_failed",
            "initialization_receipts": [],
            "latest": {
                str(producer_session_id): SimpleNamespace(
                    id=uuid4(),
                    workspace_id=_WORKSPACE_ID,
                    task_id=_TASK_ID,
                    task_agent_session_id=producer_session_id,
                    status=TaskDetachedTurnReceiptStatus.ADMITTED,
                    outcome={},
                )
            },
        },
    ):
        _wiring(**kwargs)

        with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )


def test_an_interrupted_bootstrap_prepare_with_settled_stop_lineage_permits_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The governed stop's quiet interrupted settlement of the PREPARE turn
    (issue #510): the receipt's ``interrupted_turn`` evidence with the
    session-exact settled current-episode intent accounts the dispatched
    bootstrap even without an escalation episode, and the one-shot Cancel
    decision applies."""
    claim_token = uuid4()
    session_id = uuid4()
    current_block = _unresolved_block()
    conn = ScriptedConnection()
    _script_blocked_cancel(conn)
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
        ),
        interrupt_intents=[_settled_current_episode_intent(session_id=session_id)],
        current_blocks=[current_block],
        block=current_block,
        veto_gate=_bound_veto_gate(),
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
                original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
                original_attempt_id=claim_token,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
                session_id=session_id,
            )
        ],
    )

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]


def test_an_interrupted_bootstrap_prepare_without_the_current_episode_settlement_vetoes_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The interrupted-bootstrap accounting is session-exact and
    current-episode bound (issue #510): the interrupted-turn receipt without
    its session's settled intent on the Task's current unresolved block keeps
    the bootstrap veto intact."""
    claim_token = uuid4()
    receipt_session = uuid4()
    _wire(
        monkeypatch,
        bootstrap_evidence=SimpleNamespace(
            stage=TaskPlanningBootstrapStage.PREPARE_DISPATCHED, claim_token=claim_token
        ),
        interrupt_intents=[_settled_current_episode_intent(session_id=uuid4())],
        current_blocks=[_unresolved_block()],
        turn_receipts=[
            _turn_receipt(
                operation=PendingTaskRuntimeInteractionOperation.PLANNING_BOOTSTRAP_PREPARE,
                original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
                original_attempt_id=claim_token,
                outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
                session_id=receipt_session,
            )
        ],
    )

    with pytest.raises(ConflictError, match="planning bootstrap is unsettled"):
        task_cancellation._require_runtime_work_accounted(
            cast(DatabasePool, object()),
            task=_blocked_task(),
        )


# --- issue #511: the narrow publication-effect veto -----------------------------------


def _publication_effect_block(*, creation_outcome: str) -> Any:
    """One settled-composition publication-failure block carrying the
    publication primitive's phase evidence in its recovery context."""
    return SimpleNamespace(
        id=_BLOCK_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="external_operation_uncertain",
        context={
            "detection": "github_pr_creation_uncertain",
            "creation_outcome": creation_outcome,
        },
        resolved_at=None,
        created_at=_OBSERVED,
    )


@pytest.mark.parametrize(
    ("creation_outcome", "vetoed"),
    [
        ("uncertain", True),
        ("known", True),
        ("not_attempted", False),
    ],
)
def test_the_publication_effect_veto_keys_on_the_exact_block_evidence(
    monkeypatch: pytest.MonkeyPatch, creation_outcome: str, vetoed: bool
) -> None:
    """An uncertain create or a confirmed-but-unreconciled creation vetoes
    Cancel on its own; a block that positively accounts a non-creation
    (issue #511) does not."""
    _wire(
        monkeypatch,
        current_blocks=[_publication_effect_block(creation_outcome=creation_outcome)],
    )
    if vetoed:
        with pytest.raises(ConflictError, match="publication effect is unresolved"):
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )
    else:
        assert (
            task_cancellation._require_runtime_work_accounted(
                cast(DatabasePool, object()),
                task=_blocked_task(),
            )
            == ()
        )


def test_a_foreign_current_block_carries_no_publication_veto(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A current block without publication-effect evidence is not this
    family's evidence and imposes no publication veto (issue #511)."""
    _wire(
        monkeypatch,
        current_blocks=[SimpleNamespace(context={"detection": "something_else"})],
    )

    assert (
        task_cancellation._require_runtime_work_accounted(
            cast(DatabasePool, object()),
            task=_blocked_task(),
        )
        == ()
    )


def test_the_unresolved_publication_effect_withholds_the_cancel_offer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The authorized read surface's action projection reuses the same
    shared eligibility boundary, so an unresolved publication effect
    withholds the Cancel offer exactly as it vetoes the command."""
    _wire(
        monkeypatch,
        current_blocks=[_publication_effect_block(creation_outcome="uncertain")],
    )

    assert (
        task_cancellation.cancellation_durably_offered(
            cast(DatabasePool, object()),
            task=_blocked_task(),
        )
        is False
    )


def test_the_accounted_non_creation_keeps_the_cancel_offer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A publication-failure block that positively accounts a non-creation
    (issue #511) leaves the Cancel offer available, subject to the
    independent guards."""
    _wire(
        monkeypatch,
        current_blocks=[_publication_effect_block(creation_outcome="not_attempted")],
    )

    assert (
        task_cancellation.cancellation_durably_offered(
            cast(DatabasePool, object()),
            task=_blocked_task(),
        )
        is True
    )


def test_the_unresolved_publication_effect_vetoes_the_cancel_command(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared Cancel command enforces the same publication-effect veto
    inside its decision transaction and mutates nothing (issue #511)."""
    conn = ScriptedConnection()
    _script_authorization(conn, row=_task_values(status="blocked"))
    _wire(
        monkeypatch,
        current_blocks=[_publication_effect_block(creation_outcome="known")],
    )

    with pytest.raises(ConflictError, match="publication effect is unresolved"):
        _cancel_call(_pool(conn), _CloseGithub())

    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_a_repeated_interruption_history_resolves_through_the_current_lineage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The repeated-interruption sequence (issue #537) on a retained
    non-Execution subject: an interrupted planning-review iteration was
    resumed (record A), the resumed turn was interrupted again (record A
    settles ``interrupted``, a fresh #537 block installs), and the newer
    Resume (record B) was definitively non-delivered with its own Level 2
    escalation. The lineage resolves through the exact current escalation
    episode's record — the older interrupted record is never dispositive —
    so the reserved iteration stays cancellable."""
    iteration = _review_iteration()
    session_id = uuid4()
    older_record_id = uuid4()
    newer_record_id = uuid4()
    newer_original_block_id = uuid4()
    escalated_block_id = uuid4()
    older_record = SimpleNamespace(
        id=older_record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=session_id,
        task_block_id=uuid4(),
        status=TaskResumeIntentStatus.INTERRUPTED,
        routing={
            "control": "owner_resume",
            "operation": "reviewer_review",
            "expected_response_family": "review_result",
            "subject_kind": "review_iteration",
            "subject_id": str(iteration.id),
            "restored_status": "planning",
            "authorized_state_token": str(_STATE_TOKEN),
        },
    )
    newer_record = SimpleNamespace(
        id=newer_record_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        task_agent_session_id=session_id,
        task_block_id=newer_original_block_id,
        status=TaskResumeIntentStatus.NON_DELIVERED,
        routing=dict(older_record.routing),
    )
    episode = SimpleNamespace(
        id=_EPISODE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        operation_family=PendingTaskRuntimeInteractionOperation.SESSION_RESUME,
        original_attempt_kind=OriginalAttemptKind.OWNER_CONTROL_INTENT,
        original_attempt_id=newer_record_id,
        escalated_task_block_id=escalated_block_id,
    )
    escalated_block = SimpleNamespace(
        id=escalated_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="runtime_failure",
        resolved_at=None,
        context={
            "failure_episode_id": str(_EPISODE_ID),
            "effect_evidence": "pre_effect_not_applied",
            "original_attempt_id": str(newer_record_id),
        },
    )
    newer_original_block = SimpleNamespace(
        id=newer_original_block_id,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        reason="runtime_failure",
        resolved_at=None,
        context={
            "control": "unexpected_turn_interruption",
            "target_roles": ["reviewer"],
            "task_agent_session_ids": [str(session_id)],
            "operation_family": "reviewer_review",
            "original_attempt_kind": "review_iteration",
            "original_attempt_id": str(iteration.id),
            "expected_formal_family": "review_result",
            "interrupted_turn_receipt_id": str(uuid4()),
        },
    )
    interruption_receipt = _turn_receipt(
        operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
        original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
        original_attempt_id=iteration.id,
        outcome={SETTLEMENT_OUTCOME_LABEL_KEY: SETTLEMENT_INTERRUPTED_TURN},
        session_id=session_id,
        expected_formal_family="review_result",
    )

    def _get_block(pool: Any, *, task_block_id: Any) -> Any:
        if task_block_id == escalated_block_id:
            return escalated_block
        if task_block_id == newer_original_block_id:
            return newer_original_block
        return None

    _wire(
        monkeypatch,
        interrupt_intents=[],
        loops=[
            SimpleNamespace(
                id=_LOOP_ID,
                workspace_id=_WORKSPACE_ID,
                task_id=_TASK_ID,
                purpose=ReviewLoopPurpose.PLANNING,
                iteration_limit=3,
                status=ReviewLoopStatus.OPEN,
            )
        ],
        loop_iterations=[iteration],
        resume_records=[older_record, newer_record],
        episode=episode,
        current_blocks=[escalated_block],
        block=escalated_block,
        receipt_by_id=interruption_receipt,
    )
    monkeypatch.setattr(block_records, "get_task_block", _get_block)
    conn = ScriptedConnection()
    blocked = _task_values(
        status="blocked", current_gate_id=_GATE_ID, current_plan_revision=_REVISION_ID
    )
    _script_authorization(conn, row=blocked)
    _script_authorization(conn, row=blocked)
    _script_exceptional_gate_resolution(conn, row=blocked, gate_type="block_resolution")
    conn.on(_COMMIT_WRITE, _committed_cancelled_row())
    conn.on(_EVENT_INSERT, _event_returned_row("owner_gate_resolved"))

    outcome = _cancel_call(_pool(conn), _CloseGithub())

    assert outcome.kind is TaskCancellationOutcomeKind.CANCELLED
    assert _event_types(conn) == ["owner_gate_resolved"]
