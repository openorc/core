"""Deterministic tests for the E5 implementation-authorization boundary (issue #80).

A scripted SQL-connection seam proves the three database-only E5 seams on
their critical paths:

- both accepted shapes take ONE gate-presentation path: ordinary E3b
  ``ACCEPTED_CLEAR`` (Task ``planning``, no gate) and mediated E3c
  ``SETTLED_ACCEPTED`` (Task ``waiting_for_owner`` with the settled gate's
  pointer cleared) each create exactly one pending exact-plan
  IMPLEMENTATION_AUTHORIZATION gate, install it current, rotate the token,
  move a still-``planning`` Task to ``waiting_for_owner`` (E3c needs no
  status write), and record the safe OPENORC ``owner_gate_created`` and
  ``plan_ready`` facts — with no new Reviewer iteration, no gate rewrite,
  and no loop transition;
- clearance is derived from canonical state only: a trailing unresolved
  attempt, a newer change request (the #219-retired gate state), a moved
  plan, cross-scope evidence, a missing OPEN planning loop, a wrong
  pre-gate state, an existing current gate, or a stale token refuses the
  presentation without any write; after a #219 handoff, a NEW distinct
  Reviewer-accepted revision earns its own NEW gate;
- Owner approval closes the still-OPEN planning loop, stamps the gate
  APPROVED with truthful OWNER provenance, moves the Task to
  ``implementing`` under a rotated token, and records
  ``owner_gate_resolved`` (approved) plus ``implementation_authorized`` —
  a forced late failure leaves no partial facts, and a replay after
  success (rotated token) is stale;
- Owner cancellation resolves the exact pending gate CANCELLED (never
  REJECTED) with OWNER provenance and archives the Task with its safe
  ``task_cancelled`` event in one composition; a cancelled Task can never
  be approved afterwards.

E4 discussion owns its own seam and mutates nothing here; E5 reads no
discussion state, so a discussed-then-approved gate is this same approval
composition. No live GitHub, runtime, or Postgres access; the new SQL
composition/cross-record seams are proven by the integration-marked suite
against a real Postgres.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from openorc.adapters.github import (
    GitHubIssueObservation,
    GitHubRepositoryObservation,
)
from openorc.adapters.github.observations import GitHubRepositoryIssuePage
from openorc.domain.gates import OwnerGateStatus, OwnerGateType
from openorc.domain.github_issues import github_issue_requirements_fingerprint
from openorc.domain.operational_failures import (
    ImplementationAuthorizationPresentationOperation,
    OriginalAttemptKind,
)
from openorc.domain.reviews import ReviewLoopStatus, ReviewOutcome
from openorc.domain.tasks import TaskStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import task_implementation_authorization
from openorc.services.errors import (
    AuthorizationError,
    ConflictError,
    ExternalOperationFailedError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.operation_attempt_evidence import InvocationAttemptEvidence
from openorc.services.task_implementation_authorization import (
    approve_implementation_authorization,
    cancel_implementation_authorization,
    open_implementation_authorization,
)
from openorc.services.task_terminal_finalization import TerminalFinalizationSubmissionOutcome
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 10, 20, 12, 0, 0, tzinfo=UTC)
_WORKSPACE_ID = uuid.uuid4()
_OWNER_PROFILE_ID = uuid.uuid4()
_TASK_ID = uuid.uuid4()
_REPOSITORY_ID = uuid.uuid4()
_STATE_TOKEN = uuid.uuid4()
_TOKEN_2 = uuid.uuid4()
_TOKEN_3 = uuid.uuid4()
_REVISION_1_ID = uuid.uuid4()
_REVISION_2_ID = uuid.uuid4()
_LOOP_ID = uuid.uuid4()
_ITERATION_1_ID = uuid.uuid4()
_ITERATION_2_ID = uuid.uuid4()
_ITERATION_3_ID = uuid.uuid4()
_SETTLED_GATE_ID = uuid.uuid4()
_GATE_1_ID = uuid.uuid4()
_DRIFT_GATE_ID = uuid.uuid4()
_DRIFT_BLOCK_ID = uuid.uuid4()
_BASE_SHA = "c" * 40
_EXTERNAL_INSTALLATION_ID = 12345678
_GITHUB_REPOSITORY_ID = 987654321
_GITHUB_ISSUE_ID = 503
_INSTALLATION_READ_ID = uuid.uuid4()
_FINGERPRINT = github_issue_requirements_fingerprint("Found a bug", "Requirements body")
_DRIFTED_FINGERPRINT = github_issue_requirements_fingerprint("Found a bug v2", "Requirements body")
_PLAN_TEXT = "# Plan\n\nStep one.\n"

_CannedResult = tuple[Any, ...] | list[tuple[Any, ...]] | None | Exception
_Predicate = Callable[[str, tuple[Any, ...] | None], bool]


def _sql_has(*tokens: str) -> _Predicate:
    def predicate(sql: str, _params: tuple[Any, ...] | None) -> bool:
        return all(token in sql for token in tokens)

    return predicate


def _sql_lacks(predicate: _Predicate, *tokens: str) -> _Predicate:
    def wrapped(sql: str, params: tuple[Any, ...] | None) -> bool:
        return predicate(sql, params) and not any(token in sql for token in tokens)

    return wrapped


class FakeCursor:
    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None) -> None:
        self._row = row
        self._rows = rows if rows is not None else ([] if row is None else [row])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class ScriptedConnection:
    """Routes each execute to the first matching scripted handler.

    Handlers are consumed in registration order unless registered as
    repeating, so same-shaped reads with different scripted outcomes script
    in call order.
    """

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self._handlers: list[tuple[_Predicate, _CannedResult, bool]] = []

    def on(self, predicate: _Predicate, result: _CannedResult) -> None:
        self._handlers.append((predicate, result, True))

    def on_repeat(self, predicate: _Predicate, result: _CannedResult) -> None:
        self._handlers.append((predicate, result, False))

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        lowered = " ".join(sql.split()).lower()
        for index, (predicate, result, once) in enumerate(self._handlers):
            if predicate(lowered, params):
                if once:
                    del self._handlers[index]
                if isinstance(result, Exception):
                    raise result
                if isinstance(result, list):
                    return FakeCursor(None, result)
                if isinstance(result, tuple):
                    return FakeCursor(result, None)
                return FakeCursor(None, None)
        raise AssertionError(f"no scripted handler matched: {sql}")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        # Nested psycopg transaction blocks (SAVEPOINTs under composition).
        yield


class FakePool:
    """Pool fake tracking checked-out connections for the transaction proof."""

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn
        self.active_connections = 0

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            self.active_connections += 1
            try:
                yield self._conn
            finally:
                self.active_connections -= 1

        return managed()

    def close(self) -> None:
        raise AssertionError("implementation authorization tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


_TASK_READ = _sql_lacks(_sql_has("from openorc.tasks where id"), "for update")
_TASK_READ_LOCKED = _sql_has("from openorc.tasks where id", "for update")
_TASK_GATE_WRITE = _sql_has("update openorc.tasks", "current_owner_gate_id")
_STATUS_UPDATE = _sql_has("update openorc.tasks", "queued_at = case")
_COMMIT_WRITE = _sql_has("update openorc.tasks", "terminalization_outcome = %s")
_REVISION_READ = _sql_has("from openorc.plan_revisions where id")
_LOOPS_LIST = _sql_has("from openorc.review_loops where task_id")
_INTENTS_LIST = _sql_has("from openorc.task_interrupt_intents")
_EXECUTIONS_LIST = _sql_has("from openorc.executions where task_id")
_RUNTIME_REQUESTS_LIST = _sql_has("from openorc.runtime_requests where task_id")
_PR_READ = _sql_has("from openorc.task_pull_requests where task_id")
_SEND_CLAIMS_LIST = _sql_has("from openorc.task_runtime_send_claims where task_id")
_RESUME_INTENTS_OPEN = _sql_has(
    "from openorc.task_resume_intents", "status in ('authorized', 'dispatched')"
)
_BOOTSTRAP_EVIDENCE_READ = _sql_has("planning_bootstrap_stage", "from openorc.tasks")
_LOOP_READ_LOCKED = _sql_lacks(
    _sql_has("from openorc.review_loops where id", "for update"), "select status, purpose"
)
_LOOP_UPDATE = _sql_has("update openorc.review_loops")
_ITERATIONS_LIST = _sql_has("review_iterations where review_loop_id")
_GATES_INSERT = _sql_has("insert into openorc.owner_gates")
_GATE_READ = _sql_has("from openorc.owner_gates where id")
_GATE_UPDATE = _sql_has("update openorc.owner_gates")
_EVENT_INSERT = _sql_has("insert into openorc.workflow_events")
_REPO_READ = _sql_lacks(_sql_has("from openorc.repositories"), "for update")
_REPO_READ_LOCKED = _sql_has("from openorc.repositories", "for update")
_INSTALLATION_READ = _sql_has("from openorc.github_installations")
_ISSUE_READ_LOCKED = _sql_has("from openorc.task_issue_evidence", "for update")
_ISSUE_FIND = _sql_has("from openorc.task_issue_evidence where task_id = %s")
_ISSUE_UPDATE = _sql_has("update openorc.task_issue_evidence set")
_BLOCK_INSERT = _sql_has("insert into openorc.task_blocks")
_CURRENT_BLOCKS_READ = _sql_has("from openorc.task_blocks", "resolved_at is null")


def _ws_row() -> tuple[Any, ...]:
    return (_WORKSPACE_ID, _OWNER_PROFILE_ID, "platform", _OBSERVED, _OBSERVED, 2, "", None)


def _task_row(
    *,
    status: str = "planning",
    state_token: Any = _STATE_TOKEN,
    current_plan_revision_id: Any = _REVISION_1_ID,
    gate_id: Any = None,
    archived: bool = False,
    fingerprint: Any = _FINGERPRINT,
    terminalization_outcome: Any = None,
    terminalization_origin: Any = None,
    terminalization_established_at: Any = None,
) -> tuple[Any, ...]:
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=_GITHUB_ISSUE_ID,
        status=status,
        archived_at=_OBSERVED if archived else None,
        state_token=state_token,
        current_plan_revision_id=current_plan_revision_id,
        current_owner_gate_id=gate_id,
        source_requirements_fingerprint=fingerprint,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        terminalization_outcome=terminalization_outcome,
        terminalization_origin=terminalization_origin,
        terminalization_established_at=terminalization_established_at,
    )


def _revision_row(
    *, revision_id: Any, number: int, content: str = _PLAN_TEXT, workspace_id: Any = _WORKSPACE_ID
) -> tuple[Any, ...]:
    return (revision_id, workspace_id, _TASK_ID, number, content, _BASE_SHA, _OBSERVED)


def _loop_row(*, status: str = "open", closed_at: Any = None) -> tuple[Any, ...]:
    return (_LOOP_ID, _WORKSPACE_ID, _TASK_ID, "planning", 2, status, closed_at, _OBSERVED)


def _iteration_row(
    *,
    iteration_id: Any,
    number: int,
    plan_revision_id: Any = _REVISION_1_ID,
    outcome: str | None = None,
    summary: str | None = None,
    findings: Any = None,
    decided_at: Any = None,
    workspace_id: Any = _WORKSPACE_ID,
) -> tuple[Any, ...]:
    return (
        iteration_id,
        workspace_id,
        _TASK_ID,
        _LOOP_ID,
        number,
        plan_revision_id,
        None,
        None,
        outcome,
        summary,
        findings,
        decided_at,
        _OBSERVED,
    )


def _gate_row(
    *,
    gate_id: Any = _GATE_1_ID,
    gate_type: str = "implementation_authorization",
    plan_revision_id: Any = _REVISION_1_ID,
    status: str = "pending",
) -> tuple[Any, ...]:
    return (
        gate_id,
        _WORKSPACE_ID,
        _TASK_ID,
        gate_type,
        status,
        plan_revision_id,
        None,
        None,
        None,
        _OBSERVED if status != "pending" else None,
        _OBSERVED,
    )


def _event_row() -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "plan_ready",
        "openorc",
        None,
        None,
        None,
        {},
        _OBSERVED,
    )


def _repository_row() -> tuple[Any, ...]:
    return (
        _REPOSITORY_ID,
        uuid.uuid4(),
        _WORKSPACE_ID,
        _GITHUB_REPOSITORY_ID,
        "octocat",
        "hello-world",
        "https://github.com/octocat/hello-world",
        False,
        "main",
        _OBSERVED,
        _OBSERVED,
        _INSTALLATION_READ_ID,
    )


def _installation_row() -> tuple[Any, ...]:
    return (
        _INSTALLATION_READ_ID,
        _WORKSPACE_ID,
        _EXTERNAL_INSTALLATION_ID,
        501,
        "octocat",
        "Organization",
        None,
        _OBSERVED,
        _OBSERVED,
    )


def _issue_row(
    *,
    fingerprint: str = _FINGERPRINT,
    state: str = "open",
    github_issue_id: int = _GITHUB_ISSUE_ID,
) -> tuple[Any, ...]:
    """One openorc.task_issue_evidence row in column order (issue #610)."""
    return (
        _TASK_ID,
        _WORKSPACE_ID,
        _REPOSITORY_ID,
        github_issue_id,
        42,
        "Found a bug",
        "https://github.com/octocat/hello-world/issues/42",
        state,
        fingerprint,
        "observed",
        _OBSERVED,
        _OBSERVED,
    )


def _block_row() -> tuple[Any, ...]:
    return (
        _DRIFT_BLOCK_ID,
        _WORKSPACE_ID,
        _TASK_ID,
        "github_source_changed",
        {
            "github_issue_id": _GITHUB_ISSUE_ID,
            "expected_fingerprint": _FINGERPRINT,
            "observed_fingerprint": _DRIFTED_FINGERPRINT,
        },
        None,
        _OBSERVED,
    )


def _drift_gate_row() -> tuple[Any, ...]:
    row = list(
        _gate_row(
            gate_id=_DRIFT_GATE_ID,
            gate_type="github_issue_change",
            status="pending",
            plan_revision_id=None,
        )
    )
    row[8] = _DRIFT_BLOCK_ID  # the gate's TaskBlock subject binding
    return tuple(row)


def _repository_observation() -> GitHubRepositoryObservation:
    return GitHubRepositoryObservation(
        github_repository_id=_GITHUB_REPOSITORY_ID,
        owner_login="octocat",
        name="hello-world",
        html_url="https://github.com/octocat/hello-world",
        is_private=False,
        default_branch="main",
    )


def _issue_observation(
    *,
    github_issue_id: int = _GITHUB_ISSUE_ID,
    state: str = "open",
    title: str = "Found a bug",
) -> GitHubIssueObservation:
    return GitHubIssueObservation(
        github_issue_id=github_issue_id,
        issue_number=42,
        title=title,
        body="Requirements body",
        state=state,
        provider_updated_at=_OBSERVED,
        is_pull_request=False,
        state_reason=None,
        html_url="https://github.com/octocat/hello-world/issues/42",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=None,
        labels=(),
        assignees=(),
        milestone=None,
    )


class FakeGitHubAppClient:
    """The adapter Protocol fake recording the exact routing arguments."""

    def __init__(
        self,
        *,
        pool: Any,
        repository_observation: GitHubRepositoryObservation | None = None,
        issue_observation: GitHubIssueObservation | None = None,
        issue_error: Exception | None = None,
    ) -> None:
        self._pool = pool
        self._repository_observation = (
            repository_observation
            if repository_observation is not None
            else _repository_observation()
        )
        self._issue_observation = (
            issue_observation if issue_observation is not None else _issue_observation()
        )
        self._issue_error = issue_error
        self.repository_calls: list[dict[str, int]] = []
        self.issue_calls: list[dict[str, Any]] = []

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> GitHubRepositoryObservation:
        assert self._pool.active_connections == 0, (
            "the service must never hold a database transaction open across "
            "the external GitHub call"
        )
        self.repository_calls.append(
            {
                "github_installation_id": github_installation_id,
                "github_repository_id": github_repository_id,
            }
        )
        return self._repository_observation

    def get_repository_issue(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueObservation:
        assert self._pool.active_connections == 0, (
            "the service must never hold a database transaction open across "
            "the external GitHub call"
        )
        self.issue_calls.append(
            {
                "github_installation_id": github_installation_id,
                "owner_login": owner_login,
                "repository_name": repository_name,
                "issue_number": issue_number,
            }
        )
        if self._issue_error is not None:
            raise self._issue_error
        return self._issue_observation

    def get_repository_issue_page(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        state: str,
        page: int,
    ) -> GitHubRepositoryIssuePage:
        raise AssertionError("get_repository_issue_page is not expected by this test")

    def get_issue_dependencies_summary(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not consult dependencies")

    def get_repository_branch(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E5 seam must not observe branches")

    def validate_user_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("the E5 seam must not compose user-write validation")


def _fake_github(pool: Any, *, issue_observation: GitHubIssueObservation | None = None) -> Any:
    return FakeGitHubAppClient(
        pool=cast(FakePool, pool),
        issue_observation=issue_observation,
    )


def _event_types(conn: ScriptedConnection) -> list[str]:
    types: list[str] = []
    for sql, params in conn.executed:
        if _EVENT_INSERT(sql, None):
            assert params is not None
            types.append(cast(str, params[2]))
    return types


def _event_params_of_type(conn: ScriptedConnection, event_type: str) -> list[tuple[Any, ...]]:
    matched: list[tuple[Any, ...]] = []
    for sql, params in conn.executed:
        if _EVENT_INSERT(sql, None) and params is not None and params[2] == event_type:
            matched.append(params)
    return matched


def _count(conn: ScriptedConnection, predicate: _Predicate) -> int:
    return sum(1 for sql, _params in conn.executed if predicate(sql, None))


def _accepted_iteration(
    iteration_id: Any = _ITERATION_1_ID, *, number: int = 1, plan_revision_id: Any = _REVISION_1_ID
) -> tuple[Any, ...]:
    return _iteration_row(
        iteration_id=iteration_id,
        number=number,
        plan_revision_id=plan_revision_id,
        outcome="accepted",
        summary="Looks good",
        findings=[],
        decided_at=_OBSERVED,
    )


def _changes_iteration(
    iteration_id: Any = _ITERATION_2_ID, *, number: int = 2, plan_revision_id: Any = _REVISION_1_ID
) -> tuple[Any, ...]:
    return _iteration_row(
        iteration_id=iteration_id,
        number=number,
        plan_revision_id=plan_revision_id,
        outcome="changes_requested",
        summary="Needs another pass",
        findings=[{"summary": "Clarify the retry loop", "details": "Explain the backoff path."}],
        decided_at=_OBSERVED,
    )


# --- scripted sequences (in service call order) ---------------------------------


def _script_repeating_reads(conn: ScriptedConnection) -> None:
    """Same-shaped reads whose result never changes across the whole flow."""
    conn.on_repeat(_sql_has("from openorc.profiles", "for key share"), (None, None, None))
    conn.on_repeat(_sql_has("from openorc.workspaces where id"), _ws_row())
    conn.on_repeat(_EVENT_INSERT, _event_row())


def _script_b3_reconciliation(
    conn: ScriptedConnection,
    *,
    locked_issue_row: tuple[Any, ...] | None = None,
    updated_issue_row: tuple[Any, ...] | None = None,
) -> None:
    """The B3 route resolution, locked reconcile read, and optional update."""
    conn.on(_REPO_READ, _repository_row())
    conn.on(_INSTALLATION_READ, _installation_row())
    conn.on(_REPO_READ_LOCKED, _repository_row())
    # The evidence write phase's currentness probe (issue #610): the parent
    # Task row locked by the same lock archival takes — not archived here.
    conn.on_repeat(
        _sql_has("select archived_at is not null from openorc.tasks"),
        (False,),
    )
    conn.on(_ISSUE_READ_LOCKED, locked_issue_row if locked_issue_row is not None else _issue_row())
    conn.on(_ISSUE_UPDATE, (_TASK_ID, False))


def _script_presentation(
    conn: ScriptedConnection,
    *,
    task_row: tuple[Any, ...],
    revision_row: tuple[Any, ...],
    iterations: list[tuple[Any, ...]],
    loops: list[tuple[Any, ...]] | None = None,
    gate_row: tuple[Any, ...] | None = None,
    installed_task_row: tuple[Any, ...] | None = None,
    waiting_task_row: tuple[Any, ...] | None = None,
    issue_row: tuple[Any, ...] | None = None,
    record_identity: bool = False,
) -> None:
    """The three-phase gate-presentation composition in call order.

    ``waiting_task_row=None`` scripts the E3c shape (the Task is already
    ``waiting_for_owner`` and no status write may happen); any unexpected
    extra statement fails the script with a handler-miss assertion.
    ``record_identity`` scripts the Phase-A attribution reads of an
    evidence-threaded invocation (both accepted shapes record the same
    presentation identity, issue #507).
    """
    _script_repeating_reads(conn)
    # --- Phase A: admission and the baseline context. ---
    conn.on(_TASK_READ, task_row)  # workspace guard task read
    conn.on(_TASK_READ_LOCKED, task_row)  # get_task_for_update
    conn.on(_TASK_READ, task_row)  # require_current_task
    if record_identity:
        conn.on(_LOOPS_LIST, [_loop_row()] if loops is None else loops)
        conn.on(_LOOP_READ_LOCKED, _loop_row())
        conn.on(_REVISION_READ, revision_row)
        conn.on(_ITERATIONS_LIST, iterations)
    # --- Phase B: the fresh B3 reconciliation (no transaction open). ---
    _script_b3_reconciliation(conn, locked_issue_row=issue_row)
    # --- Phase C: the presentation transaction. ---
    conn.on(_TASK_READ, task_row)  # workspace guard task read
    conn.on(_TASK_READ_LOCKED, task_row)  # get_task_for_update
    conn.on(_TASK_READ, task_row)  # require_current_task
    conn.on(_ISSUE_FIND, issue_row if issue_row is not None else _issue_row())
    conn.on(_REVISION_READ, revision_row)  # require_current_plan_revision
    conn.on(_LOOPS_LIST, [_loop_row()] if loops is None else loops)
    conn.on(_LOOP_READ_LOCKED, _loop_row())
    conn.on(_ITERATIONS_LIST, iterations)
    conn.on(_GATES_INSERT, gate_row if gate_row is not None else _gate_row())
    conn.on(
        _TASK_GATE_WRITE,
        installed_task_row
        if installed_task_row is not None
        else _task_row(status="waiting_for_owner", state_token=_TOKEN_2, gate_id=_GATE_1_ID),
    )
    if waiting_task_row is not None:
        conn.on(_STATUS_UPDATE, waiting_task_row)


def _script_open_drift_block(
    conn: ScriptedConnection,
    *,
    task_row: tuple[Any, ...] | None = None,
) -> None:
    """The three-phase composition ending in the shared drift block, in order."""
    _script_repeating_reads(conn)
    drifting = task_row if task_row is not None else _task_row()
    # --- Phase A: admission and the baseline context. ---
    conn.on(_TASK_READ, drifting)
    conn.on(_TASK_READ_LOCKED, drifting)
    conn.on(_TASK_READ, drifting)
    # --- Phase B: the B3 reconciliation writes the drifted fingerprint. ---
    _script_b3_reconciliation(
        conn,
        locked_issue_row=_issue_row(fingerprint=_FINGERPRINT),
        updated_issue_row=_issue_row(fingerprint=_DRIFTED_FINGERPRINT),
    )
    # --- The shared atomic drift-block composition. ---
    conn.on(_TASK_READ_LOCKED, drifting)
    conn.on(_TASK_READ, drifting)
    conn.on(_ISSUE_FIND, _issue_row(fingerprint=_DRIFTED_FINGERPRINT))
    conn.on(_TASK_READ_LOCKED, drifting)  # the installer's locked re-read
    conn.on(_TASK_READ, drifting)  # the installer's currentness re-proof
    conn.on(_BLOCK_INSERT, _block_row())
    conn.on(_GATES_INSERT, _drift_gate_row())
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="blocked", state_token=_TOKEN_2, gate_id=_DRIFT_GATE_ID),
    )


def _script_approval(
    conn: ScriptedConnection,
    *,
    task_row: tuple[Any, ...] | None = None,
    gate_row: tuple[Any, ...] | None = None,
    revision_row: tuple[Any, ...] | None = None,
    iterations: list[tuple[Any, ...]] | None = None,
    loops: list[tuple[Any, ...]] | None = None,
    fail_loop_close: bool = False,
) -> None:
    """The Owner approval transaction in call order."""
    _script_repeating_reads(conn)
    waiting = (
        task_row
        if task_row is not None
        else _task_row(status="waiting_for_owner", gate_id=_GATE_1_ID)
    )
    gate = gate_row if gate_row is not None else _gate_row()
    conn.on(_TASK_READ, waiting)  # workspace guard task read
    conn.on(_TASK_READ_LOCKED, waiting)  # get_task_for_update
    conn.on(_TASK_READ, waiting)  # require_current_task
    conn.on(_GATE_READ, gate)  # require_current_owner_gate
    conn.on(
        _REVISION_READ,
        revision_row
        if revision_row is not None
        else _revision_row(revision_id=_REVISION_1_ID, number=1),
    )
    conn.on(_LOOPS_LIST, [_loop_row()] if loops is None else loops)
    conn.on(_LOOP_READ_LOCKED, _loop_row())
    conn.on(_ITERATIONS_LIST, iterations if iterations is not None else [_accepted_iteration()])
    conn.on(_GATE_READ, gate)  # the resolution's gate read
    conn.on(_TASK_READ_LOCKED, waiting)  # the resolution's Task row lock
    conn.on(_GATE_UPDATE, _gate_row(gate_id=_GATE_1_ID, status="approved"))
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="waiting_for_owner", state_token=_TOKEN_2, gate_id=None),
    )
    if fail_loop_close:
        conn.on(_LOOP_UPDATE, RuntimeError("forced late approval failure"))
    else:
        conn.on(_LOOP_UPDATE, _loop_row(status="closed", closed_at=_OBSERVED))
    conn.on(
        _STATUS_UPDATE,
        _task_row(status="implementing", state_token=_TOKEN_3, gate_id=None),
    )


def _script_cancellation(
    conn: ScriptedConnection,
    *,
    task_row: tuple[Any, ...] | None = None,
    gate_row: tuple[Any, ...] | None = None,
    fail_archive: bool = False,
) -> None:
    """The cancel-at-gate transaction in call order."""
    _script_repeating_reads(conn)
    waiting = (
        task_row
        if task_row is not None
        else _task_row(status="waiting_for_owner", gate_id=_GATE_1_ID)
    )
    gate = gate_row if gate_row is not None else _gate_row()
    conn.on(_TASK_READ, waiting)  # workspace guard task read
    conn.on(_TASK_READ_LOCKED, waiting)  # get_task_for_update
    conn.on(_TASK_READ, waiting)  # require_current_task
    conn.on(_INTENTS_LIST, [])  # the accounted-runtime veto reads
    conn.on(_EXECUTIONS_LIST, [])
    conn.on(_RUNTIME_REQUESTS_LIST, [])
    conn.on(_PR_READ, [])  # the veto's canonical-PR read: no pull request exists
    conn.on(_SEND_CLAIMS_LIST, [])  # the veto's F2 send-claim read
    conn.on(_RESUME_INTENTS_OPEN, [])  # the veto's F8g resume-record read
    conn.on(_BOOTSTRAP_EVIDENCE_READ, [])  # the veto's planning-bootstrap read
    conn.on(_LOOPS_LIST, [])  # the veto's OPEN review-loop read
    conn.on(_CURRENT_BLOCKS_READ, [])  # the veto's current-block read: no effect
    conn.on(_GATE_READ, gate)  # require_current_owner_gate
    conn.on(_GATE_READ, gate)  # the resolution's gate read
    conn.on(_TASK_READ_LOCKED, waiting)  # the resolution's Task row lock
    conn.on(_GATE_UPDATE, _gate_row(gate_id=_GATE_1_ID, status="cancelled"))
    conn.on(
        _TASK_GATE_WRITE,
        _task_row(status="waiting_for_owner", state_token=_TOKEN_2, gate_id=None),
    )
    conn.on(_LOOPS_LIST, [])  # no OPEN review loop to close at this gate
    if fail_archive:
        conn.on(_COMMIT_WRITE, RuntimeError("forced late cancellation failure"))
    else:
        conn.on(
            _COMMIT_WRITE,
            _task_row(
                status="waiting_for_owner",
                state_token=_TOKEN_3,
                gate_id=None,
                terminalization_outcome="cancelled",
                terminalization_origin="owner_cancelled",
                terminalization_established_at=_OBSERVED,
            ),
        )


def _open_call(
    pool: DatabasePool,
    github: Any | None = None,
    *,
    expected_state_token: Any = _STATE_TOKEN,
    attempt_evidence: Any = None,
) -> Any:
    return open_implementation_authorization(
        pool,
        github if github is not None else _fake_github(pool),
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        expected_state_token=expected_state_token,
        attempt_evidence=attempt_evidence,
    )


def _approve_call(pool: DatabasePool, *, expected_state_token: Any = _STATE_TOKEN) -> Any:
    return approve_implementation_authorization(
        pool,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_1_ID,
        expected_state_token=expected_state_token,
    )


class _AcceptedFinalization:
    """The wired finalization seam: accepted delivery, no in-process fallback."""

    def submit(self, *, workspace_id: Any, task_id: Any) -> Any:
        return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY


def _cancel_call(pool: DatabasePool, *, expected_state_token: Any = _STATE_TOKEN) -> Any:
    return cancel_implementation_authorization(
        pool,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        task_id=_TASK_ID,
        owner_gate_id=_GATE_1_ID,
        expected_state_token=expected_state_token,
        terminal_finalization_submission=_AcceptedFinalization(),
    )


# --- gate presentation -----------------------------------------------------------


def test_an_ordinary_acceptance_presents_the_exact_plan_gate() -> None:
    """E3b's ACCEPTED_CLEAR shape: the still-``planning`` Task gains exactly
    one pending exact-plan gate, installed current under a rotated token,
    moved to ``waiting_for_owner``, with the safe OPENORC audit facts."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning"),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration()],
        installed_task_row=_task_row(status="planning", state_token=_TOKEN_2, gate_id=_GATE_1_ID),
        waiting_task_row=_task_row(
            status="waiting_for_owner", state_token=_TOKEN_3, gate_id=_GATE_1_ID
        ),
    )

    outcome = _open_call(_pool(conn))

    assert outcome.task.status is TaskStatus.WAITING_FOR_OWNER
    assert outcome.task.state_token == _TOKEN_3
    assert outcome.task.current_owner_gate_id == _GATE_1_ID
    assert outcome.owner_gate.status is OwnerGateStatus.PENDING
    assert outcome.owner_gate.gate_type is OwnerGateType.IMPLEMENTATION_AUTHORIZATION
    assert outcome.owner_gate.plan_revision_id == _REVISION_1_ID
    assert outcome.owner_gate.decided_at is None
    assert outcome.plan_revision.id == _REVISION_1_ID
    assert outcome.review_iteration.outcome is ReviewOutcome.ACCEPTED
    assert outcome.review_iteration.plan_revision_id == _REVISION_1_ID
    assert outcome.review_loop.status is ReviewLoopStatus.OPEN
    # One new gate row, installed current; no rewrites, no loop transition.
    assert _count(conn, _GATES_INSERT) == 1
    (inserted_params,) = [params for sql, params in conn.executed if _GATES_INSERT(sql, None)]
    assert inserted_params is not None
    assert inserted_params[2] == "implementation_authorization"
    assert inserted_params[4] == _REVISION_1_ID
    assert inserted_params[5] is None and inserted_params[6] is None
    assert _count(conn, _GATE_UPDATE) == 0
    assert _count(conn, _LOOP_UPDATE) == 0
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _count(conn, _STATUS_UPDATE) == 1
    assert _event_types(conn) == ["owner_gate_created", "plan_ready"]
    (gate_event,) = _event_params_of_type(conn, "owner_gate_created")
    assert gate_event[3] == "openorc" and gate_event[4] is None
    assert gate_event[5] == "owner_gate" and gate_event[6] == _GATE_1_ID
    (ready_event,) = _event_params_of_type(conn, "plan_ready")
    assert ready_event[3] == "openorc" and ready_event[4] is None
    assert ready_event[5] == "plan_revision" and ready_event[6] == _REVISION_1_ID
    assert ready_event[7].obj == {}


def test_a_settled_acceptance_presents_the_gate_without_a_status_write() -> None:
    """E3c's SETTLED_ACCEPTED shape: the ``waiting_for_owner`` Task with the
    settled gate's pointer cleared takes the same one presentation path and
    needs no status movement — only the new current gate and its token."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="waiting_for_owner", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[
            _changes_iteration(_ITERATION_1_ID, number=1),
            _accepted_iteration(_ITERATION_2_ID, number=2),
        ],
    )

    outcome = _open_call(_pool(conn))

    assert outcome.task.status is TaskStatus.WAITING_FOR_OWNER
    assert outcome.task.state_token == _TOKEN_2
    assert outcome.task.current_owner_gate_id == _GATE_1_ID
    assert outcome.review_iteration.id == _ITERATION_2_ID
    assert outcome.review_iteration.outcome is ReviewOutcome.ACCEPTED
    assert outcome.owner_gate.plan_revision_id == _REVISION_1_ID
    assert _count(conn, _STATUS_UPDATE) == 0
    assert _count(conn, _GATES_INSERT) == 1
    assert _event_types(conn) == ["owner_gate_created", "plan_ready"]


def test_a_successful_presentation_records_the_attempt_identity_at_admission() -> None:
    """The Phase-A admission proves the accepted review's durable attribution
    identity BEFORE any GitHub I/O (issue #336): the finalized ACCEPTED
    planning iteration is the episode identity and the proven Task token is
    the recorded currentness; the successful presentation itself is
    unchanged."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning"),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration()],
        installed_task_row=_task_row(status="planning", state_token=_TOKEN_2, gate_id=_GATE_1_ID),
        waiting_task_row=_task_row(
            status="waiting_for_owner", state_token=_TOKEN_3, gate_id=_GATE_1_ID
        ),
        record_identity=True,
    )
    evidence = InvocationAttemptEvidence()

    _open_call(_pool(conn), attempt_evidence=evidence)

    identity = evidence.latest_identity
    assert identity is not None
    expected_family = (  # noqa: E501
        ImplementationAuthorizationPresentationOperation.EXACT_PLAN_IMPLEMENTATION_AUTHORIZATION_PRESENTATION
    )
    assert identity.family is expected_family
    assert identity.original_attempt_kind is OriginalAttemptKind.REVIEW_ITERATION
    assert identity.original_attempt_id == _ITERATION_1_ID
    assert identity.effect_attempt_id is None
    assert identity.phase == "implementation_authorization_presentation"
    assert evidence.current_task_token == _STATE_TOKEN
    assert _count(conn, _GATES_INSERT) == 1


def test_a_settled_acceptance_records_the_same_presentation_identity() -> None:
    """The E3c settlement's committed accepted iteration roots the same
    presentation family (issue #507): the mediated acceptance is this
    family's authorized presentation subject, so a presentation failure
    after the settlement is triaged instead of stranding the accepted plan
    without its next gate."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="waiting_for_owner", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[
            _changes_iteration(_ITERATION_1_ID, number=1),
            _accepted_iteration(_ITERATION_2_ID, number=2),
        ],
        record_identity=True,
    )
    evidence = InvocationAttemptEvidence()

    _open_call(_pool(conn), attempt_evidence=evidence)

    identity = evidence.latest_identity
    assert identity is not None
    assert identity.original_attempt_kind is OriginalAttemptKind.REVIEW_ITERATION
    assert identity.original_attempt_id == _ITERATION_2_ID
    assert evidence.current_task_token == _STATE_TOKEN
    assert _count(conn, _GATES_INSERT) == 1
    assert _count(conn, _STATUS_UPDATE) == 0


def test_an_attributed_access_condition_becomes_the_applicable_operational_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue #507: at this authorized, positively attributed reconciliation
    boundary the GitHub integration's normalized access condition is an
    operational failure of the presentation attempt, never a semantic
    authorization refusal — re-raised as the applicable external-operation
    vocabulary with the typed original chained as evidence, so the F5b
    coordinator triages it. The accepted plan and settled receipt are
    preserved; the drift block, stale, and genuine authorization refusals
    keep their plain typed outcomes."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="waiting_for_owner", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration(_ITERATION_2_ID, number=2)],
        record_identity=True,
    )
    evidence = InvocationAttemptEvidence()

    def _access_lost(*args: Any, **kwargs: Any) -> Any:
        raise AuthorizationError("the addressed repository is not accessible")

    monkeypatch.setattr(
        task_implementation_authorization, "reconcile_current_task_issue", _access_lost
    )

    with pytest.raises(ExternalOperationFailedError) as excinfo:
        _open_call(_pool(conn), attempt_evidence=evidence)

    assert isinstance(excinfo.value.__cause__, AuthorizationError)
    # The identity was recorded strictly before the external read, so the
    # failure is triageable under the presentation's own family.
    assert evidence.latest_identity is not None
    assert evidence.latest_identity.original_attempt_id == _ITERATION_2_ID
    assert _count(conn, _GATES_INSERT) == 0


def test_an_unattributed_access_condition_keeps_its_plain_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without positive attribution the GitHub integration access condition
    keeps its plain typed refusal — never converted into an operational
    failure."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="waiting_for_owner", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration(_ITERATION_2_ID, number=2)],
    )

    def _access_lost(*args: Any, **kwargs: Any) -> Any:
        raise AuthorizationError("the addressed repository is not accessible")

    monkeypatch.setattr(
        task_implementation_authorization, "reconcile_current_task_issue", _access_lost
    )

    with pytest.raises(AuthorizationError):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_a_second_presentation_cannot_duplicate_the_current_gate() -> None:
    """A raced or repeated presentation against a Task that already carries
    a current gate is a conflict that installs nothing."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    waiting = _task_row(status="waiting_for_owner", gate_id=_GATE_1_ID)
    conn.on(_TASK_READ, waiting)
    conn.on(_TASK_READ_LOCKED, waiting)
    conn.on(_TASK_READ, waiting)

    with pytest.raises(ConflictError, match="current owner gate"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0
    assert _event_types(conn) == []


def test_a_stale_presentation_token_applies_nothing() -> None:
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    moved = _task_row(state_token=_TOKEN_3, gate_id=None)
    conn.on(_TASK_READ, moved)
    conn.on(_TASK_READ_LOCKED, moved)
    conn.on(_TASK_READ, moved)

    with pytest.raises(StaleOperationError):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0
    assert _event_types(conn) == []


def test_a_wrong_pregate_state_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    implementing = _task_row(status="implementing", gate_id=None)
    conn.on(_TASK_READ, implementing)
    conn.on(_TASK_READ_LOCKED, implementing)
    conn.on(_TASK_READ, implementing)

    with pytest.raises(ConflictError, match="pre-gate planning state"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0
    assert _event_types(conn) == []


def test_a_task_without_a_current_plan_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    unplanned = _task_row(status="planning", current_plan_revision_id=None, gate_id=None)
    # --- Phase A: admission and the baseline context. ---
    conn.on(_TASK_READ, unplanned)
    conn.on(_TASK_READ_LOCKED, unplanned)
    conn.on(_TASK_READ, unplanned)
    # --- Phase B: the fresh B3 reconciliation precedes the Phase-C refusal. ---
    _script_b3_reconciliation(conn)
    # --- Phase C: the presentation transaction refuses before any write. ---
    conn.on(_TASK_READ, unplanned)
    conn.on(_TASK_READ_LOCKED, unplanned)
    conn.on(_TASK_READ, unplanned)
    conn.on(_ISSUE_FIND, _issue_row())
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(ConflictError, match="no current plan revision"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_a_confirmed_drift_blocks_atomically_with_the_exceptional_issue_change_gate() -> None:
    """A confirmed requirements change at the E5 boundary takes the one shared
    atomic drift-block path: the ``github_source_changed`` TaskBlock, its
    pending Level 3-selected ``GITHUB_ISSUE_CHANGE`` gate, the guarded
    ``planning → blocked`` transition, and the two audits — and no E5 gate,
    no plan-ready audit, and no approval presentation."""
    conn = ScriptedConnection()
    _script_open_drift_block(conn)
    github = _fake_github(_pool(conn), issue_observation=_issue_observation(title="Found a bug v2"))
    with pytest.raises(ConflictError) as excinfo:
        _open_call(_pool(conn), github)
    assert _count(conn, _BLOCK_INSERT) == 1
    (block_params,) = [params for sql, params in conn.executed if _BLOCK_INSERT(sql, None)]
    assert block_params is not None
    assert block_params[2] == "github_source_changed"
    block_context = getattr(block_params[3], "obj", block_params[3])
    assert block_context == {
        "github_issue_id": _GITHUB_ISSUE_ID,
        "expected_fingerprint": _FINGERPRINT,
        "observed_fingerprint": _DRIFTED_FINGERPRINT,
    }
    assert _count(conn, _GATES_INSERT) == 1
    (gate_params,) = [params for sql, params in conn.executed if _GATES_INSERT(sql, None)]
    assert gate_params is not None
    assert gate_params[2] == "github_issue_change"
    assert gate_params[3] == "pending"
    assert _count(conn, _TASK_GATE_WRITE) == 1
    (write_params,) = [params for sql, params in conn.executed if _TASK_GATE_WRITE(sql, None)]
    assert write_params is not None
    # The guarded composition: the new gate pointer, the caller's expected
    # token, the locked planning status, and the NULL-safe absent pointer.
    assert write_params[0] == _DRIFT_GATE_ID
    assert write_params[2] == _STATE_TOKEN
    assert write_params[3] == "planning"
    assert write_params[4] is None
    assert _count(conn, _REVISION_READ) == 0
    assert _event_types(conn) == ["task_blocked", "owner_gate_created"]
    assert excinfo is not None


def test_a_closed_source_issue_does_not_veto_the_presentation() -> None:
    """Issue closure alone is neither a requirements change nor an E5 veto:
    the shared comparison policy compares the requirements fingerprint only
    (openness is checked where each boundary's own approval conditions and
    the merge seam place it)."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration()],
        issue_row=_issue_row(state="closed"),
    )
    github = _fake_github(_pool(conn), issue_observation=_issue_observation(state="closed"))
    result = _open_call(_pool(conn), github)
    assert result.owner_gate.gate_type is OwnerGateType.IMPLEMENTATION_AUTHORIZATION
    assert result.task.status is TaskStatus.WAITING_FOR_OWNER
    assert _count(conn, _BLOCK_INSERT) == 0
    assert _event_types(conn)[-2:] == ["owner_gate_created", "plan_ready"]


def test_a_stable_identity_mismatch_refuses_without_drift() -> None:
    """A reused issue number resolving to a different stable identity is a
    typed fail-closed conflict that fabricates no drift and no block."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration()],
        issue_row=_issue_row(github_issue_id=999),
    )
    github = _fake_github(_pool(conn), issue_observation=_issue_observation(github_issue_id=999))
    with pytest.raises(ConflictError):
        _open_call(_pool(conn), github)
    assert _count(conn, _BLOCK_INSERT) == 0
    assert _count(conn, _GATES_INSERT) == 0
    assert _event_types(conn) == []


def test_a_retired_gate_change_request_refuses_a_new_presentation() -> None:
    """The #219 handoff state: the latest adjudicating review is the change
    request that retired the former gate — no accepted clearance exists."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration(), _changes_iteration()],
    )
    # Never reached: the presentation fails closed on the clearance check.
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(ConflictError, match="change request"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0
    assert _event_types(conn) == []


def test_a_distinct_new_acceptance_earns_its_own_gate() -> None:
    """After E2 produces revision 2 and the Reviewer accepts it, the NEW
    revision earns its own NEW gate; the retired gate's pending history is
    never rewritten."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(
            status="planning", current_plan_revision_id=_REVISION_2_ID, gate_id=None
        ),
        revision_row=_revision_row(revision_id=_REVISION_2_ID, number=2),
        iterations=[
            _accepted_iteration(),
            _changes_iteration(),
            _accepted_iteration(_ITERATION_3_ID, number=3, plan_revision_id=_REVISION_2_ID),
        ],
        gate_row=_gate_row(gate_id=_GATE_1_ID, plan_revision_id=_REVISION_2_ID),
        installed_task_row=_task_row(status="planning", state_token=_TOKEN_2, gate_id=_GATE_1_ID),
        waiting_task_row=_task_row(
            status="waiting_for_owner", state_token=_TOKEN_3, gate_id=_GATE_1_ID
        ),
    )

    outcome = _open_call(_pool(conn))

    assert outcome.owner_gate.plan_revision_id == _REVISION_2_ID
    (inserted_params,) = [params for sql, params in conn.executed if _GATES_INSERT(sql, None)]
    assert inserted_params is not None
    assert inserted_params[4] == _REVISION_2_ID
    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == ["owner_gate_created", "plan_ready"]


def test_an_unresolved_newest_attempt_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[
            _accepted_iteration(),
            _iteration_row(iteration_id=_ITERATION_2_ID, number=2),
        ],
    )
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(ConflictError, match="unresolved"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_an_acceptance_on_a_moved_plan_refuses_presentation() -> None:
    """An earlier acceptance bound to a superseded revision is stale
    clearance, never reconstructable authority for the current plan."""
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(
            status="planning", current_plan_revision_id=_REVISION_2_ID, gate_id=None
        ),
        revision_row=_revision_row(revision_id=_REVISION_2_ID, number=2),
        iterations=[_accepted_iteration(number=1, plan_revision_id=_REVISION_1_ID)],
    )
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(StaleOperationError, match="clearance is stale"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_cross_scope_iteration_history_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[
            _iteration_row(
                iteration_id=_ITERATION_1_ID,
                number=1,
                workspace_id=uuid.uuid4(),
                outcome="accepted",
                summary="Looks good",
                findings=[],
                decided_at=_OBSERVED,
            )
        ],
    )
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(ConflictError, match="cross-scope"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_a_missing_open_planning_loop_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1),
        iterations=[_accepted_iteration()],
        loops=[],
    )
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(StaleOperationError, match="no longer open"):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


def test_a_cross_scope_current_plan_refuses_presentation() -> None:
    conn = ScriptedConnection()
    _script_presentation(
        conn,
        task_row=_task_row(status="planning", gate_id=None),
        revision_row=_revision_row(revision_id=_REVISION_1_ID, number=1, workspace_id=uuid.uuid4()),
        iterations=[_accepted_iteration()],
    )
    conn.on(_GATES_INSERT, AssertionError("no gate may be inserted"))

    with pytest.raises(NotFoundError):
        _open_call(_pool(conn))

    assert _count(conn, _GATES_INSERT) == 0


# --- Owner approval ---------------------------------------------------------------


def test_owner_approval_is_the_irreversible_planning_boundary() -> None:
    """The exact pending gate resolves APPROVED with OWNER provenance, the
    still-OPEN planning loop closes once, the Task moves to ``implementing``
    under a rotated token, and the resolution + authorization audit facts
    record in the same composition."""
    conn = ScriptedConnection()
    _script_approval(conn)

    outcome = _approve_call(_pool(conn))

    assert outcome.task.status is TaskStatus.IMPLEMENTING
    assert outcome.task.state_token == _TOKEN_3
    assert outcome.task.current_owner_gate_id is None
    assert outcome.owner_gate.status is OwnerGateStatus.APPROVED
    assert outcome.owner_gate.decided_at == _OBSERVED
    assert outcome.owner_gate.plan_revision_id == _REVISION_1_ID
    assert outcome.plan_revision.id == _REVISION_1_ID
    assert outcome.review_iteration.outcome is ReviewOutcome.ACCEPTED
    assert outcome.review_loop.status is ReviewLoopStatus.CLOSED
    assert outcome.review_loop.closed_at == _OBSERVED
    assert _count(conn, _GATES_INSERT) == 0
    assert _count(conn, _GATE_UPDATE) == 1
    assert _count(conn, _LOOP_UPDATE) == 1
    assert _count(conn, _COMMIT_WRITE) == 0
    (gate_update_params,) = [params for sql, params in conn.executed if _GATE_UPDATE(sql, None)]
    assert gate_update_params is not None
    assert gate_update_params[0] == "approved"
    assert _event_types(conn) == ["owner_gate_resolved", "implementation_authorized"]
    (resolved_event,) = _event_params_of_type(conn, "owner_gate_resolved")
    assert resolved_event[3] == "owner" and resolved_event[4] == str(_OWNER_PROFILE_ID)
    assert resolved_event[5] == "owner_gate" and resolved_event[6] == _GATE_1_ID
    assert resolved_event[7].obj == {"outcome": "approved"}
    (authorized_event,) = _event_params_of_type(conn, "implementation_authorized")
    assert authorized_event[3] == "owner" and authorized_event[4] == str(_OWNER_PROFILE_ID)
    assert authorized_event[5] == "plan_revision" and authorized_event[6] == _REVISION_1_ID
    assert authorized_event[7].obj == {}


def test_approval_replay_after_success_is_stale() -> None:
    """A worker crash after a committed approval cannot cause a second one:
    the post-write durable state (rotated token, cleared pointer) makes the
    replay a stale operation that applies nothing."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    authorized = _task_row(status="implementing", state_token=_TOKEN_3, gate_id=None)
    conn.on(_TASK_READ, authorized)
    conn.on(_TASK_READ_LOCKED, authorized)
    conn.on(_TASK_READ, authorized)

    with pytest.raises(StaleOperationError):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_retired_gate() -> None:
    """A #219-handoff-retired G1 (pointer cleared, gate pending as history)
    is never approvable."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    retired = _task_row(status="waiting_for_owner", gate_id=None)
    conn.on(_TASK_READ, retired)
    conn.on(_TASK_READ_LOCKED, retired)
    conn.on(_TASK_READ, retired)
    conn.on(_GATE_READ, _gate_row())  # the pending gate history still exists

    with pytest.raises(StaleOperationError, match="current gate"):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_switched_plan() -> None:
    conn = ScriptedConnection()
    _script_approval(
        conn,
        revision_row=_revision_row(revision_id=_REVISION_2_ID, number=2),
    )

    with pytest.raises(StaleOperationError, match="no longer the task's current revision"):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_closed_loop() -> None:
    conn = ScriptedConnection()
    _script_approval(conn, loops=[])

    with pytest.raises(StaleOperationError, match="no longer open"):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_newer_change_request() -> None:
    conn = ScriptedConnection()
    _script_approval(conn, iterations=[_accepted_iteration(), _changes_iteration()])

    with pytest.raises(ConflictError, match="change request"):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_non_implementation_gate() -> None:
    conn = ScriptedConnection()
    _script_approval(
        conn,
        gate_row=_gate_row(gate_id=_GATE_1_ID, gate_type="review_resolution"),
    )

    with pytest.raises(ConflictError, match="not an implementation"):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_approval_refuses_a_missing_gate() -> None:
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    waiting = _task_row(status="waiting_for_owner", gate_id=_GATE_1_ID)
    conn.on(_TASK_READ, waiting)
    conn.on(_TASK_READ_LOCKED, waiting)
    conn.on(_TASK_READ, waiting)
    conn.on(_GATE_READ, None)

    with pytest.raises(NotFoundError):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0


def test_a_forced_late_approval_failure_leaves_no_partial_facts() -> None:
    """A failure after the gate resolution applies nothing durable: no loop
    closure, no status write, and no audit event would commit in a real
    transaction."""
    conn = ScriptedConnection()
    _script_approval(conn, fail_loop_close=True)

    with pytest.raises(RuntimeError, match="forced late approval failure"):
        _approve_call(_pool(conn))

    assert _event_types(conn) == []
    assert _count(conn, _STATUS_UPDATE) == 0
    assert _count(conn, _COMMIT_WRITE) == 0


# --- Owner cancel at the pending gate ----------------------------------------------


def test_owner_cancel_resolves_the_gate_and_archives_atomically() -> None:
    """Cancellation is a terminal Task outcome: the exact pending gate
    resolves CANCELLED with truthful OWNER provenance (never REJECTED) and
    the Task archives CANCELLED with its safe OWNER event — one
    composition, no gate insert, no loop transition, no status write."""
    conn = ScriptedConnection()
    _script_cancellation(conn)

    outcome = _cancel_call(_pool(conn))

    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.task.archived_at is None  # archival belongs to the finalizer
    assert outcome.task.state_token == _TOKEN_3
    assert outcome.task.current_owner_gate_id is None
    assert outcome.owner_gate.status is OwnerGateStatus.CANCELLED
    assert outcome.owner_gate.decided_at == _OBSERVED
    assert _count(conn, _GATES_INSERT) == 0
    assert _count(conn, _GATE_UPDATE) == 1
    assert _count(conn, _COMMIT_WRITE) == 1
    assert _count(conn, _STATUS_UPDATE) == 0
    assert _count(conn, _LOOP_UPDATE) == 0
    (gate_update_params,) = [params for sql, params in conn.executed if _GATE_UPDATE(sql, None)]
    assert gate_update_params is not None
    assert gate_update_params[0] == "cancelled"
    assert _event_types(conn) == ["owner_gate_resolved"]
    (resolved_event,) = _event_params_of_type(conn, "owner_gate_resolved")
    assert resolved_event[3] == "owner" and resolved_event[4] == str(_OWNER_PROFILE_ID)
    assert resolved_event[6] == _GATE_1_ID
    assert resolved_event[7].obj == {"outcome": "cancelled"}
    assert _event_params_of_type(conn, "task_cancelled") == []  # finalizer-owned


def test_approval_after_cancellation_is_stale() -> None:
    """An exact pending gate cannot survive its Task's cancellation: the
    archived terminal Task under a rotated token makes any later approval a
    stale operation that applies nothing."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    cancelled = _task_row(status="cancelled", state_token=_TOKEN_3, gate_id=None, archived=True)
    conn.on(_TASK_READ, cancelled)
    conn.on(_TASK_READ_LOCKED, cancelled)
    conn.on(_TASK_READ, cancelled)

    with pytest.raises(StaleOperationError):
        _approve_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _event_types(conn) == []


def test_a_forced_late_cancellation_failure_leaves_no_partial_facts() -> None:
    conn = ScriptedConnection()
    _script_cancellation(conn, fail_archive=True)

    with pytest.raises(RuntimeError, match="forced late cancellation failure"):
        _cancel_call(_pool(conn))

    # The resolved-gate event rode the failed transaction and would roll
    # back with it in a real database; the archival statement was the
    # scripted failure point, and the terminal event never happened.
    assert _event_types(conn) == ["owner_gate_resolved"]
    assert _event_params_of_type(conn, "task_cancelled") == []
    assert _count(conn, _COMMIT_WRITE) == 1


def test_cancel_refuses_a_stale_token() -> None:
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    moved = _task_row(status="waiting_for_owner", state_token=_TOKEN_3, gate_id=_GATE_1_ID)
    conn.on(_TASK_READ, moved)
    conn.on(_TASK_READ_LOCKED, moved)
    conn.on(_TASK_READ, moved)

    with pytest.raises(StaleOperationError):
        _cancel_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_cancel_refuses_a_non_implementation_gate() -> None:
    conn = ScriptedConnection()
    _script_cancellation(
        conn,
        gate_row=_gate_row(gate_id=_GATE_1_ID, gate_type="review_resolution"),
    )

    with pytest.raises(ConflictError, match="only the current implementation"):
        _cancel_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


def test_cancel_refuses_a_gate_that_lost_currency() -> None:
    """A #219-handoff-retired gate (pointer cleared) is not cancellable
    through this seam; it stays pending history untouched."""
    conn = ScriptedConnection()
    _script_repeating_reads(conn)
    retired = _task_row(status="waiting_for_owner", gate_id=None)
    conn.on(_TASK_READ, retired)
    conn.on(_TASK_READ_LOCKED, retired)
    conn.on(_TASK_READ, retired)
    conn.on(_INTENTS_LIST, [])  # the accounted-runtime veto reads
    conn.on(_EXECUTIONS_LIST, [])
    conn.on(_RUNTIME_REQUESTS_LIST, [])
    conn.on(_PR_READ, [])  # the veto's canonical-PR read: no pull request exists
    conn.on(_SEND_CLAIMS_LIST, [])  # the veto's F2 send-claim read
    conn.on(_RESUME_INTENTS_OPEN, [])  # the veto's F8g resume-record read
    conn.on(_BOOTSTRAP_EVIDENCE_READ, [])  # the veto's planning-bootstrap read
    conn.on(_LOOPS_LIST, [])  # the veto's OPEN review-loop read
    conn.on(_CURRENT_BLOCKS_READ, [])  # the veto's current-block read
    conn.on(_GATE_READ, _gate_row())

    with pytest.raises(StaleOperationError, match="current gate"):
        _cancel_call(_pool(conn))

    assert _count(conn, _GATE_UPDATE) == 0
    assert _count(conn, _COMMIT_WRITE) == 0
    assert _event_types(conn) == []


# --- command validation ------------------------------------------------------------


def test_malformed_commands_fail_before_any_state_is_touched() -> None:
    conn = ScriptedConnection()

    with pytest.raises(InvalidCommandError):
        open_implementation_authorization(
            _pool(conn),
            _fake_github(_pool(conn)),
            profile_id="not-a-uuid",  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            expected_state_token=_STATE_TOKEN,
        )
    with pytest.raises(InvalidCommandError):
        approve_implementation_authorization(
            _pool(conn),
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=None,  # type: ignore[arg-type]
            expected_state_token=_STATE_TOKEN,
        )
    with pytest.raises(InvalidCommandError):
        cancel_implementation_authorization(
            _pool(conn),
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            task_id=_TASK_ID,
            owner_gate_id=_GATE_1_ID,
            expected_state_token="nope",  # type: ignore[arg-type]
        )

    assert conn.executed == []
