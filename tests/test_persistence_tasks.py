"""Deterministic mapping tests for the Task repositories.

The ordinary suite cannot execute Postgres; these tests use canned rows and a
fake pool/connection seam (mirroring the connection/ownership mapping fakes)
to prove row-to-domain-object mapping, UTC normalization at the persistence
boundary, parameterization, and the conditional-mutation contracts:
``update_task_status`` is nonterminal-only and raises before any SQL,
``archive_task`` is the exclusive terminal path stamping ``archived_at``, and
every authoritative mutation is conditional on ``expected_state_token`` while
rotating the token in the same statement. Database constraint behavior is
proven against a real database by the integration-marked suite.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, cast

import pytest

from openorc.domain.tasks import TaskDomainError, TaskStatus, TaskTerminalCause
from openorc.persistence.pool import DatabasePool
from openorc.persistence.tasks import (
    acknowledge_source_requirements_fingerprint,
    archive_task,
    bind_canonical_branch,
    block_task_with_exceptional_gate,
    claim_task_planning_bootstrap,
    create_task,
    find_current_task_by_branch,
    find_current_task_for_issue,
    get_task,
    get_task_planning_bootstrap_claim,
    is_current_task,
    list_current_repository_tasks,
    list_issue_attempts,
    list_issue_tasks_page,
    list_queued_tasks,
    list_workspace_tasks,
    list_workspace_tasks_page,
    lock_workspace_task_arbitration,
    restore_blocked_task_status,
    set_current_owner_gate,
    update_task_status,
)
from tests.fakes.task_rows import task_row


class FakeCursor:
    """Returns one canned row (and optional canned rows), like a psycopg cursor."""

    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None) -> None:
        self._row = row
        self._rows = rows if rows is not None else ([] if row is None else [row])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class FakeConnection:
    """Records executed SQL and returns canned rows."""

    def __init__(
        self,
        row: tuple[Any, ...] | None = None,
        rows: list[tuple[Any, ...]] | None = None,
    ) -> None:
        self.row = row
        self.rows = rows
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        return FakeCursor(self.row, self.rows)


class FakePool:
    """Emulates psycopg_pool ConnectionPool.connection() semantics."""

    def __init__(self, conn: FakeConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[FakeConnection]:
            yield self._conn

        return managed()

    def close(self) -> None:
        raise AssertionError("mapping tests never close pools")


def _observed_at() -> datetime:
    # Deliberately non-UTC offset to prove UTC normalization in mappings.
    return datetime(2026, 9, 17, 9, 30, 0, tzinfo=timezone(timedelta(hours=-5)))


def _utc_observed_at() -> datetime:
    return _observed_at().astimezone(UTC)


def _task_row(**overrides: Any) -> tuple[Any, ...]:
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "workspace_id": uuid.uuid4(),
        "repository_id": uuid.uuid4(),
        "github_issue_id": 9001,
        "github_issue_number": 42,
        "status": "ready_to_plan",
        "archived_at": None,
        "queued_at": None,
        "canonical_feature_branch": None,
        "state_token": uuid.uuid4(),
        "current_plan_revision_id": None,
        "current_owner_gate_id": None,
        "source_requirements_fingerprint": "a" * 64,
        "created_at": _observed_at(),
        "updated_at": _observed_at(),
        "terminal_cause": None,
        "authorized_task_budget_usd": None,
        "terminalization_outcome": None,
        "terminalization_origin": None,
        "terminalization_established_at": None,
        "cleanup_send_claimed_at": None,
        "cleanup_send_settled_at": None,
    }
    values.update(overrides)
    return (
        values["id"],
        values["workspace_id"],
        values["repository_id"],
        values["github_issue_id"],
        values["github_issue_number"],
        values["status"],
        values["archived_at"],
        values["canonical_feature_branch"],
        values["state_token"],
        values["current_plan_revision_id"],
        values["current_owner_gate_id"],
        values["source_requirements_fingerprint"],
        values["queued_at"],
        values["created_at"],
        values["updated_at"],
        values["terminal_cause"],
        values["authorized_task_budget_usd"],
        None,
        values["terminalization_outcome"],
        values["terminalization_origin"],
        values["terminalization_established_at"],
        values["cleanup_send_claimed_at"],
        values["cleanup_send_settled_at"],
    )


def test_create_task_maps_row_and_normalizes_utc() -> None:
    # A fresh Task is created with a NULL canonical branch; binding happens
    # once later workflow logic has verified the Producer-created branch.
    row = _task_row(status="planning")
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    created = create_task(
        pool,
        workspace_id=row[1],
        repository_id=row[2],
        github_issue_id=9001,
        github_issue_number=42,
        source_requirements_fingerprint="a" * 64,
        status=TaskStatus.PLANNING,
    )

    assert created.id == row[0]
    assert created.workspace_id == row[1]
    assert created.repository_id == row[2]
    assert created.github_issue_id == 9001
    assert created.github_issue_number == 42
    assert created.status is TaskStatus.PLANNING
    assert created.archived_at is None
    assert created.canonical_feature_branch is None
    assert created.created_at == _utc_observed_at()
    assert created.created_at.utcoffset() == timedelta(0)

    sql, params = fake_conn.executed[0]
    assert "insert into openorc.tasks" in sql
    # The insert's column list never sets a canonical branch: create-NULL is
    # the contract (the RETURNING projection legitimately reads it back).
    columns = sql.split("(", 1)[1].split(")", 1)[0]
    assert (
        columns == "workspace_id, repository_id, github_issue_id, github_issue_number, "
        "status, source_requirements_fingerprint"
    )
    assert params is not None
    assert params == (row[1], row[2], 9001, 42, "planning", "a" * 64)
    # Values are parameterized, never interpolated into the SQL text.
    assert "9001" not in sql


def test_create_task_inserts_a_null_baseline_for_ready_to_plan_intake() -> None:
    # Issue discovery and explicit Owner intake create NO source baseline
    # (issue #233): the fingerprint stays NULL until a successful Owner
    # Start freezes it atomically with the ready_to_plan transition.
    row = _task_row(source_requirements_fingerprint=None)
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    created = create_task(
        pool,
        workspace_id=row[1],
        repository_id=row[2],
        github_issue_id=9001,
        github_issue_number=42,
        status=TaskStatus.READY_TO_PLAN,
    )

    assert created.status is TaskStatus.READY_TO_PLAN
    assert created.source_requirements_fingerprint is None
    sql, params = fake_conn.executed[0]
    assert params is not None
    assert params == (row[1], row[2], 9001, 42, "ready_to_plan", None)


def test_create_task_rejects_terminal_status_before_any_sql() -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="terminal"):
        create_task(
            pool,
            workspace_id=uuid.uuid4(),
            repository_id=uuid.uuid4(),
            github_issue_id=1,
            github_issue_number=1,
            source_requirements_fingerprint="a" * 64,
            status=TaskStatus.CANCELLED,
        )
    assert fake_conn.executed == []

    with pytest.raises(TaskDomainError, match="terminal"):
        create_task(
            pool,
            workspace_id=uuid.uuid4(),
            repository_id=uuid.uuid4(),
            github_issue_id=1,
            github_issue_number=1,
            source_requirements_fingerprint="a" * 64,
            status=TaskStatus.COMPLETED,
        )
    assert fake_conn.executed == []


def test_get_task_maps_row_or_none() -> None:
    row = _task_row()
    found = get_task(cast(DatabasePool, FakePool(FakeConnection(row))), row[0])
    assert found is not None
    assert found.id == row[0]
    assert found.state_token == row[8]
    assert get_task(cast(DatabasePool, FakePool(FakeConnection(None))), row[0]) is None


def test_list_workspace_tasks_builds_one_valid_where_clause() -> None:
    # Construction guard: both paths must produce exactly one WHERE clause
    # (a predicate appended after the workspace condition would emit
    # "... where archived_at is null where workspace_id = %s", which is
    # invalid SQL the fake cannot catch by substring assertions alone).
    rows = [_task_row(), _task_row()]
    fake_conn = FakeConnection(None, rows)
    pool = cast(DatabasePool, FakePool(fake_conn))

    listed = list_workspace_tasks(pool, workspace_id=rows[0][1])
    assert [task.id for task in listed] == [rows[0][0], rows[1][0]]
    sql, params = fake_conn.executed[0]
    assert sql.count(" where ") == 1
    assert "where workspace_id = %s" in sql
    # The active-only filter narrows the workspace condition, never opens a
    # second WHERE clause.
    assert "and archived_at is null" in sql
    assert sql.index("where workspace_id") < sql.index("and archived_at is null")
    assert params == (rows[0][1],)

    all_tasks = list_workspace_tasks(pool, workspace_id=rows[0][1], include_archived=True)
    assert [task.id for task in all_tasks] == [rows[0][0], rows[1][0]]
    sql, _ = fake_conn.executed[1]
    assert sql.count(" where ") == 1
    assert "where workspace_id = %s" in sql
    assert "archived_at is null" not in sql


def test_list_issue_attempts_and_current_resolution_queries() -> None:
    rows = [_task_row(), _task_row(status="cancelled", archived_at=_observed_at())]
    fake_conn = FakeConnection(None, rows)
    pool = cast(DatabasePool, FakePool(fake_conn))

    attempts = list_issue_attempts(pool, repository_id=rows[0][2], github_issue_id=9001)
    assert [task.id for task in attempts] == [rows[0][0], rows[1][0]]
    sql, params = fake_conn.executed[0]
    assert "repository_id = %s and github_issue_id = %s" in sql
    assert params == (rows[0][2], 9001)

    fake_conn = FakeConnection(rows[0])
    current = find_current_task_for_issue(
        cast(DatabasePool, FakePool(fake_conn)),
        repository_id=rows[0][2],
        github_issue_id=9001,
    )
    assert current is not None and current.id == rows[0][0]
    sql, _ = fake_conn.executed[0]
    assert "and archived_at is null" in sql

    fake_conn = FakeConnection(None)
    assert (
        find_current_task_for_issue(
            cast(DatabasePool, FakePool(fake_conn)),
            repository_id=rows[0][2],
            github_issue_id=9001,
        )
        is None
    )


def test_find_current_task_by_branch_uses_ownership_lookup() -> None:
    row = _task_row(canonical_feature_branch="openorc/task-42/prod")
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    owner = find_current_task_by_branch(
        pool, repository_id=row[2], canonical_feature_branch="openorc/task-42/prod"
    )
    assert owner is not None and owner.id == row[0]
    sql, params = fake_conn.executed[0]
    assert "canonical_feature_branch = %s" in sql
    assert "and archived_at is null" in sql
    assert params == (row[2], "openorc/task-42/prod")


def test_is_current_task_revalidates_the_scoped_non_archived_subject() -> None:
    # Issue #606: the ordinary-work currentness revalidation proves the
    # exact Workspace-scoped subject is still non-archived; the archival
    # test is ``archived_at IS NULL`` only, never primary status.
    row = _task_row()
    fake_conn = FakeConnection((1,))
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert is_current_task(pool, workspace_id=row[1], task_id=row[0]) is True
    sql, params = fake_conn.executed[0]
    assert "where id = %s and workspace_id = %s and archived_at is null" in sql
    assert "limit 1" in sql
    assert params == (row[0], row[1])

    # An archived attempt, a foreign-Workspace id, or an absent Task is
    # ``False`` — the caller's skip/decline observation.
    fake_conn = FakeConnection(None)
    assert (
        is_current_task(
            cast(DatabasePool, FakePool(fake_conn)), workspace_id=row[1], task_id=row[0]
        )
        is False
    )


def test_update_task_status_is_conditional_and_rotates_the_token() -> None:
    # The canned row mirrors the post-mutation row the database would return:
    # new status, freshly rotated token, queue entry cleared by the same
    # statement when the Task leaves queued.
    original_token = uuid.uuid4()
    row = _task_row(status="waiting_for_owner", state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    updated = update_task_status(
        pool,
        row[0],
        expected_state_token=original_token,
        status=TaskStatus.WAITING_FOR_OWNER,
    )

    assert updated is not None
    assert updated.status is TaskStatus.WAITING_FOR_OWNER
    assert updated.state_token != original_token
    sql, params = fake_conn.executed[0]
    # Conditional on the expected token; rotates the token atomically.
    assert "set status = %s," in sql
    assert "queued_at = case" in sql
    assert "when %s = 'queued' and status <> 'queued' then now()" in sql
    assert "when status = 'queued' and %s <> 'queued' then null" in sql
    assert "else queued_at end" in sql
    assert "where id = %s and state_token = %s and archived_at is null" in sql
    assert params == (
        "waiting_for_owner",
        # The default no-capture: the coalesce keeps any existing baseline
        # and this caller passes nothing to freeze (issue #233).
        None,
        # The default no-capture for the authorized budget: the coalesce
        # keeps any existing authorization and this caller passes nothing
        # to copy (issue #240).
        None,
        "waiting_for_owner",
        "waiting_for_owner",
        row[0],
        original_token,
    )


def test_update_task_status_captures_the_frozen_baseline_atomically() -> None:
    # The Owner Start commitment (issue #233): the freshly verified
    # requirements fingerprint is frozen by the SAME conditional,
    # token-rotating statement that transitions the Task, and the coalesce
    # capture can never rewrite an existing frozen baseline.
    # The canned row mirrors the post-mutation row the database would return:
    # the planning claim with the frozen baseline (queued_at cleared by the
    # same statement when the Task leaves queued).
    original_token = uuid.uuid4()
    row = _task_row(
        status="planning",
        source_requirements_fingerprint="b" * 64,
        state_token=uuid.uuid4(),
    )
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    updated = update_task_status(
        pool,
        row[0],
        expected_state_token=original_token,
        status=TaskStatus.PLANNING,
        capture_source_requirements_fingerprint="b" * 64,
    )

    assert updated is not None
    assert updated.status is TaskStatus.PLANNING
    sql, params = fake_conn.executed[0]
    assert "source_requirements_fingerprint = coalesce(source_requirements_fingerprint, %s)" in sql
    assert params is not None
    assert params[1] == "b" * 64


def test_update_task_status_returns_none_when_token_is_stale() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        update_task_status(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            status=TaskStatus.IMPLEMENTING,
        )
        is None
    )
    sql, _ = fake_conn.executed[0]
    assert "state_token = %s" in sql


@pytest.mark.parametrize("terminal", [TaskStatus.CANCELLED, TaskStatus.COMPLETED])
def test_update_task_status_never_accepts_terminal_statuses(terminal: TaskStatus) -> None:
    # Terminal transitions go exclusively through archive_task: a competing
    # path would either violate the CHECK constraint or bypass archival.
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="archive_task"):
        update_task_status(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            status=terminal,
        )
    assert fake_conn.executed == []


def test_archive_task_stamps_archival_and_rotates_the_token() -> None:
    # The canned row mirrors the post-mutation row: terminal status, archived
    # instant, freshly rotated token.
    original_token = uuid.uuid4()
    row = _task_row(status="cancelled", archived_at=_observed_at(), state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    archived = archive_task(
        pool,
        row[0],
        expected_state_token=original_token,
        terminal_status=TaskStatus.CANCELLED,
    )

    assert archived is not None
    assert archived.status is TaskStatus.CANCELLED
    assert archived.archived_at == _utc_observed_at()
    assert archived.state_token != original_token
    sql, params = fake_conn.executed[0]
    # One atomic statement: terminal status + archival + queue-exit clear +
    # token rotation (archival is an authorized path out of the queue).
    assert "set status = %s, archived_at = now(), queued_at = null," in sql
    assert "terminal_cause = %s" in sql
    assert "state_token = gen_random_uuid(), updated_at = now()" in sql
    assert "where id = %s and state_token = %s and archived_at is null" in sql
    assert params == ("cancelled", None, row[0], original_token)


def test_archive_task_supports_completed_outcome() -> None:
    original_token = uuid.uuid4()
    row = _task_row(status="completed", archived_at=_observed_at(), state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    archived = archive_task(
        pool,
        row[0],
        expected_state_token=original_token,
        terminal_status=TaskStatus.COMPLETED,
    )
    assert archived is not None
    assert archived.status is TaskStatus.COMPLETED
    assert archived.archived_at is not None
    assert archived.terminal_cause is None
    assert fake_conn.executed[0][1] == ("completed", None, row[0], original_token)


def test_archive_task_stamps_the_confirmed_terminal_cause() -> None:
    # The E10c terminal cause (issue #229) is stamped in the same guarded
    # archival statement and maps back onto the returned Task.
    original_token = uuid.uuid4()
    row = _task_row(
        status="cancelled",
        archived_at=_observed_at(),
        state_token=uuid.uuid4(),
        terminal_cause="pr_closed_unmerged",
    )
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    archived = archive_task(
        pool,
        row[0],
        expected_state_token=original_token,
        terminal_status=TaskStatus.CANCELLED,
        terminal_cause=TaskTerminalCause.PR_CLOSED_UNMERGED,
    )

    assert archived is not None
    assert archived.status is TaskStatus.CANCELLED
    assert archived.terminal_cause is TaskTerminalCause.PR_CLOSED_UNMERGED
    sql, params = fake_conn.executed[0]
    assert "terminal_cause = %s" in sql
    assert params == ("cancelled", "pr_closed_unmerged", row[0], original_token)


def test_archive_task_refuses_a_terminal_cause_on_a_completed_archival() -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="terminal cause"):
        archive_task(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            terminal_status=TaskStatus.COMPLETED,
            terminal_cause=TaskTerminalCause.PR_CLOSED_UNMERGED,
        )
    assert fake_conn.executed == []


@pytest.mark.parametrize("nonterminal", [TaskStatus.PLANNING, TaskStatus.BLOCKED])
def test_archive_task_requires_a_terminal_status(nonterminal: TaskStatus) -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="terminal"):
        archive_task(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            terminal_status=nonterminal,
        )
    assert fake_conn.executed == []


def test_archive_task_returns_none_when_token_is_stale() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        archive_task(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            terminal_status=TaskStatus.CANCELLED,
        )
        is None
    )


def test_bind_canonical_branch_is_conditional_and_one_time() -> None:
    # The canned row mirrors the post-mutation row: bound branch, rotated token.
    original_token = uuid.uuid4()
    row = _task_row(canonical_feature_branch="openorc/task-42/prod", state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    bound = bind_canonical_branch(
        pool,
        row[0],
        expected_state_token=original_token,
        canonical_feature_branch="openorc/task-42/prod",
    )

    assert bound is not None
    assert bound.canonical_feature_branch == "openorc/task-42/prod"
    assert bound.state_token != original_token
    sql, params = fake_conn.executed[0]
    assert (
        "set canonical_feature_branch = %s, "
        "state_token = gen_random_uuid(), updated_at = now()" in sql
    )
    # One-time binding: the update only applies while the branch is NULL, so a
    # rebinding attempt is a rejected no-op rather than a competing claim.
    assert "and canonical_feature_branch is null" in sql
    assert "where id = %s and state_token = %s and archived_at is null" in sql
    assert params == ("openorc/task-42/prod", row[0], original_token)


@pytest.mark.parametrize("branch", [None, "", "   ", "\t\n"])
def test_bind_canonical_branch_requires_a_nonblank_branch(branch: object) -> None:
    # One-time binding only: there is no release-by-NULL path — archival is
    # what releases branch ownership for future Tasks.
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="non-empty"):
        bind_canonical_branch(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            canonical_feature_branch=branch,  # type: ignore[arg-type]
        )
    assert fake_conn.executed == []


def test_bind_canonical_branch_returns_none_when_token_is_stale() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        bind_canonical_branch(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            canonical_feature_branch="openorc/task-42/prod",
        )
        is None
    )


def test_set_current_owner_gate_installs_only_when_the_pointer_is_null() -> None:
    # Normal lifecycle: a pending gate is installed while the pointer is
    # NULL, rotating the token like every other authoritative mutation.
    row = _task_row(status="waiting_for_owner")
    gate_id = uuid.uuid4()
    updated = _task_row(
        id=row[0],
        status="waiting_for_owner",
        state_token=uuid.uuid4(),
        current_owner_gate_id=gate_id,
    )
    fake_conn = FakeConnection(updated)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = set_current_owner_gate(pool, row[0], expected_state_token=row[8], owner_gate_id=gate_id)

    assert task is not None
    assert task.current_owner_gate_id == gate_id
    assert task.state_token != row[8]
    sql, params = fake_conn.executed[0]
    assert "update openorc.tasks" in sql
    assert "set current_owner_gate_id = %s" in sql
    assert "state_token = gen_random_uuid(), updated_at = now()" in sql
    assert "and current_owner_gate_id is null" in sql
    assert "and exists (select 1 from openorc.owner_gates g" in sql
    assert "g.status = 'pending'" in sql
    assert "g.task_id = tasks.id" in sql and "g.workspace_id = tasks.workspace_id" in sql
    assert params == (gate_id, row[0], row[8], gate_id)


def test_set_current_owner_gate_cannot_replace_a_current_pending_gate() -> None:
    # The NULL-guard makes a replacement attempt a rejected no-op: with a
    # current gate already installed, the UPDATE matches no row and the
    # Task (and its token) is left untouched.
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        set_current_owner_gate(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            owner_gate_id=uuid.uuid4(),
        )
        is None
    )
    assert len(fake_conn.executed) == 1  # one guarded UPDATE; no second write


def test_set_current_owner_gate_returns_none_when_token_is_stale() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        set_current_owner_gate(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            owner_gate_id=uuid.uuid4(),
        )
        is None
    )


def test_set_current_owner_gate_requires_a_uuid_gate_identity() -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="UUID"):
        set_current_owner_gate(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            owner_gate_id="not-a-uuid",  # type: ignore[arg-type]
        )
    assert fake_conn.executed == []


def test_current_repository_tasks_listing_maps_rows_deterministically() -> None:
    rows = [_task_row(), _task_row()]
    fake_conn = FakeConnection(None, rows)
    pool = cast(DatabasePool, FakePool(fake_conn))

    listed = list_current_repository_tasks(pool, workspace_id=rows[0][1], repository_id=rows[0][2])

    assert [task.id for task in listed] == [rows[0][0], rows[1][0]]
    assert all(task.archived_at is None for task in listed)
    sql, params = fake_conn.executed[0]
    # One WHERE clause; the current-work filter narrows the repository scope.
    assert sql.count(" where ") == 1
    assert "where workspace_id = %s" in sql
    assert "and repository_id = %s" in sql
    assert "and archived_at is null" in sql
    assert sql.index("where workspace_id") < sql.index("and archived_at is null")
    assert "order by github_issue_id, id" in sql
    assert params == (rows[0][1], rows[0][2])


def test_current_repository_tasks_listing_with_no_rows_returns_an_empty_list() -> None:
    fake_conn = FakeConnection(None, [])
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        list_current_repository_tasks(pool, workspace_id=uuid.uuid4(), repository_id=uuid.uuid4())
        == []
    )


def test_queued_row_maps_its_durable_queue_entry_timestamp() -> None:
    row = _task_row(status="queued", queued_at=_observed_at())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = get_task(pool, row[0])

    assert task is not None
    assert task.status is TaskStatus.QUEUED
    assert task.queued_at == _utc_observed_at()
    assert task.queued_at is not None
    assert task.queued_at.utcoffset() == timedelta(0)
    sql, _ = fake_conn.executed[0]
    assert "queued_at" in sql


def test_list_queued_tasks_is_the_workspace_scoped_fifo_page() -> None:
    rows = [
        _task_row(status="queued", queued_at=_observed_at()),
        _task_row(status="queued", queued_at=_observed_at()),
    ]
    fake_conn = FakeConnection(None, rows)
    pool = cast(DatabasePool, FakePool(fake_conn))

    listed = list_queued_tasks(pool, workspace_id=rows[0][1], limit=50)

    assert len(listed) == 2
    assert all(task.status is TaskStatus.QUEUED for task in listed)
    assert all(task.queued_at == _utc_observed_at() for task in listed)
    sql, params = fake_conn.executed[0]
    # One canonical queue order: Workspace scope, queued only, durable key.
    assert "where workspace_id = %s and status = 'queued'" in sql
    assert "order by queued_at, id limit %s" in sql
    assert params == (rows[0][1], 50)


def test_list_queued_tasks_keyset_pagination_continues_after_the_cursor() -> None:
    rows = [_task_row(status="queued", queued_at=_observed_at())]
    fake_conn = FakeConnection(None, rows)
    pool = cast(DatabasePool, FakePool(fake_conn))

    listed = list_queued_tasks(
        pool,
        workspace_id=rows[0][1],
        after_queued_at=rows[0][12],
        after_task_id=rows[0][0],
        limit=25,
    )

    assert len(listed) == 1
    sql, params = fake_conn.executed[0]
    assert "and (queued_at, id) > (%s, %s)" in sql
    # The cursor timestamp is normalized to UTC at the boundary.
    assert params == (rows[0][1], _utc_observed_at(), rows[0][0], 25)


def test_list_queued_tasks_rejects_a_malformed_cursor_or_limit() -> None:
    fake_conn = FakeConnection(None, [])
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError, match="limit"):
        list_queued_tasks(pool, workspace_id=uuid.uuid4(), limit=0)
    naive_cursor = datetime(2026, 10, 18, 12, 0, 0)
    with pytest.raises(TaskDomainError, match="timezone-aware"):
        list_queued_tasks(
            pool,
            workspace_id=uuid.uuid4(),
            after_queued_at=naive_cursor,
            after_task_id=uuid.uuid4(),
            limit=10,
        )
    with pytest.raises(TaskDomainError, match="cursor"):
        list_queued_tasks(
            pool,
            workspace_id=uuid.uuid4(),
            after_queued_at=_observed_at(),
            limit=10,
        )
    assert fake_conn.executed == []


def test_get_task_planning_bootstrap_claim_reads_the_one_shot_fact() -> None:
    task_id = uuid.uuid4()
    claim_token = uuid.uuid4()
    fake_conn = FakeConnection((claim_token,))
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert get_task_planning_bootstrap_claim(pool, task_id=task_id) == claim_token

    sql, params = fake_conn.executed[0]
    assert "select planning_bootstrap_claim_token from openorc.tasks where id = %s" in sql
    assert params == (task_id,)


def test_get_task_planning_bootstrap_claim_returns_none_when_unclaimed() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert get_task_planning_bootstrap_claim(pool, task_id=uuid.uuid4()) is None


def test_claim_task_planning_bootstrap_writes_the_fact_and_rotates_the_token() -> None:
    task_id = uuid.uuid4()
    expected_state_token = uuid.uuid4()
    claim_token = uuid.uuid4()
    post_claim_state_token = uuid.uuid4()
    fake_conn = FakeConnection((post_claim_state_token,))
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        claim_task_planning_bootstrap(
            pool,
            task_id=task_id,
            expected_state_token=expected_state_token,
            claim_token=claim_token,
        )
        == post_claim_state_token
    )

    sql, params = fake_conn.executed[0]
    # Exactly-once by the IS-NULL predicate; conditional on the exact token;
    # rotating the token like every authoritative Task-state mutation.
    assert "set planning_bootstrap_claim_token = %s," in sql
    assert "state_token = gen_random_uuid()" in sql
    assert "where id = %s and state_token = %s and archived_at is null" in sql
    assert "and planning_bootstrap_claim_token is null" in sql
    assert "returning state_token" in sql
    assert params == (claim_token, task_id, expected_state_token)


def test_claim_task_planning_bootstrap_returns_none_when_already_claimed() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        claim_task_planning_bootstrap(
            pool,
            task_id=uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            claim_token=uuid.uuid4(),
        )
        is None
    )
    sql, _ = fake_conn.executed[0]
    assert "planning_bootstrap_claim_token is null" in sql


@pytest.mark.parametrize("malformed", [None, "not-a-uuid", 7])
def test_claim_task_planning_bootstrap_rejects_malformed_claim_token(
    malformed: Any,
) -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError):
        claim_task_planning_bootstrap(
            pool,
            task_id=uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            claim_token=malformed,
        )
    assert fake_conn.executed == []


def test_get_task_planning_bootstrap_claim_rejects_malformed_task_id() -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))

    with pytest.raises(TaskDomainError):
        get_task_planning_bootstrap_claim(pool, task_id="not-a-uuid")  # type: ignore[arg-type]
    assert fake_conn.executed == []


def test_lock_workspace_task_arbitration_takes_the_transaction_scoped_lock() -> None:
    workspace_id = uuid.uuid4()
    fake_conn = FakeConnection((True,))
    pool = cast(DatabasePool, FakePool(fake_conn))

    lock_workspace_task_arbitration(pool, workspace_id=workspace_id)

    sql, params = fake_conn.executed[0]
    assert "pg_advisory_xact_lock" in sql
    assert params == (workspace_id.int & ((1 << 63) - 1),)


def test_block_task_with_exceptional_gate_installs_gate_and_blocks_atomically() -> None:
    # The F3 guarded blocking mutation (issue #258): the pending gate
    # becomes current, the Task moves to blocked, and the token rotates —
    # all in one statement.
    row = _task_row(status="implementing")
    gate_id = uuid.uuid4()
    updated = _task_row(
        id=row[0],
        status="blocked",
        state_token=uuid.uuid4(),
        current_owner_gate_id=gate_id,
    )
    fake_conn = FakeConnection(updated)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = block_task_with_exceptional_gate(
        pool,
        row[0],
        expected_state_token=row[8],
        expected_status=TaskStatus.IMPLEMENTING,
        expected_current_owner_gate_id=None,
        owner_gate_id=gate_id,
    )

    assert task is not None
    assert task.status is TaskStatus.BLOCKED
    assert task.current_owner_gate_id == gate_id
    assert task.state_token != row[8]
    sql, params = fake_conn.executed[0]
    assert "update openorc.tasks" in sql
    assert "status = 'blocked'" in sql
    # The queue-entry timestamp clears when the Task leaves queued.
    assert "queued_at = case when status = 'queued' then null else queued_at end" in sql
    # One token rotation, no second statement.
    assert sql.count("gen_random_uuid()") == 1
    assert params == (gate_id, row[0], row[8], "implementing", None, gate_id)
    assert len(fake_conn.executed) == 1


def test_block_task_with_exceptional_gate_clears_queued_at_when_leaving_queued() -> None:
    row = _task_row(status="queued", queued_at=_observed_at())
    gate_id = uuid.uuid4()
    updated = _task_row(
        id=row[0],
        status="blocked",
        queued_at=None,
        state_token=uuid.uuid4(),
        current_owner_gate_id=gate_id,
    )
    fake_conn = FakeConnection(updated)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = block_task_with_exceptional_gate(
        pool,
        row[0],
        expected_state_token=row[8],
        expected_status=TaskStatus.QUEUED,
        expected_current_owner_gate_id=None,
        owner_gate_id=gate_id,
    )

    assert task is not None
    assert task.status is TaskStatus.BLOCKED
    assert task.queued_at is None
    sql, params = fake_conn.executed[0]
    assert params == (gate_id, row[0], row[8], "queued", None, gate_id)


def test_block_task_with_exceptional_gate_supersedes_the_prior_current_gate() -> None:
    # A prior current pending gate loses currency without any terminal
    # stamp: it stays pending history, and the new gate becomes current.
    prior_gate_id = uuid.uuid4()
    row = _task_row(status="waiting_for_owner", current_owner_gate_id=prior_gate_id)
    new_gate_id = uuid.uuid4()
    updated = _task_row(
        id=row[0],
        status="blocked",
        state_token=uuid.uuid4(),
        current_owner_gate_id=new_gate_id,
    )
    fake_conn = FakeConnection(updated)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = block_task_with_exceptional_gate(
        pool,
        row[0],
        expected_state_token=row[8],
        expected_status=TaskStatus.WAITING_FOR_OWNER,
        expected_current_owner_gate_id=prior_gate_id,
        owner_gate_id=new_gate_id,
    )

    assert task is not None
    assert task.status is TaskStatus.BLOCKED
    assert task.current_owner_gate_id == new_gate_id
    sql, params = fake_conn.executed[0]
    assert "current_owner_gate_id is not distinct from %s" in sql
    assert params == (new_gate_id, row[0], row[8], "waiting_for_owner", prior_gate_id, new_gate_id)


def test_acknowledge_source_requirements_fingerprint_overwrites_and_restores_atomically() -> None:
    # The Owner Ignore composition's one guarded Task mutation (issue #289):
    # the acknowledged observed fingerprint becomes the Task's last
    # Owner-accepted comparison value and the Task leaves blocked for the
    # interrupted boundary's pre-gate status — one statement, one rotation.
    row = _task_row(
        status="blocked",
        state_token=uuid.uuid4(),
        current_owner_gate_id=None,
        source_requirements_fingerprint="b" * 64,
    )
    acknowledged = "c" * 64
    updated = _task_row(
        id=row[0],
        status="planning",
        state_token=uuid.uuid4(),
        current_owner_gate_id=None,
        source_requirements_fingerprint=acknowledged,
    )
    fake_conn = FakeConnection(updated)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = acknowledge_source_requirements_fingerprint(
        pool,
        row[0],
        expected_state_token=row[8],
        fingerprint=acknowledged,
        restored_status=TaskStatus.PLANNING,
    )

    assert task is not None
    assert task.status is TaskStatus.PLANNING
    assert task.source_requirements_fingerprint == acknowledged
    assert task.state_token != row[8]
    sql, params = fake_conn.executed[0]
    assert "update openorc.tasks" in sql
    assert "source_requirements_fingerprint = %s" in sql
    assert "status = 'blocked'" in sql
    assert "current_owner_gate_id is null" in sql
    # One token rotation, no second statement.
    assert sql.count("gen_random_uuid()") == 1
    assert params == (acknowledged, "planning", row[0], row[8])
    assert len(fake_conn.executed) == 1


def test_acknowledge_source_requirements_fingerprint_rejects_invalid_commands() -> None:
    # Command shape is validated before any SQL: the acknowledged value must
    # be the lowercase hex digest vocabulary and the restored status must be
    # a nonterminal, non-blocked status.
    row = _task_row(status="blocked")
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))
    for fingerprint in ("not-a-digest", "A" * 64, "c" * 63, 12345):
        with pytest.raises(TaskDomainError, match="fingerprint must be"):
            acknowledge_source_requirements_fingerprint(
                pool,
                row[0],
                expected_state_token=row[8],
                fingerprint=fingerprint,  # type: ignore[arg-type]
                restored_status=TaskStatus.PLANNING,
            )
    for restored_status in (TaskStatus.BLOCKED, TaskStatus.CANCELLED, TaskStatus.COMPLETED):
        with pytest.raises(TaskDomainError, match="restored_status must be"):
            acknowledge_source_requirements_fingerprint(
                pool,
                row[0],
                expected_state_token=row[8],
                fingerprint="c" * 64,
                restored_status=restored_status,
            )
    assert fake_conn.executed == []


def test_acknowledge_source_requirements_fingerprint_returns_none_when_stale() -> None:
    # A token that no longer matches, an already-restored status, a still-set
    # gate pointer, or an archived Task applies nothing (a stale operation
    # that must not be retried blindly).
    row = _task_row(status="blocked")
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    task = acknowledge_source_requirements_fingerprint(
        pool,
        row[0],
        expected_state_token=uuid.uuid4(),
        fingerprint="c" * 64,
        restored_status=TaskStatus.PLANNING,
    )

    assert task is None
    assert len(fake_conn.executed) == 1


def test_block_task_with_exceptional_gate_returns_none_when_stale() -> None:
    fake_conn = FakeConnection(None)
    pool = cast(DatabasePool, FakePool(fake_conn))

    assert (
        block_task_with_exceptional_gate(
            pool,
            uuid.uuid4(),
            expected_state_token=uuid.uuid4(),
            expected_status=TaskStatus.IMPLEMENTING,
            expected_current_owner_gate_id=None,
            owner_gate_id=uuid.uuid4(),
        )
        is None
    )
    assert fake_conn.executed != []  # the guarded statement ran and matched nothing


def test_block_task_with_exceptional_gate_validates_arguments_before_sql() -> None:
    fake_conn = FakeConnection()
    pool = cast(DatabasePool, FakePool(fake_conn))
    task_id = uuid.uuid4()
    token = uuid.uuid4()
    gate_id = uuid.uuid4()
    # Terminal statuses are not blocking-mutation sources.
    for status in (TaskStatus.CANCELLED, TaskStatus.COMPLETED):
        with pytest.raises(TaskDomainError, match="nonterminal"):
            block_task_with_exceptional_gate(
                pool,
                task_id,
                expected_state_token=token,
                expected_status=status,
                expected_current_owner_gate_id=None,
                owner_gate_id=gate_id,
            )
    with pytest.raises(TaskDomainError, match="UUID"):
        block_task_with_exceptional_gate(
            pool,
            task_id,
            expected_state_token="not-a-uuid",  # type: ignore[arg-type]
            expected_status=TaskStatus.IMPLEMENTING,
            expected_current_owner_gate_id=None,
            owner_gate_id=gate_id,
        )
    with pytest.raises(TaskDomainError, match="UUID"):
        block_task_with_exceptional_gate(
            pool,
            task_id,
            expected_state_token=token,
            expected_status=TaskStatus.IMPLEMENTING,
            expected_current_owner_gate_id="not-a-uuid",  # type: ignore[arg-type]
            owner_gate_id=gate_id,
        )
    with pytest.raises(TaskDomainError, match="UUID"):
        block_task_with_exceptional_gate(
            pool,
            task_id,
            expected_state_token=token,
            expected_status=TaskStatus.IMPLEMENTING,
            expected_current_owner_gate_id=None,
            owner_gate_id="not-a-uuid",  # type: ignore[arg-type]
        )
    assert fake_conn.executed == []


def test_restore_blocked_task_status_composes_the_cost_threshold_write() -> None:
    # The Owner Continue's refreshed allowance (issue #291, F8f) commits in
    # the SAME conditional, token-rotating statement as the restore; the
    # Owner Resume default (no threshold) leaves the column untouched.
    # The canned row mirrors the post-mutation row the database would return:
    # the restored status with a freshly rotated token.
    original_token = uuid.uuid4()
    row = _task_row(status="implementing", state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    restored = restore_blocked_task_status(
        pool,
        row[0],
        expected_state_token=original_token,
        restored_status=TaskStatus.IMPLEMENTING,
        effective_cost_threshold_usd=Decimal("22.00"),
    )

    assert restored is not None
    assert restored.status is TaskStatus.IMPLEMENTING
    sql, params = fake_conn.executed[0]
    assert params is not None
    assert "effective_cost_threshold_usd = %s" in sql
    assert "state_token = gen_random_uuid()" in sql
    assert "status = 'blocked'" in sql
    assert "current_owner_gate_id is null" in sql
    # The parameter order matches the SET-clause assignments exactly: the
    # restored status feeds ``status = %s`` and the refreshed threshold feeds
    # ``effective_cost_threshold_usd = %s`` after it.
    assert params[0] == "implementing"
    assert params[1] == Decimal("22.00")
    assert params[2] == row[0]
    assert params[3] == original_token


def test_restore_blocked_task_status_without_a_threshold_touches_no_allowance() -> None:
    # The Owner Resume restore (issue #292) never writes the allowance: the
    # default composes the guarded restore statement without any threshold
    # assignment.
    original_token = uuid.uuid4()
    row = _task_row(status="planning", state_token=uuid.uuid4())
    fake_conn = FakeConnection(row)
    pool = cast(DatabasePool, FakePool(fake_conn))

    restored = restore_blocked_task_status(
        pool,
        row[0],
        expected_state_token=original_token,
        restored_status=TaskStatus.PLANNING,
    )

    assert restored is not None
    sql, params = fake_conn.executed[0]
    assert params is not None
    # No threshold ASSIGNMENT composes: the column still appears in the
    # RETURNING projection, never in the SET clause.
    assert "effective_cost_threshold_usd = %s" not in sql
    assert params == ("planning", row[0], original_token)


def _page_pool(rows: list[tuple[Any, ...]]) -> DatabasePool:
    class _Cursor:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self._rows = rows

        def fetchall(self) -> list[tuple[Any, ...]]:
            return list(self._rows)

        def fetchone(self) -> tuple[Any, ...] | None:
            return self._rows[0] if self._rows else None

    class _Conn:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self._rows = rows
            self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

        def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> _Cursor:
            self.executed.append((sql, params))
            return _Cursor(self._rows)

    class _Pool:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self._conn = _Conn(rows)

        def connection(self):  # noqa: ANN201
            import contextlib

            @contextlib.contextmanager
            def managed():  # noqa: ANN202
                yield self._conn

            return managed()

    return cast(DatabasePool, _Pool(rows))


def test_the_issue_attempts_page_scopes_the_exact_issue_and_bounds_the_keyset() -> None:
    """The #376 issue-attempts page: every attempt for the exact stable issue
    identity, deterministically ordered by the ``(created_at, id)`` key, with
    the full-key continuation carried into the comparison."""
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    rows = [
        task_row(
            id=uuid.uuid4(),
            workspace_id=workspace_id,
            repository_id=repository_id,
            github_issue_id=6550419907,
            status="cancelled",
            archived_at=_observed_at(),
            source_requirements_fingerprint="a" * 64,
        ),
        task_row(
            id=uuid.uuid4(),
            workspace_id=workspace_id,
            repository_id=repository_id,
            github_issue_id=6550419907,
            status="waiting_for_owner",
            source_requirements_fingerprint="a" * 64,
        ),
    ]
    pool = _page_pool(rows)

    tasks = list_issue_tasks_page(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=6550419907,
        statuses=(TaskStatus.CANCELLED, TaskStatus.WAITING_FOR_OWNER),
        archival="all",
        after_created_at=_observed_at(),
        after_task_id=uuid.uuid4(),
        limit=50,
    )

    assert [task.status for task in tasks] == [TaskStatus.CANCELLED, TaskStatus.WAITING_FOR_OWNER]
    sql, params = cast(Any, pool)._conn.executed[0]
    assert "from openorc.tasks" in sql
    assert "github_issue_id = %s" in sql
    assert "(created_at, id) > (%s, %s)" in sql
    assert "order by created_at, id limit %s" in sql
    assert params[2] == 6550419907
    # The archival 'all' filter adds no WHERE predicate (the SELECT column
    # projection always carries the column name).
    where_clause = sql.split("where")[1]
    assert "archived_at" not in where_clause


def test_the_workspace_page_carries_the_archival_predicate() -> None:
    workspace_id = uuid.uuid4()
    pool = _page_pool([])

    tasks = list_workspace_tasks_page(
        pool,
        workspace_id=workspace_id,
        statuses=(TaskStatus.QUEUED,),
        archival="current",
        limit=10,
    )

    assert tasks == []
    sql, _ = cast(Any, pool)._conn.executed[0]
    assert "workspace_id = %s" in sql
    assert "status in ('queued')" in sql
    assert "and archived_at is null" in sql


def test_a_malformed_page_cursor_or_limit_is_rejected_before_sql() -> None:
    workspace_id = uuid.uuid4()
    pool = _page_pool([])

    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.QUEUED,),
            archival="current",
            after_created_at=_observed_at(),
            after_task_id=None,
            limit=10,
        )
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.QUEUED,),
            archival="fabricated",
            limit=10,
        )
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.QUEUED,),
            archival="current",
            limit=0,
        )


def test_the_archived_at_desc_page_carries_the_full_descending_predicate() -> None:
    """The #627 newest-archived-first page: one representative descending
    Workspace case asserting the executed scope, status, and non-null
    archival predicates, the strictly-before ``(archived_at, id)``
    continuation with its bound timestamp, task id, and limit, and the
    descending ordering."""
    workspace_id = uuid.uuid4()
    continuation_task_id = uuid.uuid4()
    archive_instant = _observed_at()
    utc_instant = _utc_observed_at()
    pool = _page_pool([])

    tasks = list_workspace_tasks_page(
        pool,
        workspace_id=workspace_id,
        statuses=(TaskStatus.CANCELLED, TaskStatus.COMPLETED),
        archival="archived",
        limit=50,
        order="archived_at_desc",
        after_archived_at=archive_instant,
        after_task_id=continuation_task_id,
    )

    assert tasks == []
    sql, params = cast(Any, pool)._conn.executed[0]
    assert "from openorc.tasks" in sql
    assert "workspace_id = %s" in sql
    assert "status in ('cancelled', 'completed')" in sql
    # The exact archived archival predicate: the descending keyset never
    # compares a NULL archived_at.
    assert "and archived_at is not null" in sql
    assert "(archived_at, id) < (%s, %s)" in sql
    assert "order by archived_at desc, id desc limit %s" in sql
    assert params[0] == workspace_id
    # The continuation key is bound to the UTC-normalized instant and the
    # exact task id; the limit trails as the last parameter.
    assert params[1] == utc_instant
    assert params[2] == continuation_task_id
    assert params[3] == 50
    assert "order by created_at" not in sql


def test_a_workspace_page_without_the_order_keeps_the_creation_order_sql() -> None:
    """No selector: the established ascending creation-order page is
    composed unchanged, including under explicit archival=archived."""
    workspace_id = uuid.uuid4()
    continuation_task_id = uuid.uuid4()
    pool = _page_pool([])

    list_workspace_tasks_page(
        pool,
        workspace_id=workspace_id,
        statuses=(TaskStatus.CANCELLED,),
        archival="archived",
        after_created_at=_observed_at(),
        after_task_id=continuation_task_id,
        limit=10,
    )

    sql, _ = cast(Any, pool)._conn.executed[0]
    assert "(created_at, id) > (%s, %s)" in sql
    assert "order by created_at, id limit %s" in sql
    assert "archived_at desc" not in sql


def test_an_incompatible_or_malformed_archive_order_is_rejected_before_sql() -> None:
    """The #627 selector is valid only with archival=archived; a mismatched
    continuation key or a naive key timestamp is refused before any SQL."""
    workspace_id = uuid.uuid4()
    pool = _page_pool([])

    # The archive order with either non-archived archival filter is refused.
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="current",
            limit=10,
            order="archived_at_desc",
        )
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="all",
            limit=10,
            order="archived_at_desc",
        )
    # An unsupported order value is refused.
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="archived",
            limit=10,
            order="created_at_desc",
        )
    # The two orders' continuation keys never mix in one page.
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="archived",
            after_created_at=_observed_at(),
            after_task_id=uuid.uuid4(),
            limit=10,
            order="archived_at_desc",
            after_archived_at=_observed_at(),
        )
    # The descending key timestamp must be timezone-aware.
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="archived",
            limit=10,
            order="archived_at_desc",
            after_archived_at=_observed_at().replace(tzinfo=None),
            after_task_id=uuid.uuid4(),
        )
    with pytest.raises(TaskDomainError):
        list_workspace_tasks_page(
            pool,
            workspace_id=workspace_id,
            statuses=(TaskStatus.CANCELLED,),
            archival="archived",
            limit=10,
            order="archived_at_desc",
            after_archived_at=_observed_at(),
        )
    assert cast(Any, pool)._conn.executed == []
