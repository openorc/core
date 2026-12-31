"""Integration-marked persistence tests for the focused current-work reads
(issue #605).

These tests apply the committed Supabase migrations within the explicitly
supplied non-production Supabase branch database and prove the focused
read contracts directly against real Postgres:

- the claimed-only send-claim read returns exactly the still-claimed rows
  while the full claim history keeps its terminal outcome records;
- the running-only execution read returns exactly the RUNNING attempts
  while the full attempt history keeps its finalized records;
- the review-iteration metadata read selects only the identity, numbering,
  and exact subject binding — never the finalized review payload columns;
- the current-iteration read returns the loop's latest-numbered
  unfinalized iteration plus the loop's maximum iteration number overall,
  and ``None`` once every iteration is finalized;
- the later-revision-attempt ``exists`` scalar is the exact planning-REVISE
  supersession fact.

They are excluded from the ordinary deterministic baseline by the repository
pytest configuration. Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \\
      .venv/bin/python -m pytest -m integration \\
      tests/integration/test_task_current_work_persistence.py

The suite consumes the database it is given and never provisions one.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from typing import Any

import pytest
from psycopg import Connection
from psycopg.types.json import Jsonb

from openorc.domain.reviews import ReviewLoopPurpose, ReviewOutcome
from openorc.domain.send_claims import TaskRuntimeSendClaimKind
from openorc.persistence.executions import (
    claim_execution_running,
    complete_execution_with_result,
    create_execution,
    list_running_task_executions,
    list_task_executions,
)
from openorc.persistence.planning import create_plan_revision
from openorc.persistence.reviews import (
    create_review_iteration,
    create_review_loop,
    get_current_review_iteration,
    get_review_iteration,
    get_review_iteration_metadata,
    record_review_iteration_result,
    review_loop_has_later_revision_attempt,
)
from openorc.persistence.send_claims import (
    create_task_runtime_send_claim,
    list_claimed_task_runtime_send_claims,
    list_task_runtime_send_claims,
    settle_task_runtime_send_claim,
)

pytestmark = pytest.mark.integration


class _SingleConnectionPool:
    """Minimal DatabasePool adapter sharing the test connection and
    transaction (the same SAVEPOINT semantics as the other persistence
    suites)."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Any:
            with self._connection.transaction():
                yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("the test fixture owns the connection lifetime")


def _insert_task_chain(conn: Connection[Any]) -> tuple[Any, ...]:
    """Insert the Profile/Workspace/Project/Repository/Task chain and return
    (task_id, workspace_id, state_token)."""
    profile_id = uuid.uuid4()
    conn.execute("insert into auth.users (id) values (%s)", (profile_id,))
    conn.execute("insert into openorc.profiles (id) values (%s)", (profile_id,))
    workspace_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workspaces (id, owner_profile_id, name) values (%s, %s, %s)",
        (workspace_id, profile_id, "workspace"),
    )
    project_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.projects (id, workspace_id, name) values (%s, %s, %s)",
        (project_id, workspace_id, "project"),
    )
    repository_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.repositories "
        "(id, project_id, workspace_id, github_repository_id, owner_login, name, "
        "html_url, is_private) values (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            repository_id,
            project_id,
            workspace_id,
            5_000_000,
            "octocat",
            "hello-world",
            "https://github.com/octocat/hello-world",
            False,
        ),
    )
    task_id = uuid.uuid4()
    state_token = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks "
        "(id, workspace_id, repository_id, github_issue_id, github_issue_number, "
        "status, source_requirements_fingerprint, state_token) "
        "values (%s, %s, %s, 9001, 42, 'planning', %s, %s)",
        (task_id, workspace_id, repository_id, "a" * 64, state_token),
    )
    return task_id, workspace_id, state_token


def _insert_producer_session(conn: Connection[Any], workspace_id: Any, task_id: Any) -> Any:
    """Insert one READY Producer binding and return its id."""
    connection_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.connections (id, workspace_id, adapter_type, name) "
        "values (%s, %s, 'cline', 'staged-hub')",
        (connection_id, workspace_id),
    )
    session_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.task_agent_sessions "
        "(id, workspace_id, task_id, role, connection_id, external_session_id, "
        "lifecycle_status, effective_config_snapshot, initialized_at) "
        "values (%s, %s, %s, 'producer', %s, %s, 'ready', %s, now())",
        (
            session_id,
            workspace_id,
            task_id,
            connection_id,
            "ext-" + str(session_id)[:8],
            Jsonb({"adapter": "cline"}),
        ),
    )
    return session_id


def _planning_loop_with_iterations(
    pool: Any,
    workspace_id: Any,
    task_id: Any,
    *,
    finalized_first: bool,
) -> Any:
    """One planning loop on one published plan revision with iteration 1 and,
    when ``finalized_first``, its finalized changes_requested result plus an
    unfinalized iteration 2; otherwise both iterations stay unfinalized.
    Returns the loop id."""
    revision = create_plan_revision(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        revision_number=1,
        content="# Plan\n",
        repository_base_sha="c" * 40,
    )
    loop = create_review_loop(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        purpose=ReviewLoopPurpose.PLANNING,
        iteration_limit=5,
    )
    first = create_review_iteration(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        review_loop_id=loop.id,
        iteration_number=1,
        plan_revision_id=revision.id,
    )
    assert first is not None
    if finalized_first:
        finalized = record_review_iteration_result(
            pool,
            review_iteration_id=first.id,
            outcome=ReviewOutcome.CHANGES_REQUESTED,
            summary="Please fix the imports.",
            findings=[{"code": "style", "file": "app.py", "line": 12}],
        )
        assert finalized is not None
        second = create_review_iteration(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            review_loop_id=loop.id,
            iteration_number=2,
            plan_revision_id=revision.id,
        )
        assert second is not None
    return loop.id


def test_claimed_only_send_claims_read_filters_the_history(conn: Connection[Any]) -> None:
    task_id, workspace_id, _state_token = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)

    claimed = create_task_runtime_send_claim(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        kind=TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
        task_agent_session_id=session_id,
    )
    assert claimed.status.value == "claimed"

    # The focused read sees exactly the still-claimed row.
    assert [row.id for row in list_claimed_task_runtime_send_claims(pool, task_id=task_id)] == [
        claimed.id
    ]

    # After the one-shot settlement the focused read is empty while the
    # full claim history retains the terminal outcome record.
    settled = settle_task_runtime_send_claim(
        pool,
        claim_id=claimed.id,
        workspace_id=workspace_id,
        task_id=task_id,
        outcome={"formal": "ok"},
    )
    assert settled is not None and settled.status.value == "settled"
    assert list_claimed_task_runtime_send_claims(pool, task_id=task_id) == []
    assert [row.id for row in list_task_runtime_send_claims(pool, task_id=task_id)] == [claimed.id]


def test_running_only_executions_read_filters_the_history(conn: Connection[Any]) -> None:
    task_id, workspace_id, _state_token = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)

    running = create_execution(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        producer_session_id=session_id,
        execution_number=1,
    )
    claimed = claim_execution_running(pool, execution_id=running.id)
    assert claimed is not None and claimed.status.value == "running"

    assert [row.id for row in list_running_task_executions(pool, task_id=task_id)] == [running.id]

    # A finalized attempt is immutable history: the focused read drops it
    # while the full attempt history retains it.
    completed = complete_execution_with_result(
        pool,
        execution_id=running.id,
        implementation_result={"status": "COMPLETED", "branch": "b", "summary": "s"},
    )
    assert completed is not None
    assert list_running_task_executions(pool, task_id=task_id) == []
    assert [row.id for row in list_task_executions(pool, task_id=task_id)] == [running.id]


def test_review_iteration_metadata_read_excludes_the_finalized_payload(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id, _state_token = _insert_task_chain(conn)
    pool = _SingleConnectionPool(conn)
    loop_id = _planning_loop_with_iterations(pool, workspace_id, task_id, finalized_first=False)

    unfinalized = get_current_review_iteration(pool, review_loop_id=loop_id)
    assert unfinalized is not None
    iteration, max_number = unfinalized
    assert iteration.iteration_number == 1
    assert max_number == 1
    assert iteration.plan_revision_id is not None
    # The unfinalized attempt carries no payload to expose, and the
    # metadata record has no payload fields at all.
    assert not hasattr(iteration, "findings")
    assert not hasattr(iteration, "summary")
    assert not hasattr(iteration, "outcome")

    # Finalize it: the metadata read of the finalized iteration selects the
    # exact subject binding without the payload columns, while the full-row
    # helper keeps carrying the complete result.
    finalized = record_review_iteration_result(
        pool,
        review_iteration_id=iteration.id,
        outcome=ReviewOutcome.CHANGES_REQUESTED,
        summary="Please fix the imports.",
        findings=[{"code": "style", "file": "app.py", "line": 12}],
    )
    assert finalized is not None
    metadata = get_review_iteration_metadata(pool, review_iteration_id=iteration.id)
    assert metadata is not None
    assert metadata.id == iteration.id
    assert metadata.review_loop_id == loop_id
    assert metadata.iteration_number == 1
    assert metadata.plan_revision_id == iteration.plan_revision_id
    assert not hasattr(metadata, "findings")
    assert not hasattr(metadata, "summary")
    full = get_review_iteration(pool, review_iteration_id=iteration.id)
    assert full is not None
    assert full.findings == [{"code": "style", "file": "app.py", "line": 12}]

    # With every iteration finalized the current-iteration read is None.
    assert get_current_review_iteration(pool, review_loop_id=loop_id) is None


def test_current_iteration_read_reports_the_supersession_number(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id, _state_token = _insert_task_chain(conn)
    pool = _SingleConnectionPool(conn)
    loop_id = _planning_loop_with_iterations(pool, workspace_id, task_id, finalized_first=True)

    selected = get_current_review_iteration(pool, review_loop_id=loop_id)
    assert selected is not None
    iteration, max_number = selected
    # The unfinalized iteration 2 is also the loop's latest iteration
    # overall: not superseded.
    assert iteration.iteration_number == 2
    assert max_number == 2


def test_later_revision_attempt_exists_check(conn: Connection[Any]) -> None:
    task_id, workspace_id, _state_token = _insert_task_chain(conn)
    pool = _SingleConnectionPool(conn)
    loop_id = _planning_loop_with_iterations(pool, workspace_id, task_id, finalized_first=False)

    selected = get_current_review_iteration(pool, review_loop_id=loop_id)
    assert selected is not None
    iteration, _max_number = selected
    assert iteration.plan_revision_id is not None

    # No later iteration addresses the same revision yet.
    assert not review_loop_has_later_revision_attempt(
        pool,
        review_loop_id=loop_id,
        iteration_number=iteration.iteration_number,
        plan_revision_id=iteration.plan_revision_id,
    )

    later = create_review_iteration(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        review_loop_id=loop_id,
        iteration_number=2,
        plan_revision_id=iteration.plan_revision_id,
    )
    assert later is not None
    assert review_loop_has_later_revision_attempt(
        pool,
        review_loop_id=loop_id,
        iteration_number=iteration.iteration_number,
        plan_revision_id=iteration.plan_revision_id,
    )

    # A later iteration bound to a different revision does not supersede.
    other_revision = create_plan_revision(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        revision_number=2,
        content="# Plan 2\n",
        repository_base_sha="d" * 40,
    )
    assert not review_loop_has_later_revision_attempt(
        pool,
        review_loop_id=loop_id,
        iteration_number=iteration.iteration_number,
        plan_revision_id=other_revision.id,
    )
