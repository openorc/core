"""Integration-marked #613 mirror-retirement regressions (real PostgreSQL).

The focused staged-upgrade regression over the explicitly supplied
non-production branch database (the suite consumes the database it is given
and never provisions one; it skips cleanly when ``OPENORC_TEST_DATABASE_URL``
is absent):

Inside one rolled-back transaction the ``openorc`` schema is reset, the
committed migrations are applied chronologically up to — but not including —
the #613 retirement migration, a representative populated #610-baseline state
is seeded (a current and an archived Task attempt with their Task-owned
evidence, a canonical TaskPullRequest, and a retained audit event), the
committed #613 migration file is executed, and the retirement contract is
asserted end to end:

- the four obsolete mirror tables exist before the migration and are absent
  after it (as are the retired publication functions);
- every representative durable fact is unchanged across the drop: the Task
  aggregate rows (current and archived, stable identities, accepted
  baselines), the Task-owned evidence rows byte-identical, the canonical
  TaskPullRequest, and the retained workflow-event audit fact;
- the production scoped read — the #610 issue-attempt history keyed by
  Workspace, Repository and stable GitHub issue ID — returns the identical
  current and archived attempts before and after the drop;
- the shared ``repositories_id_workspace_id_key`` hook and the
  ``openorc.github_refreshes`` history are untouched;
- notification publication machinery carries no reference to a dropped
  object (the task/repository/evidence publication path still stands).

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \
      .venv/bin/python -m pytest -m integration \
      tests/integration/test_issue_mirror_retirement_migration.py
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import nullcontext
from pathlib import Path
from typing import Any, LiteralString, cast

import pytest
from psycopg import Connection, connect

from openorc.domain.tasks import TaskStatus
from openorc.persistence.pool import DatabasePool
from openorc.persistence.tasks import list_issue_tasks_page
from tests.integration.persistence_fixtures import (
    _insert_installation,
    _insert_profile,
    _insert_repository,
    _insert_workspace,
)

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"
RETIREMENT_MIGRATION_SUFFIX = "_drop_obsolete_issue_mirror_storage.sql"
_FINGERPRINT_BASE = "a" * 64

_MIRROR_TABLES = (
    "openorc.github_issue_dependencies",
    "openorc.github_issue_hierarchy",
    "openorc.github_issue_sub_issues",
    "openorc.github_issues",
)


def _retirement_migration_path() -> Path:
    matches = sorted(MIGRATIONS_DIR.glob(f"*{RETIREMENT_MIGRATION_SUFFIX}"))
    assert len(matches) == 1, f"expected exactly one #613 retirement migration, found {matches}"
    return matches[0]


def _pre_retirement_migrations(retirement_path: Path) -> list[Path]:
    """Committed migrations strictly before the #613 retirement (name order)."""
    return sorted(path for path in MIGRATIONS_DIR.glob("*.sql") if path.name < retirement_path.name)


def _apply(conn: Connection[Any], path: Path) -> None:
    conn.execute(cast(LiteralString, path.read_text(encoding="utf-8")))


@pytest.fixture
def staged_conn(database_url: str) -> Iterator[Connection[Any]]:
    """One connection per staged test; the upgrade runs in one rolled-back transaction."""
    with connect(database_url) as connection:
        yield connection
        connection.rollback()


def _reset_application_schema_preserving_extensions(conn: Connection[Any]) -> None:
    """Reset the application schema on a database with managed extension state.

    The reset removes the extension-owned scheduling state FIRST — the same
    ``create extension`` statement the replayed chain re-issues restores it —
    and only then drops the application schema (the #610 staged-suite
    precedent; see that suite for the full rationale).
    """
    job = conn.execute("select count(*) from pg_extension where extname = 'pg_cron'").fetchone()
    assert job is not None
    if int(job[0]) == 1:
        scheduled = conn.execute(
            "select count(*) from cron.job where jobname = 'openorc_daily_retention_cleanup'"
        ).fetchone()
        if scheduled is not None and int(scheduled[0]) > 0:
            conn.execute("select cron.unschedule('openorc_daily_retention_cleanup')")
        conn.execute("drop extension if exists pg_cron cascade")
    conn.execute("drop schema if exists openorc cascade")


def _seed_task(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int,
    issue_number: int,
    status: str,
    fingerprint: str | None,
) -> uuid.UUID:
    task_id = uuid.uuid4()
    if status in ("completed", "cancelled"):
        # The lifecycle CHECK requires archived_at non-null exactly on the
        # terminal statuses, and the fingerprint-status CHECK requires a
        # non-NULL accepted baseline on them: one valid statement.
        conn.execute(
            "insert into openorc.tasks "
            "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
            "source_requirements_fingerprint, archived_at) "
            "values (%s, %s, %s, %s, %s, %s, %s, now())",
            (
                task_id,
                workspace_id,
                repository_id,
                github_issue_id,
                issue_number,
                status,
                fingerprint if fingerprint is not None else _FINGERPRINT_BASE,
            ),
        )
    else:
        conn.execute(
            "insert into openorc.tasks "
            "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
            "source_requirements_fingerprint) values (%s, %s, %s, %s, %s, %s, %s)",
            (
                task_id,
                workspace_id,
                repository_id,
                github_issue_id,
                issue_number,
                status,
                fingerprint,
            ),
        )
    return task_id


def _seed_evidence(
    conn: Connection[Any],
    *,
    task_id: uuid.UUID,
    title: str,
    state: str,
    fingerprint: str,
    provenance: str,
) -> None:
    conn.execute(
        "insert into openorc.task_issue_evidence (task_id, title, state, "
        "latest_requirements_fingerprint, provenance) values (%s, %s, %s, %s, %s)",
        (task_id, title, state, fingerprint, provenance),
    )


def _seed_pr(
    conn: Connection[Any],
    *,
    task_id: uuid.UUID,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
) -> uuid.UUID:
    pr_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.task_pull_requests "
        "(id, workspace_id, task_id, repository_id, github_pr_id, github_pr_number, "
        "head_ref, base_ref, head_sha, state) "
        "values (%s, %s, %s, %s, 555, 7, 'feature/task-7', 'main', %s, 'open')",
        (pr_id, workspace_id, task_id, repository_id, "c" * 40),
    )
    return pr_id


def _snapshot(conn: Connection[Any]) -> tuple[Any, Any, Any, Any]:
    """Representative durable facts of the seeded #610-baseline state."""
    tasks = conn.execute(
        "select id, workspace_id, repository_id, github_issue_id, github_issue_number, "
        "status, source_requirements_fingerprint, archived_at from openorc.tasks "
        "order by github_issue_id"
    ).fetchall()
    evidence = conn.execute(
        "select task_id, workspace_id, repository_id, github_issue_id, issue_number, "
        "title, state, latest_requirements_fingerprint, provenance "
        "from openorc.task_issue_evidence order by task_id"
    ).fetchall()
    pull_requests = conn.execute(
        "select id, workspace_id, task_id, repository_id, github_pr_id, github_pr_number, "
        "head_ref, base_ref, head_sha, state from openorc.task_pull_requests"
    ).fetchall()
    events = conn.execute(
        "select workspace_id, task_id, event_type, actor_type, subject_type "
        "from openorc.workflow_events order by event_type"
    ).fetchall()
    return tasks, evidence, pull_requests, events


class _StagedPoolShim:
    """Minimal DatabasePool shim over the staged test connection."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        return nullcontext(self._connection)

    def close(self) -> None:
        raise AssertionError("the staged retirement suite never closes the shared connection")


def _scoped_attempt_history(
    pool: DatabasePool,
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int,
) -> list[Any]:
    """The production scoped read (#610 attempt history): DB-only, no mirror."""
    return list_issue_tasks_page(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=github_issue_id,
        statuses=(TaskStatus.PLANNING, TaskStatus.COMPLETED),
        archival="all",
        limit=10,
    )


def test_the_retirement_migration_drops_the_mirror_tables_and_preserves_the_aggregate(
    staged_conn: Connection[Any],
) -> None:
    retirement_path = _retirement_migration_path()

    # Stage 1: the exact #610-baseline schema (managed extension state
    # preserved by dropping and letting the chain re-create it).
    _reset_application_schema_preserving_extensions(staged_conn)
    for migration_path in _pre_retirement_migrations(retirement_path):
        _apply(staged_conn, migration_path)

    # Stage 2: representative populated #610-baseline state — a current and
    # an archived attempt with their Task-owned evidence, a canonical Task
    # PullRequest, and a retained audit event. The mirror tables are inert
    # but still physically present after the #610 chain.
    profile_id = _insert_profile(staged_conn)
    workspace_id = _insert_workspace(staged_conn, owner_profile_id=profile_id)
    installation_id = _insert_installation(staged_conn, workspace_id=workspace_id)
    repository_id = _insert_repository(
        staged_conn, workspace_id=workspace_id, github_installation_id=installation_id
    )
    for table in _MIRROR_TABLES:
        present = staged_conn.execute("select to_regclass(%s)", (table,)).fetchone()
        assert present is not None and present[0] is not None, table

    current_task_id = _seed_task(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8801,
        issue_number=401,
        status="planning",
        fingerprint=_FINGERPRINT_BASE,
    )
    archived_task_id = _seed_task(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8802,
        issue_number=402,
        status="completed",
        fingerprint=None,
    )
    _seed_evidence(
        staged_conn,
        task_id=current_task_id,
        title="issue 401",
        state="open",
        fingerprint=_FINGERPRINT_BASE,
        provenance="observed",
    )
    _seed_evidence(
        staged_conn,
        task_id=archived_task_id,
        title="issue 402",
        state="closed",
        fingerprint=_FINGERPRINT_BASE,
        provenance="legacy_retained_observation",
    )
    _seed_pr(
        staged_conn,
        task_id=current_task_id,
        workspace_id=workspace_id,
        repository_id=repository_id,
    )
    staged_conn.execute(
        "insert into openorc.workflow_events (workspace_id, task_id, event_type, "
        "actor_type, actor_id, subject_type, subject_id) "
        "values (%s, %s, 'task_created', 'owner', %s, 'task', %s)",
        (workspace_id, current_task_id, profile_id, current_task_id),
    )
    before = _snapshot(staged_conn)
    pool = cast(DatabasePool, _StagedPoolShim(staged_conn))
    scoped_before_current = _scoped_attempt_history(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8801,
    )
    scoped_before_archived = _scoped_attempt_history(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8802,
    )

    # The production scoped read resolves the exact expected attempts before
    # the drop: the current planning attempt and the archived completed
    # attempt, keyed only by Workspace/Repository/stable issue identity.
    assert [task.id for task in scoped_before_current] == [current_task_id]
    assert scoped_before_current[0].status is TaskStatus.PLANNING
    assert scoped_before_current[0].github_issue_id == 8801
    assert [task.id for task in scoped_before_archived] == [archived_task_id]
    assert scoped_before_archived[0].status is TaskStatus.COMPLETED
    assert scoped_before_archived[0].archived_at is not None
    assert scoped_before_archived[0].github_issue_id == 8802

    # Stage 3: the committed #613 retirement migration.
    _apply(staged_conn, retirement_path)

    # Stage 4: the retirement contract, end to end.
    for table in _MIRROR_TABLES:
        present = staged_conn.execute("select to_regclass(%s)", (table,)).fetchone()
        assert present is not None and present[0] is None, table
    for function in (
        "openorc.notify_github_issue_changed",
        "openorc.notify_github_issue_relation_changed",
    ):
        present = staged_conn.execute("select to_regprocedure(%s)", (function + "()",)).fetchone()
        assert present is not None and present[0] is None, function

    after = _snapshot(staged_conn)
    assert after == before

    # The same production scoped read returns the identical current and
    # archived attempts after the drop: the mirror retirement changed no
    # authorized read result.
    scoped_after_current = _scoped_attempt_history(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8801,
    )
    scoped_after_archived = _scoped_attempt_history(
        pool,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=8802,
    )
    assert scoped_after_current == scoped_before_current
    assert scoped_after_archived == scoped_before_archived

    # The shared repositories hook and the bounded refresh history are
    # untouched by the restrictive drops.
    hook = staged_conn.execute(
        "select count(*) from pg_constraint "
        "where conname = 'repositories_id_workspace_id_key' "
        "and conrelid = 'openorc.repositories'::regclass"
    ).fetchone()
    assert hook is not None and int(hook[0]) == 1
    refreshes = staged_conn.execute("select to_regclass('openorc.github_refreshes')").fetchone()
    assert refreshes is not None and refreshes[0] is not None

    # The live publication machinery references no dropped relation. The
    # pg_get_functiondef call is guarded by a CASE branch (SQL evaluation
    # order inside WHERE is not otherwise guaranteed) so it only receives
    # eligible openorc normal-function entries — aggregates in other schemas
    # would otherwise raise WrongObjectType.
    references = staged_conn.execute(
        "select count(*) from pg_proc p join pg_namespace n on n.oid = p.pronamespace "
        "where case when n.nspname = 'openorc' and p.prokind = 'f' "
        "then pg_get_functiondef(p.oid) else '' end ~ "
        "'github_issues|github_issue_hierarchy|github_issue_dependencies|"
        "github_issue_sub_issues'"
    ).fetchone()
    assert references is not None and int(references[0]) == 0
