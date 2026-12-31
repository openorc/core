"""Deterministic tests for the authoritative Task intake services (issue #609).

A scripted SQL-connection seam plus a scripted GitHub adapter seam prove the
intake contract on the critical path:

- strict call ordering: the fresh B3 reconciliation (route resolution,
  repository + issue reads), the current-Task pre-check, the ONE GraphQL
  dependencies-summary consultation, the route revalidation, then the final
  short creation transaction — and NO relationship mirror read, write, or
  event anywhere;
- no database transaction open across any external GitHub call;
- the hard eligibility predicate: issue open, usable route, operational
  account, no current Task for the stable identity;
- the advisory dependency contract: known zero creates without warning
  (including the all-closed-relationships case); a positive outstanding
  count or explicitly unknown status returns the structured
  confirmation_required decision with NO Task and creates nothing until a
  matching acknowledgement is supplied; a changed warning is returned
  fresh;
- the summary answer is bound to the verified stable identities: a
  well-formed answer for a different subject is a hard conflict no
  acknowledgement can bypass;
- the installation route is revalidated under lock before any warning and
  again inside the creation transaction, with the account-deletion barrier
  acquired before the repository lock;
- duplicate/concurrent intake classified onto the existing current Task
  (from re-read durable state, never the constraint name), before and
  during the consultation;
- the immutable source baseline persisted on the created Task;
- Workspace-scope fail-closed boundaries.

No live GitHub or Postgres access.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest

from openorc.adapters.github import (
    GitHubAuthorizationRejectedError,
    GitHubIssueDependenciesSummaryObservation,
    GitHubIssueObservation,
    GitHubOutcomeUncertainError,
    GitHubRepositoryObservation,
)
from openorc.domain.github_issues import (
    GitHubIssueIdentity,
    GitHubIssueProjection,
    GitHubIssueState,
)
from openorc.domain.tasks import Task, TaskStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import task_intake
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.task_intake import (
    DependencyWarningKind,
    RepositoryTaskIntake,
    TaskDependencyAcknowledgement,
    TaskIntakeConfirmationRequired,
)
from tests.fakes.task_rows import task_row

_OBSERVED = datetime(2026, 9, 26, 12, 0, 0, tzinfo=UTC)
_WORKSPACE_ID = uuid.uuid4()
_OWNER_PROFILE_ID = uuid.uuid4()
_REPOSITORY_ID = uuid.uuid4()
_EXTERNAL_INSTALLATION_ID = 12345678
_GITHUB_REPOSITORY_ID = 987654321
_GITHUB_ISSUE_ID = 503
_ISSUE_NUMBER = 42
_FINGERPRINT = "a" * 64
_ISSUE_HTML_URL = "https://github.com/octocat/hello-world/issues/42"
_TASK_ID = uuid.uuid4()
_STATE_TOKEN = uuid.uuid4()
_INSTALLATION_ROUTE_ID = uuid.uuid4()
_MOVED_INSTALLATION_ROUTE_ID = uuid.uuid4()


class FakeCursor:
    def __init__(self, row: tuple[Any, ...] | None, rows: list[tuple[Any, ...]] | None) -> None:
        self._row = row
        self._rows = rows if rows is not None else ([] if row is None else [row])

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._row

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class ScriptedConnection:
    """Routes each execute to the next matching scripted SQL handler."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self._handlers: list[tuple[str, Any]] = []

    def on(self, sql_marker: str, result: Any) -> None:
        self._handlers.append((sql_marker.lower(), result))

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        lowered = " ".join(sql.split()).lower()
        for index, (marker, result) in enumerate(self._handlers):
            if marker in lowered:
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
    """Pool fake tracking checked-out connections for the transaction proof.

    ``checkout_index`` increments per checkout, so two SQL executions
    recorded under the same index provably ran inside the SAME transaction.
    """

    def __init__(self, conn: ScriptedConnection) -> None:
        self._conn = conn
        self.active_connections = 0
        self.checkout_index = 0

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Iterator[ScriptedConnection]:
            self.checkout_index += 1
            self.active_connections += 1
            try:
                yield self._conn
            finally:
                self.active_connections -= 1

        return managed()

    def close(self) -> None:
        raise AssertionError("task intake service tests never close pools")


def _pool(conn: ScriptedConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


class FakeGitHubAppClient:
    """Scripted adapter fake recording call order and forbidding retired reads."""

    def __init__(
        self,
        *,
        summary: GitHubIssueDependenciesSummaryObservation | None = None,
        summary_error: Exception | None = None,
        issue_error: Exception | None = None,
    ) -> None:
        self._summary = summary
        self._summary_error = summary_error
        self._issue_error = issue_error
        self.calls: list[str] = []

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> GitHubRepositoryObservation:
        self.calls.append("repository")
        return GitHubRepositoryObservation(
            github_repository_id=github_repository_id,
            owner_login="octocat",
            name="repo",
            html_url="https://github.com/octocat/repo",
            is_private=False,
            default_branch="main",
        )

    def get_repository_issue(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueObservation:
        self.calls.append("issue")
        if self._issue_error is not None:
            raise self._issue_error
        return GitHubIssueObservation(
            github_issue_id=_GITHUB_ISSUE_ID,
            issue_number=issue_number,
            title="Found a bug",
            body="Steps",
            state="open",
            provider_updated_at=_OBSERVED,
            is_pull_request=False,
            state_reason=None,
            html_url=_ISSUE_HTML_URL,
            provider_created_at=_OBSERVED,
            provider_closed_at=None,
            user=None,
            labels=(),
            assignees=(),
            milestone=None,
        )

    def get_issue_dependencies_summary(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueDependenciesSummaryObservation:
        self.calls.append("summary")
        if self._summary_error is not None:
            raise self._summary_error
        assert self._summary is not None
        return self._summary

    # The retired relationship reads must never be composed.
    def get_issue_blocked_by(self, **_kwargs: Any) -> Any:
        raise AssertionError("the retired blocked-by listing must never be read")

    def get_issue_sub_issues(self, **_kwargs: Any) -> Any:
        raise AssertionError("the retired sub-issue listing must never be read")

    def get_issue_parent(self, **_kwargs: Any) -> Any:
        raise AssertionError("the retired parent read must never be invoked")

    def resolve_related_issue_endpoints(self, **_kwargs: Any) -> Any:
        raise AssertionError("the retired endpoint resolution must never be invoked")

    def list_repository_open_issues(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not observe the open-issue listing")

    def validate_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("the service must not compose raw #58 validation operations")

    def get_installation_capabilities(self, github_installation_id: int) -> Any:
        raise AssertionError("the service must not compose raw adapter operations")

    def get_repository_branch(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not observe branches")

    def get_repository_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not observe pull requests")

    def create_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not create pull requests")

    def get_commit_check_runs(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not project check runs")

    def get_commit_combined_status(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not project combined status")

    def merge_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not request merges")

    def close_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not close pull requests")

    def validate_user_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not compose user-write validation")


def _summary(
    *,
    outstanding: int,
    total: int,
    github_repository_id: int = _GITHUB_REPOSITORY_ID,
    github_issue_id: int = _GITHUB_ISSUE_ID,
) -> GitHubIssueDependenciesSummaryObservation:
    return GitHubIssueDependenciesSummaryObservation(
        github_repository_id=github_repository_id,
        github_issue_id=github_issue_id,
        outstanding_blocked_by=outstanding,
        total_blocked_by=total,
    )


def _ws_row() -> tuple[Any, ...]:
    return (_WORKSPACE_ID, _OWNER_PROFILE_ID, "platform", _OBSERVED, _OBSERVED, 5, "", None)


def _installation_row() -> tuple[Any, ...]:
    return (
        _INSTALLATION_ROUTE_ID,
        _WORKSPACE_ID,
        _EXTERNAL_INSTALLATION_ID,
        501,
        "octocat",
        "Organization",
        None,
        _OBSERVED,
        _OBSERVED,
    )


def _repository_row(*, installation_id: uuid.UUID = _INSTALLATION_ROUTE_ID) -> tuple[Any, ...]:
    return (
        _REPOSITORY_ID,
        uuid.uuid4(),
        _WORKSPACE_ID,
        _GITHUB_REPOSITORY_ID,
        "octocat",
        "repo",
        "https://github.com/octocat/repo",
        False,
        "main",
        _OBSERVED,
        _OBSERVED,
        installation_id,
    )


def _issue_projection_row(state: str = "open") -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _REPOSITORY_ID,
        _GITHUB_ISSUE_ID,
        _ISSUE_NUMBER,
        "Found a bug",
        "Steps",
        state,
        _FINGERPRINT,
        _OBSERVED,
        _OBSERVED,
        _OBSERVED,
        None,
        _ISSUE_HTML_URL,
        _OBSERVED,
        None,
        None,
        [],
        [],
        None,
        None,
        None,
    )


def _task_row(state_fingerprint: str | None = None) -> tuple[Any, ...]:
    return task_row(
        id=_TASK_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=_GITHUB_ISSUE_ID,
        github_issue_number=_ISSUE_NUMBER,
        state_token=_STATE_TOKEN,
        source_requirements_fingerprint=state_fingerprint,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _event_row() -> tuple[Any, ...]:
    return (
        uuid.uuid4(),
        _WORKSPACE_ID,
        _TASK_ID,
        "task_created",
        "openorc",
        None,
        None,
        None,
        {},
        _OBSERVED,
    )


def _script_write_phase(
    conn: ScriptedConnection, *, installation_id: uuid.UUID = _INSTALLATION_ROUTE_ID
) -> None:
    """Script the composed write phase in its load-bearing order.

    Workspace read (derived-barrier ownership), the Profile ``FOR KEY
    SHARE`` account-deletion barrier read (a NULL attempt-state tuple), then
    the Repository ``FOR UPDATE`` currentness/route read.
    """
    conn.on("from openorc.workspaces", _ws_row())
    conn.on("from openorc.profiles", (None, None, None))
    conn.on("for update", _repository_row(installation_id=installation_id))


def _script_route_resolution(conn: ScriptedConnection) -> None:
    """Script one route resolution (repository read + installation read)."""
    conn.on("select id, project_id, workspace_id, github_repository_id", _repository_row())
    conn.on("from openorc.github_installations where id", _installation_row())


def _script_reconciliation_write(conn: ScriptedConnection, *, state: str = "open") -> None:
    _script_route_resolution(conn)  # the B3 reconciliation resolves the route
    _script_write_phase(conn)
    conn.on("select", _issue_projection_row(state=state))  # locked projection read
    conn.on("update openorc.github_issues", _issue_projection_row(state=state))


def _script_current_task_check(conn: ScriptedConnection, *, task: tuple[Any, ...] | None) -> None:
    conn.on(
        "select id, workspace_id, repository_id, github_issue_id, github_issue_number",
        task,
    )


def _script_creation_insert(conn: ScriptedConnection) -> None:
    conn.on("insert into openorc.tasks", _task_row())
    conn.on("insert into openorc.workflow_events", _event_row())


def _script_owner_boundary(conn: ScriptedConnection) -> None:
    """Script the #52/#57 ownership gate reads before the primitive."""
    conn.on("from openorc.workspaces", _ws_row())
    conn.on("select id, project_id, workspace_id, github_repository_id", _repository_row())


def _script_zero_outcome_creation(conn: ScriptedConnection) -> None:
    """The full zero-outstanding path: B3, pre-check, summary, then the
    shared guard/decision transaction and the creation transaction."""
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the shared guard/decision transaction
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the creation transaction
    _script_current_task_check(conn, task=None)
    _script_creation_insert(conn)


def _insert_index(conn: ScriptedConnection) -> int:
    return next(i for i, (sql, _) in enumerate(conn.executed) if "insert into openorc.tasks" in sql)


def test_intake_with_zero_outstanding_dependencies_creates_one_task() -> None:
    conn = ScriptedConnection()
    _script_zero_outcome_creation(conn)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is True
    assert result.task.id == _TASK_ID
    # Issue discovery/intake creates NO source requirements baseline
    # (issue #233): Owner Start is the commitment point that freezes it.
    insert_index = _insert_index(conn)
    insert_params = conn.executed[insert_index][1]
    assert insert_params is not None
    assert insert_params[5] is None
    # Critical-path ordering: the B3 repository + issue reads, then the ONE
    # dependencies-summary consultation. No relationship listing, parent
    # read, or related-endpoint resolution is ever composed (the fake's
    # retired reads raise).
    assert github.calls == ["repository", "issue", "summary"]


def test_all_closed_relationships_are_a_known_zero_outstanding_count() -> None:
    """The outstanding scalar count, not the open+closed total, is advisory."""
    conn = ScriptedConnection()
    _script_zero_outcome_creation(conn)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=5))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is True


def test_a_positive_outstanding_count_requires_confirmation_and_creates_nothing() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the route revalidation before the warning
    _script_current_task_check(conn, task=None)  # still no current Task
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    outcome = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.kind is DependencyWarningKind.OUTSTANDING
    assert outcome.warning.outstanding_count == 2
    assert outcome.warning.issue_html_url == _ISSUE_HTML_URL
    # The advisory decision is normal, not durable state: no Task insert, no
    # task_created event.
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)
    assert not any("insert into openorc.workflow_events" in sql for sql, _ in conn.executed)


def test_an_unobservable_summary_is_explicitly_unknown_and_requires_confirmation() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the route revalidation before the warning
    _script_current_task_check(conn, task=None)  # still no current Task
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary_error=GitHubOutcomeUncertainError("unknown outcome"))
    outcome = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.kind is DependencyWarningKind.UNKNOWN
    assert outcome.warning.outstanding_count is None
    assert outcome.warning.issue_html_url == _ISSUE_HTML_URL
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_a_rate_limited_summary_is_unknown_and_requires_confirmation() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)
    _script_current_task_check(conn, task=None)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary_error=GitHubAuthorizationRejectedError("limited"))
    outcome = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    # The dependency-only observation failure is acknowledgeable because all
    # independent hard prerequisites (issue, route, identity) were already
    # established by the fresh B3 reconciliation.
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.kind is DependencyWarningKind.UNKNOWN


def test_an_outstanding_acknowledgement_creates_the_task_after_a_fresh_consultation() -> None:
    conn = ScriptedConnection()
    _script_zero_outcome_creation_with_warning_confirmed(conn)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
        dependencies_acknowledgement=TaskDependencyAcknowledgement(
            kind=DependencyWarningKind.OUTSTANDING, outstanding_count=2
        ),
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is True
    # The consultation re-ran freshly on this invocation.
    assert github.calls == ["repository", "issue", "summary"]


def _script_zero_outcome_creation_with_warning_confirmed(conn: ScriptedConnection) -> None:
    """B3, pre-check, summary, route revalidation, re-check, confirmed create."""
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the standalone route revalidation
    _script_current_task_check(conn, task=None)  # the warning-path re-check
    _script_write_phase(conn)  # the creation transaction
    _script_current_task_check(conn, task=None)
    _script_creation_insert(conn)


def test_an_unknown_acknowledgement_creates_the_task() -> None:
    conn = ScriptedConnection()
    _script_zero_outcome_creation_with_warning_confirmed(conn)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary_error=GitHubOutcomeUncertainError("unknown outcome"))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
        dependencies_acknowledgement=TaskDependencyAcknowledgement(
            kind=DependencyWarningKind.UNKNOWN
        ),
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is True


def test_a_mismatched_outstanding_acknowledgement_returns_the_new_warning() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)
    _script_current_task_check(conn, task=None)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    outcome = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
        dependencies_acknowledgement=TaskDependencyAcknowledgement(
            kind=DependencyWarningKind.OUTSTANDING, outstanding_count=3
        ),
    )
    # The caller acknowledged a different count than the fresh observation:
    # the current warning is returned, never silently accepted.
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.outstanding_count == 2
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_an_outstanding_acknowledgement_cannot_cover_an_unknown_warning() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)
    _script_current_task_check(conn, task=None)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary_error=GitHubOutcomeUncertainError("unknown outcome"))
    outcome = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
        dependencies_acknowledgement=TaskDependencyAcknowledgement(
            kind=DependencyWarningKind.OUTSTANDING, outstanding_count=1
        ),
    )
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.kind is DependencyWarningKind.UNKNOWN
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_a_well_formed_summary_for_a_different_subject_is_a_hard_conflict() -> None:
    """An answered query addressing another subject contradicts B3's identity."""
    for github_issue_id, github_repository_id in (
        (999, _GITHUB_REPOSITORY_ID),
        (_GITHUB_ISSUE_ID, 111),
    ):
        conn = ScriptedConnection()
        _script_reconciliation_write(conn)
        _script_current_task_check(conn, task=None)
        pool = _pool(conn)
        github = FakeGitHubAppClient(
            summary=_summary(
                outstanding=0,
                total=0,
                github_repository_id=github_repository_id,
                github_issue_id=github_issue_id,
            )
        )
        # Even a fully explicit unknown acknowledgement cannot authorize
        # creation past the mismatch.
        with pytest.raises(ConflictError, match="different stable issue identity"):
            task_intake.intake_repository_task(
                pool,
                github,
                workspace_id=_WORKSPACE_ID,
                repository_id=_REPOSITORY_ID,
                issue_number=_ISSUE_NUMBER,
                dependencies_acknowledgement=TaskDependencyAcknowledgement(
                    kind=DependencyWarningKind.UNKNOWN
                ),
            )
        assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_a_replaced_route_fails_the_unacknowledged_warning_path_stale() -> None:
    """A warning never discloses a count obtained through a superseded route."""
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn, installation_id=_MOVED_INSTALLATION_ROUTE_ID)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    with pytest.raises(StaleOperationError, match="route"):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_a_replaced_route_fails_the_confirmed_creation_path_stale() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn, installation_id=_MOVED_INSTALLATION_ROUTE_ID)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    with pytest.raises(StaleOperationError, match="route"):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
            dependencies_acknowledgement=TaskDependencyAcknowledgement(
                kind=DependencyWarningKind.OUTSTANDING, outstanding_count=2
            ),
        )
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_a_current_task_converges_before_any_consultation() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=_task_row())
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    # The duplicate converges onto the winner without paying the advisory
    # cost: no consultation, no warning, no creation.
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is False
    assert result.task.id == _TASK_ID
    assert github.calls == ["repository", "issue"]


def test_a_current_task_appearing_during_the_consultation_converges_without_a_warning() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the route revalidation
    _script_current_task_check(conn, task=_task_row())  # appeared in flight
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    result = task_intake.intake_repository_task(
        pool,
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is False
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_the_route_guard_and_the_warning_decision_share_one_transaction() -> None:
    """The account barrier, the repository route lock, and the warning
    decision run inside ONE checked-out transaction: a route rebind or
    account revocation cannot commit between the guard and the returned
    decision (issue #609 review)."""
    conn = ScriptedConnection()
    _script_reconciliation_write(conn)
    _script_current_task_check(conn, task=None)
    _script_write_phase(conn)  # the shared guard/decision transaction
    _script_current_task_check(conn, task=None)
    pool_fake = FakePool(conn)
    records: list[tuple[int, str]] = []
    original_execute = conn.execute

    def recording_execute(sql: str, params: Any = None) -> Any:
        result = original_execute(sql, params)
        records.append((pool_fake.checkout_index, " ".join(sql.split()).lower()))
        return result

    conn.execute = recording_execute  # type: ignore[method-assign]
    github = FakeGitHubAppClient(summary=_summary(outstanding=2, total=2))
    outcome = task_intake.intake_repository_task(
        cast(DatabasePool, pool_fake),
        github,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(outcome, TaskIntakeConfirmationRequired)
    assert outcome.warning.outstanding_count == 2
    # The decision transaction's route guard (`for update`) and its
    # current-Task recheck ran under the SAME checkout index — one
    # transaction held through the warning decision.
    guard_records = [record for record in records if "for update" in record[1]]
    decision_guard = guard_records[-1]
    decision_recheck = records[-1]
    assert "for update" in decision_guard[1]
    assert "from openorc.tasks" in decision_recheck[1]
    assert decision_guard[0] == decision_recheck[0]
    # The shared decision transaction is a distinct, dedicated checkout —
    # never the B3 reconciliation's own write phase.
    assert decision_guard[0] != guard_records[0][0]
    # The pool is fully released afterwards.
    assert pool_fake.active_connections == 0


def test_a_closed_issue_is_not_startable() -> None:
    conn = ScriptedConnection()
    _script_reconciliation_write(conn, state="closed")
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    with pytest.raises(NotFoundError, match="not open"):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    assert not any("insert into openorc.tasks" in sql for sql, _ in conn.executed)


def test_an_unconfigured_route_fails_intake_closed() -> None:
    conn = ScriptedConnection()
    repository_row = list(_repository_row())
    repository_row[11] = None  # no configured github installation route
    conn.on("select id, project_id, workspace_id, github_repository_id", tuple(repository_row))
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    with pytest.raises(NotFoundError, match="route"):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    assert github.calls == []


def test_malformed_commands_are_classified_before_any_state_is_touched() -> None:
    conn = ScriptedConnection()
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    with pytest.raises(InvalidCommandError):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    with pytest.raises(InvalidCommandError):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=0,
        )
    assert conn.executed == []
    assert github.calls == []


def test_malformed_acknowledgements_are_classified_before_any_state_is_touched() -> None:
    conn = ScriptedConnection()
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    with pytest.raises(InvalidCommandError):
        task_intake.intake_repository_task(
            pool,
            github,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
            dependencies_acknowledgement="confirmed",  # type: ignore[arg-type]
        )
    with pytest.raises(InvalidCommandError):
        TaskDependencyAcknowledgement(kind=DependencyWarningKind.OUTSTANDING)
    with pytest.raises(InvalidCommandError):
        TaskDependencyAcknowledgement(kind=DependencyWarningKind.UNKNOWN, outstanding_count=1)
    assert conn.executed == []
    assert github.calls == []


def test_the_owner_boundary_composes_ownership_before_the_primitive() -> None:
    conn = ScriptedConnection()
    _script_owner_boundary(conn)
    _script_zero_outcome_creation(conn)
    pool = _pool(conn)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    result = task_intake.intake_repository_task_for_owner(
        pool,
        github,
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )
    assert isinstance(result, RepositoryTaskIntake)
    assert result.created is True


# --- The read-side create_task action eligibility (issue #375) --------------
#
# The DB-only eligibility assessment behind the authorized issue read
# surface's ``openorc.actions``: expected prerequisite refusals (the #97
# account-deletion barrier, the uniform not-found of an absent/unusable
# installation route) are ordinary ineligibility that withholds the action
# without failing the authorized read, while unexpected operational failures
# still propagate. Issue #609: dependency state is deliberately absent from
# the predicate — outstanding or unknown dependencies are never read-side
# ineligibility; only the actual Create Task command assesses the warning.


def _action_projection() -> GitHubIssueProjection:
    """An open issue with no dependency observation evidence at all."""
    return GitHubIssueProjection(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        identity=GitHubIssueIdentity(github_issue_id=_GITHUB_ISSUE_ID),
        issue_number=_ISSUE_NUMBER,
        title="Found a bug",
        body=None,
        state=GitHubIssueState.OPEN,
        requirements_fingerprint=_FINGERPRINT,
        provider_updated_at=_OBSERVED,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        dependencies_observed_at=None,
    )


def _script_action_prerequisites(conn: ScriptedConnection, *, guard_row: Any) -> None:
    """Script the reads the eligibility assessment runs through the barrier."""
    conn.on("from openorc.tasks", None)
    conn.on("from openorc.workspaces", _ws_row())
    conn.on("from openorc.profiles", guard_row)


def test_the_read_side_action_requires_all_durable_prerequisites() -> None:
    conn = ScriptedConnection()
    _script_action_prerequisites(conn, guard_row=(None, None, None))
    _script_route_resolution(conn)

    eligible = task_intake.durably_eligible_for_create_task_action(
        _pool(conn),
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        projection=_action_projection(),
    )

    assert eligible is True
    # Dependency state is absent from the predicate: no relationship mirror
    # is ever read for the offered action.
    assert not any(
        "github_issue_dependencies" in sql or "github_issue_hierarchy" in sql
        for sql, _ in conn.executed
    )


def test_a_disconnected_installation_route_withholds_the_action() -> None:
    conn = ScriptedConnection()
    _script_action_prerequisites(conn, guard_row=(None, None, None))
    # A Repository with no configured installation route: the resolver's
    # uniform not-found is an eligibility refusal, never a read failure.
    conn.on(
        "select id, project_id, workspace_id, github_repository_id",
        _repository_row()[:-1] + (None,),
    )

    eligible = task_intake.durably_eligible_for_create_task_action(
        _pool(conn),
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        projection=_action_projection(),
    )

    assert eligible is False


def test_an_account_deletion_attempt_withholds_the_action() -> None:
    for state in ("active", "uncertain"):
        conn = ScriptedConnection()
        _script_action_prerequisites(conn, guard_row=(state, uuid.uuid4(), _OBSERVED))

        eligible = task_intake.durably_eligible_for_create_task_action(
            _pool(conn),
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            projection=_action_projection(),
        )

        assert eligible is False


def test_an_unexpected_operational_failure_is_not_action_ineligibility() -> None:
    conn = ScriptedConnection()
    _script_action_prerequisites(conn, guard_row=RuntimeError("database unavailable"))

    with pytest.raises(RuntimeError):
        task_intake.durably_eligible_for_create_task_action(
            _pool(conn),
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            projection=_action_projection(),
        )


# --- The issue-projection-UUID command boundary (issue #378) ----------------
#
# The public issue-level ``create_task`` command addresses the exact G2a
# projection UUID. The wrapper's own contract is the composition: compose the
# #52/#57 ownership gate FIRST, resolve the projection strictly through the
# scope-checked read carrying exactly the authenticated Workspace and the
# addressed Repository, refuse an unresolvable address uniformly before any
# GitHub call, and delegate unchanged to the authoritative Owner intake with
# the resolved issue number and the typed acknowledgement. The scope-checking
# WHERE clause of the read itself, the ownership gate, and the full intake
# eligibility/concurrency matrix are owned by the persistence,
# workspace-authorization, and existing intake suites — never repeated here.


class _ResolutionComposition:
    """Recording stubs over the wrapper's focused collaborators."""

    def __init__(self) -> None:
        self.order: list[str] = []
        self.gate_kwargs: list[dict[str, Any]] = []
        self.resolution_kwargs: list[dict[str, Any]] = []
        self.delegation_kwargs: list[dict[str, Any]] = []


def _install_resolution_stubs(
    monkeypatch: pytest.MonkeyPatch,
    composition: _ResolutionComposition,
    *,
    resolution: GitHubIssueProjection | None,
    intake_result: RepositoryTaskIntake | TaskIntakeConfirmationRequired,
) -> None:
    def fake_gate(pool: Any, **kwargs: Any) -> None:
        composition.order.append("gate")
        composition.gate_kwargs.append(kwargs)

    def fake_scoped_read(pool: Any, **kwargs: Any) -> GitHubIssueProjection | None:
        composition.order.append("resolution")
        composition.resolution_kwargs.append(kwargs)
        return resolution

    def fake_delegation(pool: Any, github: Any, **kwargs: Any) -> Any:
        composition.order.append("delegation")
        composition.delegation_kwargs.append(kwargs)
        return intake_result

    monkeypatch.setattr(task_intake, "require_workspace_repository", fake_gate)
    monkeypatch.setattr(task_intake, "find_github_issue_by_id", fake_scoped_read)
    monkeypatch.setattr(task_intake, "intake_repository_task_for_owner", fake_delegation)


def _command_intake_result(*, status: TaskStatus) -> RepositoryTaskIntake:
    """One authoritative intake outcome carrying the given returned status."""
    return RepositoryTaskIntake(
        task=Task(
            id=_TASK_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            github_issue_id=_GITHUB_ISSUE_ID,
            github_issue_number=_ISSUE_NUMBER,
            status=status,
            archived_at=None,
            queued_at=None,
            canonical_feature_branch=None,
            state_token=_STATE_TOKEN,
            current_plan_revision_id=None,
            current_owner_gate_id=None,
            source_requirements_fingerprint=None,
            created_at=_OBSERVED,
            updated_at=_OBSERVED,
        ),
        created=True,
    )


def test_the_projection_command_resolves_within_the_addressed_scope_and_delegates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    composition = _ResolutionComposition()
    intake_result = _command_intake_result(status=TaskStatus.READY_TO_PLAN)
    _install_resolution_stubs(
        monkeypatch, composition, resolution=_action_projection(), intake_result=intake_result
    )
    issue_id = uuid.uuid4()

    result = task_intake.intake_repository_task_for_issue_projection_for_owner(
        _pool(ScriptedConnection()),
        FakeGitHubAppClient(summary=_summary(outstanding=0, total=0)),  # never invoked
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_id=issue_id,
    )

    # The authoritative intake outcome is propagated verbatim.
    assert result is intake_result
    # Composition order: the ownership gate FIRST, then the scoped
    # resolution, then the authoritative delegation.
    assert composition.order == ["gate", "resolution", "delegation"]
    # The scoped read carries EXACTLY the authenticated Workspace and the
    # addressed Repository — the resolution can never widen past them.
    assert composition.resolution_kwargs == [
        {
            "workspace_id": _WORKSPACE_ID,
            "repository_id": _REPOSITORY_ID,
            "issue_id": issue_id,
        }
    ]
    # The delegation addresses the resolved issue number under the same
    # authenticated boundary, with no acknowledgement by default — the full
    # fresh eligibility stays the authoritative intake's own revalidation.
    assert composition.delegation_kwargs == [
        {
            "profile_id": _OWNER_PROFILE_ID,
            "workspace_id": _WORKSPACE_ID,
            "repository_id": _REPOSITORY_ID,
            "issue_number": _ISSUE_NUMBER,
            "dependencies_acknowledgement": None,
        }
    ]


def test_the_projection_command_passes_the_acknowledgement_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    composition = _ResolutionComposition()
    acknowledgement = TaskDependencyAcknowledgement(
        kind=DependencyWarningKind.OUTSTANDING, outstanding_count=2
    )
    _install_resolution_stubs(
        monkeypatch,
        composition,
        resolution=_action_projection(),
        intake_result=_command_intake_result(status=TaskStatus.READY_TO_PLAN),
    )

    task_intake.intake_repository_task_for_issue_projection_for_owner(
        _pool(ScriptedConnection()),
        FakeGitHubAppClient(summary=_summary(outstanding=0, total=0)),  # never invoked
        profile_id=_OWNER_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_id=uuid.uuid4(),
        dependencies_acknowledgement=acknowledgement,
    )

    assert composition.delegation_kwargs[0]["dependencies_acknowledgement"] is acknowledgement


def test_an_unresolvable_projection_address_refuses_before_any_delegation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    composition = _ResolutionComposition()
    intake_result = _command_intake_result(status=TaskStatus.READY_TO_PLAN)
    github = FakeGitHubAppClient(summary=_summary(outstanding=0, total=0))
    _install_resolution_stubs(
        monkeypatch, composition, resolution=None, intake_result=intake_result
    )

    with pytest.raises(NotFoundError):
        task_intake.intake_repository_task_for_issue_projection_for_owner(
            _pool(ScriptedConnection()),
            github,  # never invoked: nothing delegates
            profile_id=_OWNER_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_id=uuid.uuid4(),
        )

    # The uniform not-found happens strictly after the ownership gate and
    # the scoped read, and before any authoritative delegation — a foreign
    # or absent projection is never a probing oracle, never reaches the
    # intake critical path, and never triggers a GitHub call.
    assert composition.order == ["gate", "resolution"]
    assert composition.delegation_kwargs == []
    assert github.calls == []
