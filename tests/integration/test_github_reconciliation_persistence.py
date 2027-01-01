"""Integration-marked persistence tests for the GitHub reconciliation service
boundary (issue #613, preserving the live authority coverage of the retired
issue-mirror suite).

These tests run against the explicitly supplied migrated non-production
branch database and prove the fail-closed service authority that survives the
mirror retirement: the unrouted/foreign-Workspace repository rejection, the
read-only observation that writes nothing durable, and the stable-identity
mismatch conflict that never rebinds a Task's identity nor rewrites its
Task-owned evidence. The legacy mirror storage is physically retired (issue
#613): where the old suite asserted the inert mirror row, these tests assert
the Task aggregate and its owned evidence — the durable facts that actually
carry authority after the #610 cutover.

The suite consumes the database it is given and never provisions one;
provisioning and teardown sit outside the test suite and outside agent
responsibility. No external GitHub call is involved anywhere: this leaf is
pure OpenOrc-database work.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from psycopg import Connection
from psycopg.errors import UniqueViolation

from openorc.adapters.github import (
    GitHubIssueObservation,
    GitHubRepositoryObservation,
)
from openorc.adapters.github.observations import GitHubRepositoryIssuePage
from openorc.domain.tasks import Task, TaskStatus
from openorc.persistence.pool import DatabasePool
from openorc.services import github_reconciliation as reconciliation_services
from openorc.services.errors import ConflictError, NotFoundError

pytestmark = pytest.mark.integration

_OBSERVED = datetime(2026, 9, 23, 12, 0, 0, tzinfo=UTC)
_EXTERNAL_INSTALLATION_ID = 12345678


def _insert_profile(conn: Connection[Any]) -> uuid.UUID:
    profile_id = uuid.uuid4()
    # profiles.id references auth.users (id) ON DELETE CASCADE — the single
    # sanctioned Supabase Auth boundary (issue #27): every Profile needs its
    # backing Auth user row. The inserts roll back with the test transaction.
    conn.execute("insert into auth.users (id) values (%s)", (profile_id,))
    conn.execute("insert into openorc.profiles (id) values (%s)", (profile_id,))
    return profile_id


def _insert_workspace(
    conn: Connection[Any], owner_profile_id: uuid.UUID, name: str = "workspace"
) -> uuid.UUID:
    workspace_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workspaces (id, owner_profile_id, name) values (%s, %s, %s)",
        (workspace_id, owner_profile_id, name),
    )
    return workspace_id


def _insert_project(conn: Connection[Any], workspace_id: uuid.UUID) -> uuid.UUID:
    project_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.projects (id, workspace_id, name) values (%s, %s, %s)",
        (project_id, workspace_id, "project"),
    )
    return project_id


def _insert_repository(
    conn: Connection[Any],
    *,
    project_id: uuid.UUID,
    workspace_id: uuid.UUID,
    github_repository_id: int,
) -> uuid.UUID:
    repository_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.repositories "
        "(id, project_id, workspace_id, github_repository_id, owner_login, name, "
        "html_url, is_private, default_branch) "
        "values (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            repository_id,
            project_id,
            workspace_id,
            github_repository_id,
            "octocat",
            "hello-world",
            "https://github.com/octocat/hello-world",
            False,
            "main",
        ),
    )
    return repository_id


class IntegrationPool:
    def __init__(self, conn: Connection[Any]) -> None:
        self._conn = conn

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Any:
            yield self._conn

        return managed()


def _pool(conn: Connection[Any]) -> DatabasePool:
    return cast(DatabasePool, IntegrationPool(conn))


def _workspace_with_repository(conn: Connection[Any]) -> tuple[uuid.UUID, uuid.UUID]:
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    project_id = _insert_project(conn, workspace_id)
    repository_id = _insert_repository(
        conn, project_id=project_id, workspace_id=workspace_id, github_repository_id=987654321
    )
    return workspace_id, repository_id


def _workspace_with_routed_repository(
    conn: Connection[Any],
) -> tuple[uuid.UUID, uuid.UUID]:
    """A Phase 1 aggregate plus the #57 installation route, all real rows."""
    workspace_id, repository_id = _workspace_with_repository(conn)
    installation_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.github_installations "
        "(id, workspace_id, github_installation_id, github_account_id, account_login, "
        "account_type, suspended_at) "
        "values (%s, %s, %s, %s, %s, %s, %s)",
        (
            installation_id,
            workspace_id,
            _EXTERNAL_INSTALLATION_ID,
            501,
            "octocat",
            "Organization",
            None,
        ),
    )
    conn.execute(
        "update openorc.repositories set github_installation_id = %s where id = %s",
        (installation_id, repository_id),
    )
    return workspace_id, repository_id


def _seed_task_with_evidence(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int = 503,
    issue_number: int = 42,
) -> uuid.UUID:
    """A current planning Task and its owned issue evidence, no mirror row."""
    task_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks (id, workspace_id, repository_id, github_issue_id, "
        "github_issue_number, status, source_requirements_fingerprint) "
        "values (%s, %s, %s, %s, %s, 'planning', %s)",
        (task_id, workspace_id, repository_id, github_issue_id, issue_number, "a" * 64),
    )
    conn.execute(
        "insert into openorc.task_issue_evidence (task_id, title, state, "
        "latest_requirements_fingerprint, provenance) "
        "values (%s, 'Found a bug', 'open', %s, 'observed')",
        (task_id, "a" * 64),
    )
    return task_id


def _task_domain(conn: Connection[Any], task_id: uuid.UUID) -> Task:
    task_row = conn.execute("select * from openorc.tasks where id = %s", (task_id,)).fetchone()
    assert task_row is not None
    return Task(
        id=task_row[0],
        workspace_id=task_row[1],
        repository_id=task_row[2],
        github_issue_id=task_row[3],
        github_issue_number=task_row[4],
        status=TaskStatus.PLANNING,
        archived_at=None,
        queued_at=None,
        canonical_feature_branch=None,
        state_token=uuid.uuid4(),
        current_plan_revision_id=None,
        current_owner_gate_id=None,
        source_requirements_fingerprint="a" * 64,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
    )


def _issue_observation(*, github_issue_id: int, issue_number: int = 42) -> GitHubIssueObservation:
    return GitHubIssueObservation(
        github_issue_id=github_issue_id,
        issue_number=issue_number,
        title="Found a bug",
        body="Requirements body",
        state="open",
        provider_updated_at=_OBSERVED,
        is_pull_request=False,
        state_reason=None,
        html_url=f"https://github.com/octocat/hello-world/issues/{issue_number}",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=None,
        labels=(),
        assignees=(),
        milestone=None,
    )


def _repository_observation() -> GitHubRepositoryObservation:
    return GitHubRepositoryObservation(
        github_repository_id=987654321,
        owner_login="octocat",
        name="hello-world",
        html_url="https://github.com/octocat/hello-world",
        is_private=False,
        default_branch="main",
    )


class _FakeGitHubClient:
    """Minimal GitHubAppClient fake: typed observations, never the network."""

    def __init__(
        self,
        repository_observation: GitHubRepositoryObservation,
        issue_observation: GitHubIssueObservation,
    ) -> None:
        self._repository_observation = repository_observation
        self._issue_observation = issue_observation

    def list_repository_open_issues(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
    ) -> Any:
        raise AssertionError("this fake must not observe the open-issue listing")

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

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> GitHubRepositoryObservation:
        assert github_installation_id == _EXTERNAL_INSTALLATION_ID
        assert github_repository_id == 987654321
        return self._repository_observation

    def get_repository_issue(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueObservation:
        assert github_installation_id == _EXTERNAL_INSTALLATION_ID
        assert (owner_login, repository_name, issue_number) == ("octocat", "hello-world", 42)
        return self._issue_observation

    def get_issue_dependencies_summary(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not consult dependencies")

    def validate_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("the service must not compose raw #58 validation operations")

    def get_installation_capabilities(self, github_installation_id: int) -> Any:
        raise AssertionError("the service must not compose raw adapter operations")

    def get_repository_branch(self, **_kwargs: Any) -> Any:
        raise AssertionError("this reconciliation fake must not observe branches")

    def get_repository_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this reconciliation fake must not observe pull requests")

    def create_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not create pull requests")

    def get_commit_check_runs(self, **_kwargs: Any) -> Any:
        raise AssertionError("this reconciliation fake must not project check runs")

    def get_commit_combined_status(self, **_kwargs: Any) -> Any:
        raise AssertionError("this reconciliation fake must not project combined status")

    def merge_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not request merges")

    def close_pull_request(self, **_kwargs: Any) -> Any:
        raise AssertionError("this fake must not close pull requests")

    def validate_user_installation_repository_access(self, **_kwargs: Any) -> Any:
        raise AssertionError("this reconciliation fake must not compose user-write validation")


def test_the_service_boundary_fails_closed_on_an_unrouted_or_foreign_repository(
    conn: Connection[Any],
) -> None:
    workspace_id, repository_id = _workspace_with_repository(conn)
    other_profile = _insert_profile(conn)
    other_workspace = _insert_workspace(conn, other_profile)
    never_called = cast(Any, object())

    # A Phase 1 Repository with no configured installation route is valid
    # historical state, but the read-only observation fails closed uniformly
    # — the GitHub adapter is never constructed or invoked on this path.
    with pytest.raises(NotFoundError):
        reconciliation_services.observe_repository_issue(
            _pool(conn),
            never_called,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=42,
        )

    # A foreign-Workspace repository address is the uniform not-found too.
    with pytest.raises(NotFoundError):
        reconciliation_services.observe_repository_issue(
            _pool(conn),
            never_called,
            workspace_id=other_workspace,
            repository_id=repository_id,
            issue_number=42,
        )


def test_the_service_observation_is_strictly_read_only_against_the_real_schema(
    conn: Connection[Any],
) -> None:
    workspace_id, repository_id = _workspace_with_routed_repository(conn)
    github = _FakeGitHubClient(
        _repository_observation(),
        _issue_observation(github_issue_id=503),
    )

    observation = reconciliation_services.observe_repository_issue(
        _pool(conn),
        github,
        workspace_id=workspace_id,
        repository_id=repository_id,
        issue_number=42,
    )

    # Issue #610: the observation is read-only — no durable write of any
    # kind, and the fresh facts compose from the authoritative read alone.
    # The mirror storage is physically retired (issue #613): Task-owned
    # evidence is the only durable issue-storage surface, and an observation
    # creates none.
    assert observation.issue_observation.github_issue_id == 503
    assert observation.facts.requirements_fingerprint is not None
    evidence_count = conn.execute("select count(*) from openorc.task_issue_evidence").fetchone()
    assert evidence_count is not None and int(evidence_count[0]) == 0


def test_the_service_fails_closed_on_number_reuse_without_rebinding_identity(
    conn: Connection[Any],
) -> None:
    workspace_id, repository_id = _workspace_with_routed_repository(conn)
    task_id = _seed_task_with_evidence(conn, workspace_id=workspace_id, repository_id=repository_id)
    task = _task_domain(conn, task_id)

    # The authoritative read reports a different stable issue for the
    # durably mapped number: the classification reaches the service boundary
    # as a typed conflict before any write phase, and the Task's stable
    # identity and owned evidence are never rebound.
    github = _FakeGitHubClient(
        _repository_observation(),
        _issue_observation(github_issue_id=999),
    )

    with pytest.raises(ConflictError):
        reconciliation_services.reconcile_current_task_issue(
            _pool(conn),
            github,
            task=task,
            issue_number=42,
        )

    reloaded = conn.execute(
        "select github_issue_id, github_issue_number, status, "
        "source_requirements_fingerprint from openorc.tasks where id = %s",
        (task_id,),
    ).fetchone()
    assert reloaded is not None
    assert (reloaded[0], reloaded[1], reloaded[2], reloaded[3]) == (503, 42, "planning", "a" * 64)
    evidence = conn.execute(
        "select title, state, latest_requirements_fingerprint, provenance "
        "from openorc.task_issue_evidence where task_id = %s",
        (task_id,),
    ).fetchone()
    assert evidence is not None
    assert evidence == ("Found a bug", "open", "a" * 64, "observed")


def test_a_duplicate_current_task_for_one_issue_identity_is_unrepresentable(
    conn: Connection[Any],
) -> None:
    """The durable stable-identity guarantee lives on the Task aggregate now:
    one current Task per (Repository, stable issue identity)."""
    workspace_id, repository_id = _workspace_with_repository(conn)
    _seed_task_with_evidence(
        conn, workspace_id=workspace_id, repository_id=repository_id, github_issue_id=503
    )
    with pytest.raises(UniqueViolation):
        _seed_task_with_evidence(
            conn, workspace_id=workspace_id, repository_id=repository_id, github_issue_id=503
        )
