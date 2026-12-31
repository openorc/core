"""Focused tests for the #610 reconciliation boundaries.

Two contracts over the scripted-connection harness:

- :func:`observe_repository_issue` — the read-only intake verification: the
  fresh reads run through ONE resolved route (the address proof and the
  issue request share the same installation), a PR-shaped number is a typed
  conflict, adapter outcomes translate to the typed vocabulary, and NOTHING
  durable is written (no mirror upsert, no metadata write, no evidence
  write);
- :func:`reconcile_current_task_issue` — the guarded current-Task
  observation: the fresh read binds to the Task's stable identity (a
  mismatch is a typed conflict), the write phase re-proves the account
  barrier, the repository row lock, the exact route, and the Task's
  currentness under locks, and applies the change-only evidence update
  keyed by the exact Task — a route rebound between read and write is
  stale and applies nothing, a Task archived in flight is the typed
  archived-subject outcome, and an unchanged observation is a true no-op.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from openorc.adapters.github.errors import (
    GitHubOutcomeUncertainError,
    GitHubRateLimitedError,
)
from openorc.adapters.github.observations import (
    GitHubIssueObservation,
    GitHubRepositoryObservation,
)
from openorc.domain.task_issue_evidence import (
    TaskIssueEvidence,
    TaskIssueEvidenceProvenance,
    TaskIssueEvidenceState,
)
from openorc.services import github_reconciliation
from openorc.services.errors import (
    ArchivedSubjectError,
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    StaleOperationError,
)

_PROFILE_ID = uuid4()
_WORKSPACE_ID = uuid4()
_REPOSITORY_ID = uuid4()
_INSTALLATION_ID = uuid4()
_EXTERNAL_INSTALLATION_ID = 4242
_GITHUB_REPOSITORY_ID = 70300001
_GITHUB_ISSUE_ID = 987654321
_ISSUE_NUMBER = 42
_FINGERPRINT = "a" * 64
_FINGERPRINT_NEW = "b" * 64
_OBSERVED = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)
_POOL: Any = object()
_TASK: Any = type(
    "Task",
    (),
    {
        "id": uuid4(),
        "workspace_id": _WORKSPACE_ID,
        "repository_id": _REPOSITORY_ID,
        "github_issue_id": _GITHUB_ISSUE_ID,
        "github_issue_number": _ISSUE_NUMBER,
        "archived_at": None,
        "source_requirements_fingerprint": _FINGERPRINT,
    },
)()


class FakeGitHubAppClient:
    """A fake adapter recording the fresh reads it was asked to perform."""

    def __init__(
        self,
        *,
        issue: GitHubIssueObservation | None = None,
        error: Exception | None = None,
    ) -> None:
        self.issue = issue
        self.error = error
        self.address_calls: list[dict[str, Any]] = []
        self.issue_calls: list[dict[str, Any]] = []

    def get_installation_repository(
        self, *, github_installation_id: int, github_repository_id: int
    ) -> GitHubRepositoryObservation:
        self.address_calls.append(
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

    def get_repository_issue(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueObservation:
        self.issue_calls.append(
            {
                "github_installation_id": github_installation_id,
                "owner_login": owner_login,
                "repository_name": repository_name,
                "issue_number": issue_number,
            }
        )
        if self.error is not None:
            raise self.error
        assert self.issue is not None
        return self.issue


def _issue_observation(
    *,
    github_issue_id: int = _GITHUB_ISSUE_ID,
    issue_number: int = _ISSUE_NUMBER,
    state: str = "open",
    title: str = "Found a bug",
    is_pull_request: bool = False,
) -> GitHubIssueObservation:
    return GitHubIssueObservation(
        github_issue_id=github_issue_id,
        issue_number=issue_number,
        title=title,
        body="Steps",
        state=state,
        provider_updated_at=_OBSERVED,
        is_pull_request=is_pull_request,
        state_reason=None,
        html_url="https://github.com/octocat/hello-world/issues/42",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=None,
        labels=(),
        assignees=(),
        milestone=None,
    )


@pytest.fixture
def route_seam(monkeypatch: pytest.MonkeyPatch):
    """Fake the route resolution and the durable write-phase collaborators."""
    calls: dict[str, list[dict[str, Any]]] = {"route": [], "writes": []}
    state: dict[str, Any] = {"route_changed": False}

    def _route(pool: Any, **command: Any) -> Any:
        calls["route"].append(command)
        repository = type(
            "Repo",
            (),
            {
                "id": _REPOSITORY_ID,
                "workspace_id": _WORKSPACE_ID,
                "metadata": None,
                "identity": type("Identity", (), {"github_repository_id": _GITHUB_REPOSITORY_ID})(),
            },
        )()
        return type(
            "Route",
            (),
            {
                "repository": repository,
                "installation_id": _INSTALLATION_ID,
                "github_installation_id": _EXTERNAL_INSTALLATION_ID,
            },
        )()

    monkeypatch.setattr(
        github_reconciliation, "resolve_system_repository_installation_route", _route
    )
    return calls, state


def test_malformed_commands_are_classified_before_any_state_is_touched() -> None:
    github = FakeGitHubAppClient(issue=_issue_observation())
    with pytest.raises(InvalidCommandError):
        github_reconciliation.observe_repository_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            workspace_id="not-a-uuid",  # type: ignore[arg-type]
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    with pytest.raises(InvalidCommandError):
        github_reconciliation.observe_repository_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=0,
        )
    assert github.address_calls == []
    assert github.issue_calls == []


def test_the_observation_runs_both_reads_through_one_resolved_route(route_seam) -> None:
    calls, _state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation())

    observation = github_reconciliation.observe_repository_issue(
        _POOL,
        github,  # type: ignore[arg-type]
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )

    # Exactly ONE route resolution: the address proof and the issue request
    # carry the same installation identity.
    assert len(calls["route"]) == 1
    assert github.address_calls == [
        {
            "github_installation_id": _EXTERNAL_INSTALLATION_ID,
            "github_repository_id": _GITHUB_REPOSITORY_ID,
        }
    ]
    assert github.issue_calls == [
        {
            "github_installation_id": _EXTERNAL_INSTALLATION_ID,
            "owner_login": "octocat",
            "repository_name": "hello-world",
            "issue_number": _ISSUE_NUMBER,
        }
    ]
    assert observation.issue_observation.github_issue_id == _GITHUB_ISSUE_ID
    assert observation.facts.requirements_fingerprint == (
        __import__("hashlib").sha256(b"Found a bug\x00Steps").hexdigest()
    )


def test_the_observation_is_read_only(route_seam, monkeypatch: pytest.MonkeyPatch) -> None:
    _calls, _state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation())

    def _refuse(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("the read-only observation must not open a write phase")

    monkeypatch.setattr(github_reconciliation, "composed_transaction", _refuse)
    github_reconciliation.observe_repository_issue(
        _POOL,
        github,  # type: ignore[arg-type]
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )


def test_a_pull_request_number_is_a_conflict_not_an_issue_observation(route_seam) -> None:
    _calls, _state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation(is_pull_request=True))
    with pytest.raises(ConflictError):
        github_reconciliation.observe_repository_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )


def test_adapter_outcomes_translate_into_the_typed_vocabulary(route_seam) -> None:
    _calls, _state = route_seam
    with pytest.raises(ExternalOperationUncertainError):
        github_reconciliation.observe_repository_issue(
            _POOL,
            FakeGitHubAppClient(error=GitHubOutcomeUncertainError("unknown")),  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    with pytest.raises(ExternalOperationFailedError):
        github_reconciliation.observe_repository_issue(
            _POOL,
            FakeGitHubAppClient(error=GitHubRateLimitedError("rate limited")),  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )


def test_the_current_task_observation_binds_the_stable_identity(route_seam) -> None:
    _calls, _state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation(github_issue_id=111))
    with pytest.raises(ConflictError):
        github_reconciliation.reconcile_current_task_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            task=_TASK,
            issue_number=_ISSUE_NUMBER,
        )
    assert len(github.issue_calls) == 1


def _patch_write_phase(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub the composed write-phase contexts (collaborators are fakes)."""
    import contextlib

    monkeypatch.setattr(
        github_reconciliation, "composed_transaction", lambda pool: contextlib.nullcontext(pool)
    )
    monkeypatch.setattr(
        github_reconciliation, "transaction", lambda pool: contextlib.nullcontext(pool)
    )
    monkeypatch.setattr(
        github_reconciliation,
        "require_account_operational",
        lambda pool, profile_id=None, **k: None,
    )
    monkeypatch.setattr(
        github_reconciliation,
        "update_repository_metadata",
        lambda pool, repository_id, metadata=None: type(
            "Repo", (), {"id": repository_id, "metadata": metadata}
        )(),
    )


def test_a_route_rebound_between_read_and_write_is_stale_and_applies_nothing(
    route_seam, monkeypatch: pytest.MonkeyPatch
) -> None:
    _calls, state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation())
    _patch_write_phase(monkeypatch)

    def _reloaded(pool: Any, repository_id: Any) -> Any:
        # The route moved on while the reads were in flight.
        return type(
            "Repo",
            (),
            {
                "id": _REPOSITORY_ID,
                "workspace_id": _WORKSPACE_ID,
                "github_installation_id": uuid4(),
            },
        )()

    monkeypatch.setattr(github_reconciliation, "get_repository_for_update", _reloaded)
    monkeypatch.setattr(
        github_reconciliation,
        "get_workspace",
        lambda pool, profile_id=None, **kwargs: type("Ws", (), {"owner_profile_id": uuid4()})(),
    )
    with pytest.raises(StaleOperationError):
        github_reconciliation.reconcile_current_task_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            task=_TASK,
            issue_number=_ISSUE_NUMBER,
        )


def test_a_task_archived_in_flight_is_the_typed_archived_subject(
    route_seam, monkeypatch: pytest.MonkeyPatch
) -> None:
    _calls, _state = route_seam
    github = FakeGitHubAppClient(issue=_issue_observation())
    _patch_write_phase(monkeypatch)

    def _reloaded(pool: Any, repository_id: Any) -> Any:
        return type(
            "Repo",
            (),
            {
                "id": _REPOSITORY_ID,
                "workspace_id": _WORKSPACE_ID,
                "github_installation_id": _INSTALLATION_ID,
                "metadata": None,
            },
        )()

    monkeypatch.setattr(github_reconciliation, "get_repository_for_update", _reloaded)
    monkeypatch.setattr(
        github_reconciliation,
        "get_workspace",
        lambda pool, profile_id=None, **kwargs: type("Ws", (), {"owner_profile_id": uuid4()})(),
    )
    evidence = TaskIssueEvidence(
        task_id=_TASK.id,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=_GITHUB_ISSUE_ID,
        issue_number=_ISSUE_NUMBER,
        title="Found a bug",
        state=TaskIssueEvidenceState.OPEN,
        provenance=TaskIssueEvidenceProvenance.OBSERVED,
        latest_requirements_fingerprint=_FINGERPRINT,
    )
    monkeypatch.setattr(
        github_reconciliation, "lock_task_issue_evidence", lambda conn, *, task_id: evidence
    )
    monkeypatch.setattr(
        github_reconciliation,
        "update_task_issue_evidence",
        lambda conn, **kwargs: (False, True),
    )
    with pytest.raises(ArchivedSubjectError):
        github_reconciliation.reconcile_current_task_issue(
            _POOL,
            github,  # type: ignore[arg-type]
            task=_TASK,
            issue_number=_ISSUE_NUMBER,
        )


def test_the_guarded_observation_applies_change_only_evidence(
    route_seam, monkeypatch: pytest.MonkeyPatch
) -> None:
    _calls, _state = route_seam
    github = FakeGitHubAppClient(
        issue=_issue_observation(state="closed", title="Found a bug (closed)")
    )
    _patch_write_phase(monkeypatch)
    evidence = TaskIssueEvidence(
        task_id=_TASK.id,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        github_issue_id=_GITHUB_ISSUE_ID,
        issue_number=_ISSUE_NUMBER,
        title="Found a bug",
        state=__import__(
            "openorc.domain.task_issue_evidence", fromlist=["TaskIssueEvidenceState"]
        ).TaskIssueEvidenceState.OPEN,
        provenance=__import__(
            "openorc.domain.task_issue_evidence", fromlist=["TaskIssueEvidenceProvenance"]
        ).TaskIssueEvidenceProvenance.OBSERVED,
        latest_requirements_fingerprint=_FINGERPRINT,
    )

    def _reloaded(pool: Any, repository_id: Any) -> Any:
        return type(
            "Repo",
            (),
            {
                "id": _REPOSITORY_ID,
                "workspace_id": _WORKSPACE_ID,
                "github_installation_id": _INSTALLATION_ID,
                "metadata": None,
            },
        )()

    monkeypatch.setattr(github_reconciliation, "get_repository_for_update", _reloaded)
    monkeypatch.setattr(
        github_reconciliation,
        "get_workspace",
        lambda pool, profile_id=None, **kwargs: type("Ws", (), {"owner_profile_id": uuid4()})(),
    )
    monkeypatch.setattr(
        github_reconciliation, "lock_task_issue_evidence", lambda conn, *, task_id: evidence
    )
    applied: dict[str, Any] = {}

    def _update(conn: Any, **kwargs: Any) -> tuple[bool, bool]:
        applied.update(kwargs)
        return True, False

    monkeypatch.setattr(github_reconciliation, "update_task_issue_evidence", _update)

    result = github_reconciliation.reconcile_current_task_issue(
        _POOL,
        github,  # type: ignore[arg-type]
        task=_TASK,
        issue_number=_ISSUE_NUMBER,
    )

    # The guarded write keyed by the exact Task, change-only semantics
    # reported truthfully.
    assert applied["task_id"] == _TASK.id
    assert applied["github_issue_id"] == _GITHUB_ISSUE_ID
    assert applied["title"] == "Found a bug (closed)"
    assert result.requirements_changed is True
    assert result.issue_state_changed is True
    assert result.previous_fingerprint == _FINGERPRINT
    assert result.archived is False
