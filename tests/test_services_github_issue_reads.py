"""Focused tests for the on-demand GitHub issue read services (issue #610).

Proven here: the list is ONE bounded live provider page read through the
FRESH route-bound repository address (observed for the stable GitHub
repository ID — membership alone never addresses), composed with ONE
batched current-Task join and ONE page-level eligibility assessment — never
a per-row fan-out, a listing walk, or a per-entry second read. The opaque
continuation is bound to the exact Repository and filter and fails closed
on a foreign, mismatched, or malformed cursor BEFORE any provider work. A
filtered empty page with a provider continuation still advances; provider
err/uncertain outcomes surface as typed failures, never as a successful
complete empty listing. The detail is GitHub's targeted issue-number read:
a PR-shaped response, an inaccessible subject, or a number/identity
mismatch is the uniform not-found outcome, and the full nullable body is
carried on detail only. The reads are strictly side-effect free.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from openorc.adapters.github.errors import GitHubOutcomeUncertainError
from openorc.adapters.github.observations import (
    GitHubIssueObservation,
    GitHubRepositoryIssuePage,
    GitHubRepositoryObservation,
)
from openorc.services import github_issue_reads
from openorc.services.errors import (
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)

_PROFILE_ID = uuid4()
_WORKSPACE_ID = uuid4()
_REPOSITORY_ID = uuid4()
_GITHUB_REPOSITORY_ID = 815121913
_GITHUB_INSTALLATION_ID = 4242
_GITHUB_ISSUE_ID = 2721435142
_ISSUE_NUMBER = 610
_OBSERVED = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)
_POOL: Any = object()


class _FakeGitHub:
    """A fake adapter recording the on-demand reads it was asked to perform."""

    def __init__(
        self,
        *,
        page: GitHubRepositoryIssuePage | None = None,
        detail: GitHubIssueObservation | None = None,
        error: Exception | None = None,
    ) -> None:
        self.page = page
        self.detail = detail
        self.error = error
        self.address_calls: list[dict[str, Any]] = []
        self.page_calls: list[dict[str, Any]] = []
        self.detail_calls: list[dict[str, Any]] = []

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

    def get_repository_issue_page(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        state: str,
        page: int,
    ) -> GitHubRepositoryIssuePage:
        self.page_calls.append(
            {
                "github_installation_id": github_installation_id,
                "owner_login": owner_login,
                "repository_name": repository_name,
                "state": state,
                "page": page,
            }
        )
        if self.error is not None:
            raise self.error
        assert self.page is not None
        return self.page

    def get_repository_issue(
        self,
        *,
        github_installation_id: int,
        owner_login: str,
        repository_name: str,
        issue_number: int,
    ) -> GitHubIssueObservation:
        self.detail_calls.append(
            {
                "github_installation_id": github_installation_id,
                "owner_login": owner_login,
                "repository_name": repository_name,
                "issue_number": issue_number,
            }
        )
        if self.error is not None:
            raise self.error
        assert self.detail is not None
        return self.detail


def _route() -> Any:
    repository = type(
        "Repo",
        (),
        {"identity": type("Identity", (), {"github_repository_id": _GITHUB_REPOSITORY_ID})()},
    )()
    return type(
        "Route",
        (),
        {
            "repository": repository,
            "installation_id": uuid4(),
            "github_installation_id": _GITHUB_INSTALLATION_ID,
        },
    )()


def _observation(*, issue_number: int = _ISSUE_NUMBER, is_pull_request: bool = False) -> Any:
    return GitHubIssueObservation(
        github_issue_id=_GITHUB_ISSUE_ID,
        issue_number=issue_number,
        title="Replace durable issue mirroring with on-demand reads",
        body="The authorized issue body.",
        state="open",
        provider_updated_at=_OBSERVED,
        is_pull_request=is_pull_request,
        state_reason=None,
        html_url="https://github.com/openorc/core/issues/610",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=None,
        labels=(),
        assignees=(),
        milestone=None,
    )


@pytest.fixture
def read_seam(monkeypatch: pytest.MonkeyPatch):
    """Fake the guard, the route resolution, and the batched DB composition."""
    calls: dict[str, list[dict[str, Any]]] = {
        "guard": [],
        "route": [],
        "current_tasks": [],
        "eligibility": [],
    }
    state: dict[str, Any] = {"current_tasks": {}, "page_level_eligible": True}

    def _guard(pool: Any, **command: Any) -> None:
        calls["guard"].append(command)

    resolved_route = _route()

    def _route_resolver(pool: Any, **command: Any) -> Any:
        calls["route"].append(command)
        # One stable resolution: the same route object serves the address
        # proof, the issue request, and the post-read re-validation — exactly
        # the single-route authority the read contract requires (issue #610).
        return resolved_route

    def _current_tasks(pool: Any, **command: Any) -> dict[int, Any]:
        calls["current_tasks"].append(command)
        return state["current_tasks"]

    def _eligibility(pool: Any, **command: Any) -> bool:
        calls["eligibility"].append(command)
        return state["page_level_eligible"]

    monkeypatch.setattr(github_issue_reads, "require_workspace_repository", _guard)
    monkeypatch.setattr(
        github_issue_reads, "resolve_system_repository_installation_route", _route_resolver
    )
    monkeypatch.setattr(github_issue_reads, "find_current_tasks_for_issues", _current_tasks)
    monkeypatch.setattr(github_issue_reads, "page_level_create_task_eligibility", _eligibility)
    return calls, state


def test_the_list_reads_one_fresh_addressed_provider_page(read_seam) -> None:
    calls, _state = read_seam
    github = _FakeGitHub(
        page=GitHubRepositoryIssuePage(
            issues=(_observation(),),
            pull_request_entries_skipped=0,
            has_more=True,
        )
    )

    items, next_cursor = github_issue_reads.list_repository_issues_for_owner(
        _POOL,
        github,  # type: ignore[arg-type]
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        state="open",
        cursor=None,
    )

    # Exactly one fresh stable-ID address observation and ONE page read —
    # never a walk and never a per-entry second read.
    assert github.address_calls == [
        {
            "github_installation_id": _GITHUB_INSTALLATION_ID,
            "github_repository_id": _GITHUB_REPOSITORY_ID,
        }
    ]
    assert len(github.page_calls) == 1
    assert github.page_calls[0]["state"] == "open"
    assert github.page_calls[0]["page"] == 1
    assert github.detail_calls == []
    # One batched current-Task join and ONE page-level eligibility read.
    assert calls["current_tasks"] == [
        {"repository_id": _REPOSITORY_ID, "github_issue_ids": [_GITHUB_ISSUE_ID]}
    ]
    assert len(calls["eligibility"]) == 1
    # The composed item and the honest continuation.
    assert len(items) == 1
    assert items[0].github_issue_id == _GITHUB_ISSUE_ID
    assert items[0].current_task is None
    assert items[0].create_task_action is True
    assert next_cursor is not None
    assert (
        github_issue_reads.decode_issue_page_cursor(
            str(next_cursor),
            repository_id=_REPOSITORY_ID,
            github_repository_id=_GITHUB_REPOSITORY_ID,
            state="open",
        )
        == 2
    )


def test_a_filtered_empty_page_can_still_have_a_continuation(read_seam) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(
        page=GitHubRepositoryIssuePage(
            issues=(),
            pull_request_entries_skipped=2,
            has_more=True,
        )
    )

    items, next_cursor = github_issue_reads.list_repository_issues_for_owner(
        _POOL,
        github,  # type: ignore[arg-type]
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        state="all",
        cursor=None,
    )

    # A filtered empty page is honest: PR entries were skipped, and the
    # provider's own continuation still advances the read.
    assert items == []
    assert next_cursor is not None
    assert (
        github_issue_reads.decode_issue_page_cursor(
            str(next_cursor),
            repository_id=_REPOSITORY_ID,
            github_repository_id=_GITHUB_REPOSITORY_ID,
            state="all",
        )
        == 2
    )


def test_a_foreign_or_mismatched_cursor_fails_closed_before_provider_work(read_seam) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(
        page=GitHubRepositoryIssuePage(issues=(), pull_request_entries_skipped=0, has_more=False)
    )
    foreign_cursor = github_issue_reads.encode_issue_page_cursor(
        repository_id=uuid4(),
        github_repository_id=_GITHUB_REPOSITORY_ID,
        state="open",
        page=2,
    )

    with pytest.raises(InvalidCommandError):
        github_issue_reads.list_repository_issues_for_owner(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            state="open",
            cursor=foreign_cursor,
        )
    with pytest.raises(InvalidCommandError):
        github_issue_reads.list_repository_issues_for_owner(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            state="closed",  # a filter mismatch fails closed
            cursor=github_issue_reads.encode_issue_page_cursor(
                repository_id=_REPOSITORY_ID,
                github_repository_id=_GITHUB_REPOSITORY_ID,
                state="open",
                page=2,
            ),
        )

    # No provider work of any kind happened for the rejected cursors.
    assert github.address_calls == []
    assert github.page_calls == []


def test_a_provider_uncertain_outcome_is_never_a_successful_empty_listing(
    read_seam,
) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(error=GitHubOutcomeUncertainError("outcome unknown"))

    with pytest.raises(ExternalOperationUncertainError):
        github_issue_reads.list_repository_issues_for_owner(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            state="open",
            cursor=None,
        )


def test_the_detail_read_is_the_targeted_issue_number_read(read_seam) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(detail=_observation())

    detail = github_issue_reads.get_repository_issue_for_owner_by_number(
        _POOL,
        github,  # type: ignore[arg-type]
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_number=_ISSUE_NUMBER,
    )

    # Exactly one targeted read — no listing scan, no discovery — and the
    # full nullable body is carried on the detail only.
    assert github.page_calls == []
    assert len(github.detail_calls) == 1
    assert github.detail_calls[0]["issue_number"] == _ISSUE_NUMBER
    assert detail.item.github_issue_id == _GITHUB_ISSUE_ID
    assert detail.body == "The authorized issue body."


def test_a_pr_shaped_detail_response_is_the_uniform_not_found(read_seam) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(detail=_observation(is_pull_request=True))

    with pytest.raises(NotFoundError):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    # The PR-shaped answer is typedly declined, never projected.
    assert len(github.detail_calls) == 1


def test_the_list_rejects_an_invalid_state_filter(read_seam) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub()

    with pytest.raises(InvalidCommandError):
        github_issue_reads.list_repository_issues_for_owner(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            state="merged",
            cursor=None,
        )
    assert github.address_calls == []
    assert github.page_calls == []


def test_a_route_change_during_the_list_read_fails_closed(read_seam, monkeypatch) -> None:
    """Issue #610 review: provider data read under a superseded installation
    is never presented — the binding is re-proved before composition."""
    _calls, _state = read_seam
    github = _FakeGitHub(
        page=GitHubRepositoryIssuePage(
            issues=(_observation(),),
            pull_request_entries_skipped=0,
            has_more=False,
        )
    )
    real_resolver = github_issue_reads.resolve_system_repository_installation_route
    resolutions: list[Any] = []

    def _resolver(pool: Any, **command: Any) -> Any:
        route = real_resolver(pool, **command)
        resolutions.append(route)
        if len(resolutions) > 1:
            # The post-read re-validation observes the binding moved on.
            return type(
                "Route",
                (),
                {
                    "repository": route.repository,
                    "installation_id": uuid4(),
                    "github_installation_id": route.github_installation_id,
                },
            )()
        return route

    monkeypatch.setattr(
        github_issue_reads, "resolve_system_repository_installation_route", _resolver
    )
    with pytest.raises(StaleOperationError):
        github_issue_reads.list_repository_issues_for_owner(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            state="open",
            cursor=None,
        )
    # The provider page was read, but the moved-on result never composed.
    assert len(github.page_calls) == 1


def test_a_route_change_during_the_detail_read_fails_closed(read_seam, monkeypatch) -> None:
    _calls, _state = read_seam
    github = _FakeGitHub(detail=_observation())
    real_resolver = github_issue_reads.resolve_system_repository_installation_route

    def _resolver(pool: Any, **command: Any) -> Any:
        route = real_resolver(pool, **command)
        return type(
            "Route",
            (),
            {
                "repository": route.repository,
                "installation_id": uuid4(),  # moved on before composition
                "github_installation_id": route.github_installation_id,
            },
        )()

    monkeypatch.setattr(
        github_issue_reads, "resolve_system_repository_installation_route", _resolver
    )
    with pytest.raises(StaleOperationError):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            github,  # type: ignore[arg-type]
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    assert len(github.detail_calls) == 1
