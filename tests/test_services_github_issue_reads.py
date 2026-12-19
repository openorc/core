"""Focused tests for the authorized GitHub issue read services (issue #546).

Proven here: the additive repository-scoped by-number detail read is the
same authorized composition as the established UUID read — the exact
Owner authorization guard first, then the projection resolved only within
the proven Repository's durable projection through the existing
repository-local unique persistence helper, composed into the identical
read model (internal projection UUID, stable GitHub identity, current Task
and offered ``create_task`` action). Also proven: the uniform not-found for
a missing or foreign projection, the closed-fail invalid-input contract
before any guard or persistence call, and that the read is database-only
and side-effect free.

The read helper fakes are deliberately narrow: any un-faked persistence
call (for example the bounded list scan or a live-GitHub adapter path)
would fail loudly against the inert pool, so the asserted call records
prove the focused unique lookup and the absence of scans, refreshes and
mutations. The persistence uniqueness/lookup matrix itself is owned by
``tests/test_persistence_github_issues.py`` and is never re-proven here.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from openorc.domain.github_issues import (
    GitHubIssueIdentity,
    GitHubIssueProjection,
    GitHubIssueState,
    github_issue_requirements_fingerprint,
)
from openorc.services import github_issue_reads
from openorc.services.errors import InvalidCommandError, NotFoundError

_OBSERVED = datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC)
_FINGERPRINT = github_issue_requirements_fingerprint("Found a bug", "Steps")
_PROFILE_ID = uuid.uuid4()
_WORKSPACE_ID = uuid.uuid4()
_REPOSITORY_ID = uuid.uuid4()
_ISSUE_NUMBER = 546
_POOL: Any = object()  # The read services never touch the pool beyond the fakes.
_GITHUB_ISSUE_ID = 2721435142


def _projection(
    *,
    repository_id: Any = _REPOSITORY_ID,
    issue_number: int = _ISSUE_NUMBER,
) -> GitHubIssueProjection:
    return GitHubIssueProjection(
        id=uuid.uuid4(),
        workspace_id=_WORKSPACE_ID,
        repository_id=repository_id,
        identity=GitHubIssueIdentity(github_issue_id=_GITHUB_ISSUE_ID),
        issue_number=issue_number,
        title="Add repository-scoped GitHub issue lookup by issue number",
        body="Resolve the durable projection by number.",
        state=GitHubIssueState.OPEN,
        requirements_fingerprint=_FINGERPRINT,
        provider_updated_at=_OBSERVED,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        state_reason=None,
        html_url="https://github.com/openorc/core/issues/546",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=None,
        labels=(),
        assignees=(),
        milestone=None,
        hierarchy_observed_at=_OBSERVED,
        dependencies_observed_at=None,
    )


def _detail(pool: Any, *, issue_id: Any = None, issue_number: int = _ISSUE_NUMBER) -> Any:
    if issue_id is None:
        return github_issue_reads.get_repository_issue_for_owner_by_number(
            pool,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=issue_number,
        )
    return github_issue_reads.get_repository_issue_for_owner(
        pool,
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        repository_id=_REPOSITORY_ID,
        issue_id=issue_id,
    )


@pytest.fixture
def read_seam(monkeypatch: pytest.MonkeyPatch):
    """Fake the guard and the focused read-only persistence boundary."""
    calls: dict[str, list[dict[str, Any]]] = {
        "guard": [],
        "by_id": [],
        "by_number": [],
        "parent": [],
        "sub_issues": [],
        "blocked_by": [],
        "related_repository": [],
        "current_task": [],
        "eligibility": [],
    }
    state: dict[str, Any] = {"projection": None, "owned_repository_id": _REPOSITORY_ID}

    def _guard(pool: Any, **command: Any) -> None:
        calls["guard"].append(command)
        if command["repository_id"] != state["owned_repository_id"]:
            raise NotFoundError("the requested repository is not available in this workspace")

    def _by_id(pool: Any, **command: Any) -> Any:
        calls["by_id"].append(command)
        projection = state["projection"]
        if command["workspace_id"] != _WORKSPACE_ID or command["repository_id"] != _REPOSITORY_ID:
            return None
        if projection is None or projection.id != command["issue_id"]:
            return None
        return projection

    def _by_number(pool: Any, **command: Any) -> Any:
        calls["by_number"].append(command)
        projection = state["projection"]
        if projection is None:
            return None
        # The durable projection is repository-local: it resolves only when
        # the addressed repository is the projection's own repository.
        if projection.repository_id != command["repository_id"]:
            return None
        if projection.issue_number != command["issue_number"]:
            return None
        return projection

    def _parent(pool: Any, **command: Any) -> None:
        calls["parent"].append(command)
        return None

    def _sub_issues(pool: Any, **command: Any) -> tuple[()]:
        calls["sub_issues"].append(command)
        return ()

    def _blocked_by(pool: Any, **command: Any) -> tuple[()]:
        calls["blocked_by"].append(command)
        return ()

    def _related_repository(pool: Any, **command: Any) -> None:
        calls["related_repository"].append(command)
        return None

    def _current_task(pool: Any, **command: Any) -> None:
        calls["current_task"].append(command)
        return None

    def _eligibility(pool: Any, **command: Any) -> bool:
        calls["eligibility"].append(command)
        return True

    monkeypatch.setattr(github_issue_reads, "require_workspace_repository", _guard)
    monkeypatch.setattr(github_issue_reads, "find_github_issue_by_id", _by_id)
    monkeypatch.setattr(github_issue_reads, "find_github_issue_by_number", _by_number)
    monkeypatch.setattr(github_issue_reads, "find_github_issue_parent_edge", _parent)
    monkeypatch.setattr(github_issue_reads, "find_github_issue_sub_issue_edges", _sub_issues)
    monkeypatch.setattr(github_issue_reads, "list_github_issue_blocked_by_edges", _blocked_by)
    monkeypatch.setattr(
        github_issue_reads, "find_repository_by_github_identity", _related_repository
    )
    monkeypatch.setattr(github_issue_reads, "find_current_task_for_issue", _current_task)
    monkeypatch.setattr(github_issue_reads, "durably_eligible_for_create_task_action", _eligibility)
    return {"calls": calls, "state": state}


def test_by_number_and_uuid_reads_resolve_the_same_authorized_detail(read_seam) -> None:
    projection = _projection()
    read_seam["state"]["projection"] = projection

    by_number = _detail(object())
    by_uuid = _detail(object(), issue_id=projection.id)

    assert by_number == by_uuid
    assert by_number.item.projection is projection
    assert by_number.item.projection.id == projection.id
    assert by_number.item.projection.identity.github_issue_id == _GITHUB_ISSUE_ID
    assert by_number.item.create_task_action is True
    assert by_number.item.current_task is None

    # Both reads prove the exact Workspace/Repository scope first.
    expected_guard = {
        "profile_id": _PROFILE_ID,
        "workspace_id": _WORKSPACE_ID,
        "repository_id": _REPOSITORY_ID,
    }
    assert read_seam["calls"]["guard"] == [expected_guard, expected_guard]
    # The number resolved only within the proven Repository's projection,
    # through the focused unique lookups (no list scan, no live GitHub call,
    # no mutation — the only recorded composition calls are read-side).
    assert read_seam["calls"]["by_number"] == [
        {"repository_id": _REPOSITORY_ID, "issue_number": _ISSUE_NUMBER}
    ]
    assert read_seam["calls"]["by_id"] == [
        {
            "workspace_id": _WORKSPACE_ID,
            "repository_id": _REPOSITORY_ID,
            "issue_id": projection.id,
        }
    ]
    for name in ("parent", "sub_issues", "blocked_by", "current_task", "eligibility"):
        assert len(read_seam["calls"][name]) == 2
    assert read_seam["calls"]["related_repository"] == []


def test_the_by_number_lookup_is_scoped_to_the_proven_repository(read_seam) -> None:
    # The same issue number in another repository of this Workspace is never
    # returned: the guard resolves the addressed repository, and the lookup
    # happens only against that repository's own durable projection.
    read_seam["state"]["projection"] = _projection(repository_id=uuid.uuid4())

    with pytest.raises(NotFoundError, match="not available in this repository"):
        _detail(object())

    assert read_seam["calls"]["guard"] == [
        {
            "profile_id": _PROFILE_ID,
            "workspace_id": _WORKSPACE_ID,
            "repository_id": _REPOSITORY_ID,
        }
    ]
    assert read_seam["calls"]["by_number"] == [
        {"repository_id": _REPOSITORY_ID, "issue_number": _ISSUE_NUMBER}
    ]


def test_a_foreign_repository_is_the_uniform_not_found_before_any_lookup(
    read_seam,
) -> None:
    foreign_repository_id = uuid.uuid4()

    with pytest.raises(
        NotFoundError, match="the requested repository is not available in this workspace"
    ):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=foreign_repository_id,
            issue_number=_ISSUE_NUMBER,
        )

    assert read_seam["calls"]["guard"] == [
        {
            "profile_id": _PROFILE_ID,
            "workspace_id": _WORKSPACE_ID,
            "repository_id": foreign_repository_id,
        }
    ]
    # The uniform anti-probing refusal ran before any persistence lookup.
    assert read_seam["calls"]["by_number"] == []


def test_a_missing_projection_is_the_uniform_not_found(read_seam) -> None:
    read_seam["state"]["projection"] = None

    with pytest.raises(NotFoundError, match="not available in this repository"):
        _detail(object())
    with pytest.raises(NotFoundError, match="not available in this repository"):
        _detail(object(), issue_id=uuid.uuid4())

    # A missing projection maps to the established inaccessible-subject
    # outcome on both read addresses.
    assert len(read_seam["calls"]["guard"]) == 2
    assert len(read_seam["calls"]["by_number"]) == 1
    assert len(read_seam["calls"]["by_id"]) == 1


@pytest.mark.parametrize("bad_number", [0, -1, 5.0, "546", True, None, 2**63, 2**64])
def test_invalid_numbers_fail_closed_before_any_call(read_seam, bad_number) -> None:
    with pytest.raises(
        InvalidCommandError,
        match="issue_number must be a positive integer within the persisted numeric domain",
    ):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=bad_number,
        )

    # Out-of-domain numbers never reach the guard or the persistence layer.
    assert read_seam["calls"]["guard"] == []
    assert read_seam["calls"]["by_number"] == []


def test_invalid_identity_inputs_fail_closed_before_any_call(read_seam) -> None:
    with pytest.raises(InvalidCommandError):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            profile_id="not-a-uuid",  # type: ignore[arg-type]
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number=_ISSUE_NUMBER,
        )
    with pytest.raises(InvalidCommandError):
        github_issue_reads.get_repository_issue_for_owner_by_number(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_number="546",  # type: ignore[arg-type]
        )
    with pytest.raises(InvalidCommandError):
        github_issue_reads.get_repository_issue_for_owner(
            _POOL,
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            repository_id=_REPOSITORY_ID,
            issue_id="not-a-uuid",  # type: ignore[arg-type]
        )

    assert read_seam["calls"]["guard"] == []
    assert read_seam["calls"]["by_number"] == []
    assert read_seam["calls"]["by_id"] == []
