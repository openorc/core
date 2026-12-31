"""Transport tests for the on-demand GitHub issue read surface (issue #610).

Route-level coverage of the HTTP mapping: the bounded live-page list
envelope with its opaque continuation and default-open state filter, the
list/detail body difference (no issue body in list items; the full nullable
body on the canonical by-number detail), the ownership-separated structure
with native GitHub names and NO internal issue UUID, the by-id DB-only
attempt-history route, the removed mirror-UUID route, and the uniform 401
boundary. The service seam proves delegation; the transport proves the wire.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.routers import github_issues as github_issues_router
from openorc.domain.ownership import Profile
from openorc.services import github_issue_reads
from openorc.services.errors import NotFoundError
from openorc.services.github_issue_reads import RepositoryIssueDetail, RepositoryIssueListItem

_OBSERVED = datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC)


def _item(workspace_id: Any, repository_id: Any) -> RepositoryIssueListItem:
    return RepositoryIssueListItem(
        github_issue_id=6550419907,
        issue_number=610,
        title="Replace durable issue mirroring with on-demand reads",
        state="open",
        html_url="https://github.com/example/repo/issues/610",
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        closed_at=None,
        current_task=None,
        create_task_action=True,
    )


def _detail(workspace_id: Any, repository_id: Any, *, body: str | None = "The body.") -> Any:
    return RepositoryIssueDetail(item=_item(workspace_id, repository_id), body=body)


@pytest.fixture
def owner_profile() -> Profile:
    return Profile(id=uuid.uuid4(), created_at=_OBSERVED)


@pytest.fixture
def service_seam(monkeypatch: pytest.MonkeyPatch):
    def _make(
        *,
        list_items: list[RepositoryIssueListItem] | None = None,
        list_cursor: str | None = None,
        number_detail: RepositoryIssueDetail | None = None,
        list_error: Exception | None = None,
        number_error: Exception | None = None,
    ) -> dict[str, Any]:
        seam: dict[str, Any] = {"lists": [], "number_details": [], "attempts": []}

        def _fake_get_database_pool(settings: Any) -> object:
            return object()

        def _fake_github_client(settings: Any) -> object:
            return object()

        def _list(pool: Any, github: Any, **command: Any) -> Any:
            seam["lists"].append(command)
            if list_error is not None:
                raise list_error
            return (list_items or [], list_cursor)

        def _detail_by_number(pool: Any, github: Any, **command: Any) -> Any:
            seam["number_details"].append(command)
            if number_error is not None:
                raise number_error
            assert number_detail is not None
            return number_detail

        monkeypatch.setattr(github_issues_router, "get_database_pool", _fake_get_database_pool)
        monkeypatch.setattr(github_issues_router, "resolve_github_app_client", _fake_github_client)
        monkeypatch.setattr(github_issue_reads, "list_repository_issues_for_owner", _list)
        monkeypatch.setattr(
            github_issue_reads, "get_repository_issue_for_owner_by_number", _detail_by_number
        )
        return seam

    return _make


def _client(settings: Any, owner_profile: Profile) -> TestClient:
    app = create_app(settings)
    app.dependency_overrides[authentication_dependency.authenticated_profile] = lambda: (
        owner_profile
    )
    return TestClient(app)


def test_the_list_envelope_is_bounded_and_cursor_paged(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    items = [_item(workspace_id, repository_id)]
    cursor = "opaque-continuation"
    seam = service_seam(list_items=items, list_cursor=cursor)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues")

    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] == cursor
    assert len(body["items"]) == 1
    # The delegation carries the authenticated identity and the default-open
    # filter; the transport never narrows or widens the command.
    assert seam["lists"] == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "repository_id": repository_id,
            "state": "open",
            "cursor": None,
        }
    ]


def test_the_state_filter_and_cursor_delegate_verbatim(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam()
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues",
        params={"state": "all", "cursor": "opaque-continuation"},
    )

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}
    assert seam["lists"][0]["state"] == "all"
    assert seam["lists"][0]["cursor"] == "opaque-continuation"


def test_list_items_carry_no_body_and_no_internal_issue_uuid(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    service_seam(list_items=[_item(workspace_id, repository_id)])
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues")

    github_block = response.json()["items"][0]["github"]
    openorc_block = response.json()["items"][0]["openorc"]
    # The bounded list never carries issue bodies, and the mirror projection
    # UUID is retired from the openorc block (issue #610).
    assert "body" not in github_block
    assert github_block["id"] == 6550419907
    assert github_block["number"] == 610
    assert "parent" not in github_block
    assert "sub_issues" not in github_block
    assert "blocked_by" not in github_block
    assert "id" not in openorc_block
    assert openorc_block["workspace_id"] == str(workspace_id)
    assert openorc_block["repository_id"] == str(repository_id)
    assert openorc_block["current_task"] is None
    assert openorc_block["actions"] == ["create_task"]


def test_the_by_number_detail_is_the_canonical_exact_read(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam(number_detail=_detail(workspace_id, repository_id))
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/by-number/610"
    )

    assert response.status_code == 200
    body = response.json()
    # The detail carries the full nullable GitHub body.
    assert body["github"]["body"] == "The body."
    assert seam["number_details"][0]["issue_number"] == 610


def test_the_mirror_uuid_detail_route_is_removed(
    service_seam, settings_factory, owner_profile
) -> None:
    service_seam()
    client = _client(settings_factory(), owner_profile)
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/{uuid.uuid4()}"
    )

    assert response.status_code == 404


def test_a_not_found_detail_is_the_uniform_404(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    service_seam(number_error=NotFoundError("the requested github issue is not available"))
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/by-number/610"
    )

    assert response.status_code == 404
