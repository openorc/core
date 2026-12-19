"""Transport tests for the authorized GitHub issue read surface (issue #375).

Route-level coverage of the HTTP mapping: the bounded list envelope with its
opaque deterministic cursor, the default-open state filter, the list/detail
body difference (no issue body in list items; the full nullable body on the
detail), the ownership-separated structure with native GitHub names and the
composed relation totals, the backend-generated ``create_task`` action, and
the uniform 401/404 outcomes including cross-Workspace isolation. The reads
are database-only and side-effect free — the service seam proves delegation
and the transport proves the wire.
"""

from __future__ import annotations

import base64
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient

from openorc.api.app import create_app
from openorc.api.dependencies import authentication as authentication_dependency
from openorc.api.routers import github_issues as github_issues_router
from openorc.domain.github_issue_relations import RelatedIssueEndpoint
from openorc.domain.github_issues import (
    GitHubIssueIdentity,
    GitHubIssueLabel,
    GitHubIssueMilestone,
    GitHubIssueProjection,
    GitHubIssueState,
    GitHubIssueUserRef,
    github_issue_requirements_fingerprint,
)
from openorc.domain.ownership import Profile
from openorc.services import github_issue_reads
from openorc.services.errors import NotFoundError
from openorc.services.github_issue_reads import RepositoryIssueDetail, RepositoryIssueListItem

_OBSERVED = datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC)
_FINGERPRINT = github_issue_requirements_fingerprint("Found a bug", "Steps")


def _projection(
    workspace_id: Any,
    repository_id: Any,
    *,
    body: str | None = "Steps",
    hierarchy_observed: bool = True,
    dependencies_observed: bool = True,
) -> Any:
    return GitHubIssueProjection(
        id=uuid.uuid4(),
        workspace_id=workspace_id,
        repository_id=repository_id,
        identity=GitHubIssueIdentity(github_issue_id=6550419907),
        issue_number=375,
        title="Example issue",
        body=body,
        state=GitHubIssueState.OPEN,
        requirements_fingerprint=_FINGERPRINT,
        provider_updated_at=_OBSERVED,
        created_at=_OBSERVED,
        updated_at=_OBSERVED,
        state_reason=None,
        html_url="https://github.com/example/repo/issues/375",
        provider_created_at=_OBSERVED,
        provider_closed_at=None,
        user=GitHubIssueUserRef(id=501, login="octocat"),
        labels=(GitHubIssueLabel(id=11, name="bug", color="d73a4a", description=None),),
        assignees=(),
        milestone=GitHubIssueMilestone(
            id=13,
            number=7,
            title="v1",
            state="open",
            html_url="https://github.com/example/repo/milestone/7",
            description=None,
            due_on=None,
        ),
        hierarchy_observed_at=_OBSERVED if hierarchy_observed else None,
        dependencies_observed_at=_OBSERVED if dependencies_observed else None,
    )


def _item(
    workspace_id: Any,
    repository_id: Any,
    *,
    body: str | None = "Steps",
    hierarchy_observed: bool = True,
    dependencies_observed: bool = True,
) -> RepositoryIssueListItem:
    return RepositoryIssueListItem(
        projection=_projection(
            workspace_id,
            repository_id,
            body=body,
            hierarchy_observed=hierarchy_observed,
            dependencies_observed=dependencies_observed,
        ),
        parent=None,
        sub_issues=(RelatedIssueEndpoint(github_repository_id=42, github_issue_id=100),),
        blocked_by=(),
        resolved_related={},
        current_task=None,
        create_task_action=True,
    )


@pytest.fixture
def owner_profile() -> Profile:
    return Profile(id=uuid.uuid4(), created_at=_OBSERVED)


@pytest.fixture
def service_seam(monkeypatch: pytest.MonkeyPatch):
    def _make(
        *,
        list_items: list[RepositoryIssueListItem] | None = None,
        list_cursor: str | None = None,
        detail: RepositoryIssueDetail | None = None,
        number_detail: RepositoryIssueDetail | None = None,
        list_error: Exception | None = None,
        detail_error: Exception | None = None,
        number_error: Exception | None = None,
    ) -> dict[str, Any]:
        seam: dict[str, Any] = {"lists": [], "details": [], "number_details": []}

        def _fake_get_database_pool(settings: Any) -> object:
            return object()

        def _list(pool: Any, **command: Any) -> Any:
            seam["lists"].append(command)
            if list_error is not None:
                raise list_error
            return (list_items or [], list_cursor)

        def _detail(pool: Any, **command: Any) -> Any:
            seam["details"].append(command)
            if detail_error is not None:
                raise detail_error
            assert detail is not None
            return detail

        def _detail_by_number(pool: Any, **command: Any) -> Any:
            seam["number_details"].append(command)
            if number_error is not None:
                raise number_error
            assert number_detail is not None
            return number_detail

        monkeypatch.setattr(github_issues_router, "get_database_pool", _fake_get_database_pool)
        monkeypatch.setattr(github_issue_reads, "list_repository_issues_for_owner", _list)
        monkeypatch.setattr(github_issue_reads, "get_repository_issue_for_owner", _detail)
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


def test_the_list_envelope_is_bounded_state_filtered_and_cursor_paged(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    items = [_item(workspace_id, repository_id)]
    cursor = base64.urlsafe_b64encode(b"n:375").decode("ascii")
    seam = service_seam(list_items=items, list_cursor=cursor)
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues")

    assert response.status_code == 200
    body = response.json()
    assert body["next_cursor"] == cursor
    assert len(body["items"]) == 1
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
    cursor = base64.urlsafe_b64encode(b"n:41").decode("ascii")

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues",
        params={"state": "all", "cursor": cursor},
    )

    assert response.status_code == 200
    assert response.json() == {"items": [], "next_cursor": None}
    assert seam["lists"][0]["state"] == "all"
    assert seam["lists"][0]["cursor"] == cursor


def test_list_items_carry_the_github_block_without_a_body_and_the_openorc_block(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    service_seam(list_items=[_item(workspace_id, repository_id)])
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues")

    item = response.json()["items"][0]
    github_block = item["github"]
    # Native names/types preserved verbatim; no full issue body in list items.
    assert github_block["id"] == 6550419907
    assert github_block["number"] == 375
    assert github_block["title"] == "Example issue"
    assert "body" not in github_block
    assert github_block["state"] == "open"
    assert github_block["html_url"] == "https://github.com/example/repo/issues/375"
    assert github_block["created_at"] is not None
    assert github_block["user"] == {"id": 501, "login": "octocat"}
    assert github_block["labels"] == [
        {"id": 11, "name": "bug", "color": "d73a4a", "description": None}
    ]
    assert github_block["milestone"]["number"] == 7
    # Both families observed here: the observed sub-issue collection with its
    # durable total, and the observed-empty dependency collection.
    assert github_block["sub_issues_total"] == 1
    assert github_block["sub_issues"] == [
        {
            "github_repository_id": 42,
            "github_issue_id": 100,
            "number": None,
            "title": None,
            "state": None,
            "html_url": None,
        }
    ]
    assert github_block["blocked_by"] == []
    assert github_block["blocked_by_total"] == 0
    openorc_block = item["openorc"]
    assert openorc_block["workspace_id"] == str(workspace_id)
    assert openorc_block["repository_id"] == str(repository_id)
    assert openorc_block["current_task"] is None
    assert openorc_block["actions"] == ["create_task"]


def test_the_detail_carries_the_full_nullable_body_and_the_same_fact_set(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    item = _item(workspace_id, repository_id, body=None)
    detail = RepositoryIssueDetail(item=item)
    seam = service_seam(detail=detail)
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/{item.projection.id}"
    )

    assert response.status_code == 200
    body = response.json()
    assert body["github"]["body"] is None
    assert body["github"]["number"] == 375
    assert body["openorc"]["id"] == str(item.projection.id)
    assert seam["details"] == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "repository_id": repository_id,
            "issue_id": item.projection.id,
        }
    ]


def test_an_unobserved_relationship_family_presents_null_collections_and_totals(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    item = _item(workspace_id, repository_id, hierarchy_observed=False, dependencies_observed=False)
    service_seam(list_items=[item], detail=RepositoryIssueDetail(item=item))
    client = _client(settings_factory(), owner_profile)
    list_path = f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues"

    list_response = client.get(list_path)
    detail_response = client.get(f"{list_path}/{item.projection.id}")

    # A never-observed family is never a fabricated empty observation: null
    # collections and null totals, on both the list item and the detail.
    assert list_response.status_code == 200
    github_block = list_response.json()["items"][0]["github"]
    assert github_block["parent"] is None
    assert github_block["sub_issues"] is None
    assert github_block["sub_issues_total"] is None
    assert github_block["blocked_by"] is None
    assert github_block["blocked_by_total"] is None
    assert detail_response.status_code == 200
    detail_block = detail_response.json()["github"]
    assert detail_block["parent"] is None
    assert detail_block["sub_issues"] is None
    assert detail_block["sub_issues_total"] is None
    assert detail_block["blocked_by"] is None
    assert detail_block["blocked_by_total"] is None


def test_relationship_families_project_independently_of_each_other(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    observed_hierarchy = _item(workspace_id, repository_id, dependencies_observed=False)
    observed_dependencies = _item(workspace_id, repository_id, hierarchy_observed=False)
    service_seam(list_items=[observed_hierarchy, observed_dependencies])
    client = _client(settings_factory(), owner_profile)

    response = client.get(f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues")

    first, second = response.json()["items"][0]["github"], response.json()["items"][1]["github"]
    # Hierarchy observed, dependencies never observed.
    assert first["sub_issues_total"] == 1
    assert len(first["sub_issues"]) == 1
    assert first["blocked_by"] is None
    assert first["blocked_by_total"] is None
    # Dependencies observed (empty), hierarchy never observed.
    assert second["blocked_by"] == []
    assert second["blocked_by_total"] == 0
    assert second["sub_issues"] is None
    assert second["sub_issues_total"] is None
    assert second["parent"] is None


def test_a_malformed_state_filter_is_rejected_before_the_service(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam()
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues",
        params={"state": "everything"},
    )

    assert response.status_code == 422
    assert seam["lists"] == []


def test_a_foreign_workspace_issue_is_the_uniform_not_found(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam(detail_error=NotFoundError("not available"))
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/{uuid.uuid4()}"
    )

    assert response.status_code == 404
    assert seam["details"][0]["workspace_id"] == workspace_id


def test_the_by_number_detail_is_the_identical_canonical_detail(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    item = _item(workspace_id, repository_id)
    detail = RepositoryIssueDetail(item=item)
    seam = service_seam(detail=detail, number_detail=detail)
    client = _client(settings_factory(), owner_profile)
    issue_base = f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues"

    uuid_response = client.get(f"{issue_base}/{item.projection.id}")
    number_response = client.get(f"{issue_base}/by-number/{item.projection.issue_number}")

    # The issue number is an alternate scoped read address for the same
    # durable projection: identical canonical detail, including the stable
    # GitHub identity and the internal projection UUID.
    assert uuid_response.status_code == 200
    assert number_response.status_code == 200
    assert number_response.json() == uuid_response.json()
    assert number_response.json()["github"]["id"] == item.projection.identity.github_issue_id
    assert number_response.json()["github"]["number"] == item.projection.issue_number
    assert number_response.json()["openorc"]["id"] == str(item.projection.id)
    assert number_response.json()["openorc"]["actions"] == ["create_task"]
    assert seam["number_details"] == [
        {
            "profile_id": owner_profile.id,
            "workspace_id": workspace_id,
            "repository_id": repository_id,
            "issue_number": item.projection.issue_number,
        }
    ]


def test_a_missing_or_foreign_by_number_projection_is_the_uniform_not_found(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam(number_error=NotFoundError("not available"))
    client = _client(settings_factory(), owner_profile)

    response = client.get(
        f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues/by-number/375"
    )

    assert response.status_code == 404
    assert seam["number_details"][0]["workspace_id"] == workspace_id


def test_an_out_of_domain_by_number_path_is_rejected_before_the_service(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    seam = service_seam()
    client = _client(settings_factory(), owner_profile)
    issue_base = f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues"

    zero_response = client.get(f"{issue_base}/by-number/0")
    negative_response = client.get(f"{issue_base}/by-number/-1")
    non_integer_response = client.get(f"{issue_base}/by-number/not-a-number")
    # The documented positive-integer number is bounded by the persisted
    # numeric domain (PostgreSQL bigint): an oversized positive integer is
    # also out-of-domain and never reaches the service.
    oversized_response = client.get(f"{issue_base}/by-number/{2**63}")

    # The documented positive-integer number is path-validated before any
    # service invocation; out-of-domain or malformed values are the normal
    # 422 input contract, never a lookup attempt.
    assert zero_response.status_code == 422
    assert negative_response.status_code == 422
    assert non_integer_response.status_code == 422
    assert oversized_response.status_code == 422
    assert seam["number_details"] == []
