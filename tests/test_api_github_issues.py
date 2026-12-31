"""Transport tests for the authorized GitHub issue read surface (issue #375).

Route-level coverage of the HTTP mapping: the bounded list envelope with its
opaque deterministic cursor, the default-open state filter, the list/detail
body difference (no issue body in list items; the full nullable body on the
detail), the ownership-separated structure with native GitHub names, the
retained legacy relation fields presented as null/unavailable (issue #609),
the backend-generated ``create_task`` action, and the uniform 401/404
outcomes including cross-Workspace isolation. The reads are database-only
and side-effect free — the service seam proves delegation and the transport
proves the wire.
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


def _projection(workspace_id: Any, repository_id: Any, *, body: str | None = "Steps") -> Any:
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
        hierarchy_observed_at=None,
        dependencies_observed_at=None,
    )


def _item(
    workspace_id: Any, repository_id: Any, *, body: str | None = "Steps"
) -> RepositoryIssueListItem:
    return RepositoryIssueListItem(
        projection=_projection(workspace_id, repository_id, body=body),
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
    # Issue #609: the retained legacy relation fields present as
    # null/unavailable — never stale edges, never invented empty sets.
    assert github_block["parent"] is None
    assert github_block["sub_issues"] is None
    assert github_block["sub_issues_total"] is None
    assert github_block["blocked_by"] is None
    assert github_block["blocked_by_total"] is None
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


def test_the_retained_legacy_relation_fields_present_null_on_every_read(
    service_seam, settings_factory, owner_profile
) -> None:
    workspace_id = uuid.uuid4()
    repository_id = uuid.uuid4()
    item = _item(workspace_id, repository_id)
    detail = RepositoryIssueDetail(item=item)
    service_seam(list_items=[item], detail=detail, number_detail=detail)
    client = _client(settings_factory(), owner_profile)
    list_path = f"/api/v1/workspaces/{workspace_id}/repositories/{repository_id}/issues"

    list_response = client.get(list_path)
    detail_response = client.get(f"{list_path}/{item.projection.id}")
    number_response = client.get(f"{list_path}/by-number/{item.projection.issue_number}")

    # The legacy fields are transitional compatibility until issue #610:
    # null collections and null totals on every read address, regardless of
    # any legacy observation-evidence instants.
    for response in (list_response, detail_response, number_response):
        assert response.status_code == 200
        github_block = (
            response.json()["items"][0]["github"]
            if response is list_response
            else response.json()["github"]
        )
        assert github_block["parent"] is None
        assert github_block["sub_issues"] is None
        assert github_block["sub_issues_total"] is None
        assert github_block["blocked_by"] is None
        assert github_block["blocked_by_total"] is None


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
