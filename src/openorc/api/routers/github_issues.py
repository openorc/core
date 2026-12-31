"""Thin authorized on-demand GitHub issue read transport (issue #610).

Public paths compose under the versioned ``/api/v1`` namespace.

This router owns HTTP concerns only: authenticated Profile extraction, path
and query parsing, delegation to the Owner-authorized read services, and
the composed read model's wire mapping. It owns no authorization policy, no
provider-address rule, and no action-eligibility semantics — those belong
to the service layer. The list is a bounded live provider page advanced by
the opaque continuation; the detail is GitHub's targeted issue-number read.
The reads are strictly side-effect free. Blocking database work runs off
the event loop (sync route handlers; the v1 persistence surface is
synchronous). The addressed errors are the typed application vocabulary,
mapped to HTTP by the application-level handler.
"""

from __future__ import annotations

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Path, Query, Request

from openorc.api.dependencies.application_errors import (
    DOCUMENTED_AUTH_401,
    DOCUMENTED_INVALID_COMMAND_422,
    DOCUMENTED_NOT_FOUND_404,
    DOCUMENTED_UNAVAILABLE_503,
)
from openorc.api.dependencies.authentication import authenticated_profile
from openorc.api.dependencies.github_app_client import resolve_github_app_client
from openorc.api.schemas.github_issues import (
    GitHubIssueDetailBlockRead,
    GitHubIssueDetailRead,
    GitHubIssueLabelRead,
    GitHubIssueListItemBlockRead,
    GitHubIssueListItemRead,
    GitHubIssueListRead,
    GitHubIssueMilestoneRead,
    GitHubIssueUserRefRead,
    OpenOrcCurrentTaskRead,
    OpenOrcIssueBlockRead,
)
from openorc.config import Settings
from openorc.domain.github_issues import GitHubIssueLabel, GitHubIssueMilestone, GitHubIssueUserRef
from openorc.domain.ownership import Profile
from openorc.persistence.pool import get_database_pool
from openorc.services import github_issue_reads
from openorc.services.github_issue_reads import (
    MAX_GITHUB_ISSUE_NUMBER,
    RepositoryIssueDetail,
    RepositoryIssueListItem,
)

router = APIRouter(tags=["github-issues"])

AuthenticatedProfile = Annotated[Profile, Depends(authenticated_profile)]

_ISSUES_PATH = "/workspaces/{workspace_id}/repositories/{repository_id}/issues"
_ISSUE_BY_NUMBER_PATH = _ISSUES_PATH + "/by-number/{issue_number}"

_READ_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: DOCUMENTED_AUTH_401,
    404: DOCUMENTED_NOT_FOUND_404,
    422: DOCUMENTED_INVALID_COMMAND_422,
    503: DOCUMENTED_UNAVAILABLE_503,
}


def _user_to_wire(user: GitHubIssueUserRef | None) -> GitHubIssueUserRefRead | None:
    return None if user is None else GitHubIssueUserRefRead(id=user.id, login=user.login)


def _collection_user_to_wire(user: GitHubIssueUserRef) -> GitHubIssueUserRefRead:
    """Map one collection entry (never null inside an observed collection)."""
    return GitHubIssueUserRefRead(id=user.id, login=user.login)


def _label_to_wire(label: GitHubIssueLabel) -> GitHubIssueLabelRead:
    return GitHubIssueLabelRead(
        id=label.id, name=label.name, color=label.color, description=label.description
    )


def _milestone_to_wire(milestone: GitHubIssueMilestone | None) -> GitHubIssueMilestoneRead | None:
    if milestone is None:
        return None
    return GitHubIssueMilestoneRead(
        id=milestone.id,
        number=milestone.number,
        title=milestone.title,
        description=milestone.description,
        state=milestone.state,
        html_url=milestone.html_url,
        due_on=milestone.due_on,
    )


def _openorc_to_wire(
    item: RepositoryIssueListItem, *, workspace_id: UUID, repository_id: UUID
) -> OpenOrcIssueBlockRead:
    return OpenOrcIssueBlockRead(
        workspace_id=workspace_id,
        repository_id=repository_id,
        current_task=(
            None
            if item.current_task is None
            else OpenOrcCurrentTaskRead(
                id=item.current_task.id, status=item.current_task.status.value
            )
        ),
        actions=(["create_task"] if item.create_task_action else []),
    )


def _github_list_block_to_wire(item: RepositoryIssueListItem) -> GitHubIssueListItemBlockRead:
    return GitHubIssueListItemBlockRead(
        id=item.github_issue_id,
        number=item.issue_number,
        title=item.title,
        state=item.state,
        state_reason=None,
        html_url=item.html_url,
        created_at=item.created_at,
        updated_at=item.updated_at,
        closed_at=item.closed_at,
        user=None,
        labels=None,
        assignees=None,
        milestone=None,
    )


@router.get(
    _ISSUES_PATH,
    response_model=GitHubIssueListRead,
    operation_id="list_repository_github_issues",
    responses=_READ_RESPONSES,
)
def list_repository_issues(
    request: Request,
    profile: AuthenticatedProfile,
    workspace_id: UUID,
    repository_id: UUID,
    state: str = Query(default="open", pattern="^(open|closed|all)$"),
    cursor: str | None = Query(default=None),
) -> GitHubIssueListRead:
    """List one Workspace Repository's GitHub issues as a live bounded page.

    On-demand (issue #610): one bounded live provider page read through the
    fresh route-bound repository address, composed with the batched
    current-Task and offered-action facts, advanced by the opaque
    ``next_cursor`` when the provider reports more pages. The ``state``
    filter defaults to ``open``. List items carry the ownership-separated
    facts without issue bodies; no durable row is created for an issue with
    no Task.
    """
    settings: Settings = request.app.state.settings
    pool = get_database_pool(settings)
    items, next_cursor = github_issue_reads.list_repository_issues_for_owner(
        pool,
        resolve_github_app_client(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        repository_id=repository_id,
        state=state,
        cursor=cursor,
    )
    return GitHubIssueListRead(
        items=[
            GitHubIssueListItemRead(
                github=_github_list_block_to_wire(item),
                openorc=_openorc_to_wire(
                    item, workspace_id=workspace_id, repository_id=repository_id
                ),
            )
            for item in items
        ],
        next_cursor=next_cursor,
    )


def _github_detail_block_to_wire(detail: RepositoryIssueDetail) -> GitHubIssueDetailBlockRead:
    """Map one composed detail to the detail's full-body GitHub block."""
    item = detail.item
    return GitHubIssueDetailBlockRead(
        id=item.github_issue_id,
        number=item.issue_number,
        title=item.title,
        body=detail.body,
        state=item.state,
        state_reason=None,
        html_url=item.html_url,
        created_at=item.created_at,
        updated_at=item.updated_at,
        closed_at=item.closed_at,
        user=None,
        labels=None,
        assignees=None,
        milestone=None,
    )


@router.get(
    _ISSUE_BY_NUMBER_PATH,
    response_model=GitHubIssueDetailRead,
    operation_id="get_repository_github_issue_by_number",
    responses=_READ_RESPONSES,
)
def get_repository_issue_by_number(
    request: Request,
    profile: AuthenticatedProfile,
    workspace_id: UUID,
    repository_id: UUID,
    issue_number: Annotated[int, Path(gt=0, le=MAX_GITHUB_ISSUE_NUMBER)],
) -> GitHubIssueDetailRead:
    """Return one authorized GitHub issue's full detail by its number.

    The canonical exact issue detail address (issue #610): GitHub's targeted
    repository-local issue-number read through the fresh route-bound address
    — no listing scan and no prerequisite mirror. The detail carries the
    full nullable GitHub body plus the same ownership-separated fact set as
    the list items. A PR-shaped response or an inaccessible or missing
    subject is the uniform not-found outcome.
    """
    settings: Settings = request.app.state.settings
    detail: RepositoryIssueDetail = github_issue_reads.get_repository_issue_for_owner_by_number(
        get_database_pool(settings),
        resolve_github_app_client(settings),
        profile_id=profile.id,
        workspace_id=workspace_id,
        repository_id=repository_id,
        issue_number=issue_number,
    )
    return GitHubIssueDetailRead(
        github=_github_detail_block_to_wire(detail),
        openorc=_openorc_to_wire(
            detail.item, workspace_id=workspace_id, repository_id=repository_id
        ),
    )
