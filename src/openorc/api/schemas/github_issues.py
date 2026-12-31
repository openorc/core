"""Wire DTOs for the authorized on-demand GitHub issue read surface (issue #610).

Thin transport models only: the Owner-authorized read services own every
semantic rule (Workspace ownership, the fresh route-bound provider address,
the batched current-Task join and DB-only action eligibility) and these
models never duplicate it.

The ownership separation is structural: the ``github`` block carries the
GitHub-owned facts with native names/types/nullability, while the
``openorc`` block carries the OpenOrc scope and workflow facts (Workspace/
Repository scope, nullable current Task, backend-generated actions). There
is no internal issue UUID and no mirror-only/hierarchy/dependency field
(issue #610): the stable provider-native ``github.id`` and the
repository-local ``github.number`` are the only issue identities. List
items deliberately carry no issue body; the detail resource carries the
full nullable GitHub body.
"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, StrictInt, StrictStr

__all__ = [
    "GitHubIssueDetailBlockRead",
    "GitHubIssueDetailRead",
    "GitHubIssueLabelRead",
    "GitHubIssueListItemBlockRead",
    "GitHubIssueListItemRead",
    "GitHubIssueListRead",
    "GitHubIssueMilestoneRead",
    "GitHubIssueUserRefRead",
    "OpenOrcCurrentTaskRead",
    "OpenOrcIssueBlockRead",
]


class GitHubIssueUserRefRead(BaseModel):
    """The documented bounded user/assignee presentation subset."""

    id: StrictInt
    login: StrictStr


class GitHubIssueLabelRead(BaseModel):
    """The documented bounded label presentation subset."""

    id: StrictInt
    name: StrictStr
    color: StrictStr | None
    description: StrictStr | None


class GitHubIssueMilestoneRead(BaseModel):
    """The documented bounded milestone presentation subset."""

    id: StrictInt
    number: StrictInt
    title: StrictStr
    description: StrictStr | None
    state: StrictStr
    html_url: StrictStr
    due_on: datetime | None


class GitHubIssueDetailBlockRead(BaseModel):
    """The ``github`` block of the detail resource (full nullable body).

    Native names/types/meaning preserved, including nested objects and
    GitHub nulls. ``id`` is the stable positive GitHub issue ID and
    ``number`` the repository-local issue number — the only identities
    (issue #610). ``html_url`` is the provider-supplied link carried
    verbatim for "View on GitHub"; it is navigation, never authority.
    """

    id: StrictInt
    number: StrictInt
    title: StrictStr
    body: StrictStr | None
    state: StrictStr
    state_reason: StrictStr | None
    html_url: StrictStr | None
    created_at: datetime | None
    updated_at: datetime | None
    closed_at: datetime | None
    user: GitHubIssueUserRefRead | None
    labels: list[GitHubIssueLabelRead] | None
    assignees: list[GitHubIssueUserRefRead] | None
    milestone: GitHubIssueMilestoneRead | None


class GitHubIssueListItemBlockRead(BaseModel):
    """The ``github`` block of one list item (no full issue body).

    Identical native fact set to the detail block except that the full body
    is deliberately absent: the bounded list never carries issue bodies.
    """

    id: StrictInt
    number: StrictInt
    title: StrictStr
    state: StrictStr
    state_reason: StrictStr | None
    html_url: StrictStr | None
    created_at: datetime | None
    updated_at: datetime | None
    closed_at: datetime | None
    user: GitHubIssueUserRefRead | None
    labels: list[GitHubIssueLabelRead] | None
    assignees: list[GitHubIssueUserRefRead] | None
    milestone: GitHubIssueMilestoneRead | None


class OpenOrcCurrentTaskRead(BaseModel):
    """The current (non-archived) Task bound to the issue, when one exists."""

    id: UUID
    status: StrictStr


class OpenOrcIssueBlockRead(BaseModel):
    """The ``openorc`` block: OpenOrc scope and workflow facts.

    ``current_task`` is the current non-archived Task or ``null`` (an issue
    with no Task has no durable row anywhere — issue #610); ``actions`` is
    the backend-generated action vocabulary — the single ``create_task``
    token when exact known hard eligibility positively supports creation
    (observed open state, no current Task, usable route, operational
    account), and empty otherwise. The action is a hint revalidated freshly
    at the intake command boundary; it is never persisted and never fresh
    eligibility.
    """

    workspace_id: UUID
    repository_id: UUID
    current_task: OpenOrcCurrentTaskRead | None
    actions: list[StrictStr]


class GitHubIssueDetailRead(BaseModel):
    """The ownership-separated detail resource (full nullable GitHub body)."""

    github: GitHubIssueDetailBlockRead
    openorc: OpenOrcIssueBlockRead


class GitHubIssueListItemRead(BaseModel):
    """The ownership-separated list item (no full GitHub body)."""

    github: GitHubIssueListItemBlockRead
    openorc: OpenOrcIssueBlockRead


class GitHubIssueListRead(BaseModel):
    """The bounded live-page list envelope with its opaque continuation."""

    items: list[GitHubIssueListItemRead]
    next_cursor: StrictStr | None
