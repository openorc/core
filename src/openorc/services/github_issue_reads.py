"""Authorized on-demand GitHub issue reads (issue #610; previously #375).

GitHub owns the backlog; OpenOrc owns Tasks. The read side is strictly
on-demand: a bounded live provider page for the list, GitHub's targeted
repository-local issue-number read for exact detail — never a listing walk,
synchronization, per-entry second read, mirror scan, or durable issue row
for an issue with no Task. Both reads are Owner-authorized, side-effect
free, and address the provider only through the FRESH route-bound repository
address: the resolved installation route's stable GitHub repository ID is
observed fresh with ``get_installation_repository``, and only the owner/name
returned FOR THAT STABLE ID is used — membership alone never addresses, so
a rename or transfer cannot return another repository's issues.

The page composition joins the provider page with current (non-archived)
Task mapping/status and the backend-offered ``create_task`` eligibility from
exact known hard eligibility using bounded batched DB reads keyed by stable
provider issue ID and the scoped Repository — no per-row provider/detail/
runtime fan-out and no dependency consultation. Reads never create or
update Tasks, issue evidence, durable issue rows, or repository state, and
never invoke Refresh. The opaque continuation is bound to the exact
authorized Repository and filter, validated before any provider work, and
fails closed on a foreign, mismatched, or malformed cursor. Provider
err/partial outcomes surface as typed application errors — never as a
successful complete empty listing.
"""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from openorc.adapters.github import (
    GitHubAuthenticationRejectedError,
    GitHubAuthorizationRejectedError,
    GitHubOutcomeUncertainError,
    GitHubRateLimitedError,
    GitHubRequestRejectedError,
)
from openorc.adapters.github.client import GitHubAppClient
from openorc.domain.tasks import Task
from openorc.observability import annotate_span, application_span
from openorc.persistence.pool import DatabasePool
from openorc.persistence.tasks import find_current_tasks_for_issues
from openorc.services.errors import (
    AuthorizationError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.github_installation_route import (
    resolve_system_repository_installation_route,
)
from openorc.services.task_intake import page_level_create_task_eligibility
from openorc.services.workspace_authorization import require_workspace_repository

__all__ = [
    "ISSUE_PAGE_LIMIT",
    "MAX_GITHUB_ISSUE_NUMBER",
    "RepositoryIssueDetail",
    "RepositoryIssueListItem",
    "decode_issue_page_cursor",
    "encode_issue_page_cursor",
    "get_repository_issue_for_owner_by_number",
    "list_repository_issues_for_owner",
]

# The bounded list page: one authorized list request returns at most this
# many provider items, advanced by the opaque page cursor. The bound equals
# the adapter's provider page size so ONE provider page maps 1:1 onto ONE
# public page — no entry of a provider page is ever discarded (issue #610
# review): a terminal page returns every non-PR entry it observed.
ISSUE_PAGE_LIMIT = 100
# The provider's numeric domain of a repository-local issue number: one
# valid address, which the read address validation enforces without
# touching persistence.
MAX_GITHUB_ISSUE_NUMBER = 2**63 - 1

_READS_TRACER_SCOPE = "openorc.services.github_issue_reads"
_LIST_SPAN_NAME = "github_issue_reads.list_repository_issues_for_owner"
_DETAIL_BY_NUMBER_SPAN_NAME = "github_issue_reads.get_repository_issue_for_owner_by_number"

_CURSOR_VERSION = "v1"


@dataclass(frozen=True, slots=True)
class RepositoryIssueListItem:
    """One authorized issue's composed read model (list shape, no body use)."""

    github_issue_id: int
    issue_number: int
    title: str
    state: str
    html_url: str | None
    created_at: datetime | None
    updated_at: datetime | None
    closed_at: datetime | None
    current_task: Task | None
    create_task_action: bool


@dataclass(frozen=True, slots=True)
class RepositoryIssueDetail:
    """One authorized issue's composed read model (detail, full nullable body)."""

    item: RepositoryIssueListItem
    body: str | None


def encode_issue_page_cursor(
    *, repository_id: UUID, github_repository_id: int, state: str, page: int
) -> str:
    """Return the opaque continuation bound to the exact Repository and filter."""
    raw = json.dumps(
        {
            "v": _CURSOR_VERSION,
            "r": str(repository_id),
            "p": github_repository_id,
            "s": state,
            "n": page,
        },
        separators=(",", ":"),
        sort_keys=True,
    ).encode("ascii")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_issue_page_cursor(
    cursor: str, *, repository_id: UUID, github_repository_id: int, state: str
) -> int:
    """Restore one continuation's page number, failing closed on any mismatch.

    The cursor is opaque and bound to the exact authorized Repository (its
    scoped UUID and stable GitHub repository ID) and the exact state filter.
    A foreign, mismatched, or malformed cursor is the typed invalid-command
    outcome BEFORE any provider work — never a silently accepted page.
    """
    if not isinstance(cursor, str) or not cursor.strip():
        raise InvalidCommandError("the page cursor is malformed")
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        payload = json.loads(raw.decode("ascii"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise InvalidCommandError("the page cursor is malformed") from error
    if (
        not isinstance(payload, dict)
        or payload.get("v") != _CURSOR_VERSION
        or payload.get("r") != str(repository_id)
        or payload.get("p") != github_repository_id
        or payload.get("s") != state
    ):
        raise InvalidCommandError("the page cursor does not match the addressed scope")
    page = payload.get("n")
    if isinstance(page, bool) or not isinstance(page, int) or page <= 1:
        raise InvalidCommandError("the page cursor is malformed")
    return page


def _translate_github_outcome(error: Exception) -> Exception:
    """Translate the adapter's classified outcomes into the read vocabulary.

    Authorization absence is the safe classified ``AuthorizationError`` — the
    normalized integration/access condition, never a trigger for a fallback.
    A rate limit and other definitive rejections are known failures;
    timeout/connection loss/uninterpretable answers remain explicitly
    uncertain. None of these ever presents as a successful empty listing.
    """
    if isinstance(error, GitHubAuthorizationRejectedError):
        return AuthorizationError(
            "the routed GitHub installation does not currently grant access "
            "to the addressed repository or its issues"
        )
    if isinstance(error, GitHubRateLimitedError):
        return ExternalOperationFailedError("the GitHub issue read was rate limited")
    if isinstance(error, GitHubAuthenticationRejectedError):
        return ExternalOperationFailedError("GitHub rejected the OpenOrc GitHub App authentication")
    if isinstance(error, GitHubRequestRejectedError):
        return ExternalOperationFailedError("GitHub rejected the authorized issue read")
    assert isinstance(error, GitHubOutcomeUncertainError)
    return ExternalOperationUncertainError("the outcome of the GitHub issue read is unknown")


def _require_uuid_command(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_issue_number_command(value: object) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value <= 0
        or value > MAX_GITHUB_ISSUE_NUMBER
    ):
        raise InvalidCommandError(
            "issue_number must be a positive integer within the provider numeric domain"
        )


def _fresh_repository_address(github: GitHubAppClient, *, route: Any) -> tuple[str, str, int]:
    """Observe the FRESH provider address through the CALLER'S resolved route.

    Issue #610 review: ONE route serves the whole read — the address proof
    and the issue request authenticate with the same installation identity,
    never a second (possibly divergent) resolution. The fresh
    ``get_installation_repository`` observation returns the owner/name FOR
    THE MATCHED STABLE GitHub repository ID — membership alone never
    addresses, so a rename or transfer cannot redirect the read to another
    repository. Only the freshly returned owner/name is used.
    """
    github_repository_id = route.repository.identity.github_repository_id
    try:
        observation = github.get_installation_repository(
            github_installation_id=route.github_installation_id,
            github_repository_id=github_repository_id,
        )
    except (
        GitHubAuthorizationRejectedError,
        GitHubRateLimitedError,
        GitHubAuthenticationRejectedError,
        GitHubRequestRejectedError,
        GitHubOutcomeUncertainError,
    ) as error:
        raise _translate_github_outcome(error) from error
    return observation.owner_login, observation.name, github_repository_id


def _compose_page_items(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    observations: tuple[Any, ...],
) -> list[RepositoryIssueListItem]:
    """Compose one provider page with batched current-Task and action facts.

    Exactly two bounded DB reads back the whole page: the batched
    current-Task join and the one page-level eligibility pre-computation
    (route, workspace account). No per-row provider/detail/runtime fan-out
    and no dependency consultation happens here; eligibility composes exact
    known hard eligibility only, and the offered action is never fresh
    eligibility.
    """
    current_tasks = find_current_tasks_for_issues(
        pool,
        repository_id=repository_id,
        github_issue_ids=[observation.github_issue_id for observation in observations],
    )
    page_level_eligible = page_level_create_task_eligibility(
        pool, workspace_id=workspace_id, repository_id=repository_id
    )
    items: list[RepositoryIssueListItem] = []
    for observation in observations:
        current_task = current_tasks.get(observation.github_issue_id)
        # Hard eligibility for the offered action: observed open state, no
        # current Task, and the page-level prerequisites (usable route,
        # operational account). Archived-only history permits a fresh
        # attempt — archive alone never withholds the action.
        create_task_action = (
            page_level_eligible and observation.state == "open" and current_task is None
        )
        items.append(
            RepositoryIssueListItem(
                github_issue_id=observation.github_issue_id,
                issue_number=observation.issue_number,
                title=observation.title,
                state=observation.state,
                html_url=observation.html_url,
                created_at=observation.provider_created_at,
                updated_at=observation.provider_updated_at,
                closed_at=observation.provider_closed_at,
                current_task=current_task,
                create_task_action=create_task_action,
            )
        )
    return items


def list_repository_issues_for_owner(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    repository_id: UUID,
    state: str,
    cursor: str | None,
) -> tuple[list[RepositoryIssueListItem], str | None]:
    """Return one authorized, bounded live provider page of issues.

    The authenticated Owner authorization boundary resolves first (uniform
    anti-probing not-found); the fresh route-bound provider address is then
    observed for the stable repository identity, ONE bounded provider page
    is read with the native state filter, and the page is composed with the
    batched current-Task and offered-action facts. The continuation is the
    opaque cursor bound to the exact Repository and filter; provider errors
    and partial outcomes are typed failures, never a complete empty listing.
    Database-only composition; strictly side-effect free.
    """
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    if state not in ("open", "closed", "all"):
        raise InvalidCommandError("state must be one of open, closed, all")
    with application_span(_READS_TRACER_SCOPE, _LIST_SPAN_NAME) as span:
        annotate_span(span, operation=_LIST_SPAN_NAME)
        require_workspace_repository(
            pool, profile_id=profile_id, workspace_id=workspace_id, repository_id=repository_id
        )
        # The durable route + stable repository identity are needed for the
        # cursor binding; the FRESH owner/name comes only from the stable-ID
        # observation below.
        route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        if cursor is not None:
            page = decode_issue_page_cursor(
                cursor,
                repository_id=repository_id,
                github_repository_id=route.repository.identity.github_repository_id,
                state=state,
            )
        else:
            page = 1
        owner_login, repository_name, _ = _fresh_repository_address(github, route=route)
        try:
            page_observation = github.get_repository_issue_page(
                github_installation_id=route.github_installation_id,
                owner_login=owner_login,
                repository_name=repository_name,
                state=state,
                page=page,
            )
        except (
            GitHubAuthorizationRejectedError,
            GitHubRateLimitedError,
            GitHubAuthenticationRejectedError,
            GitHubRequestRejectedError,
            GitHubOutcomeUncertainError,
        ) as error:
            raise _translate_github_outcome(error) from error
        # One bounded authorized page: the provider page IS the public page —
        # the adapter requests exactly ISSUE_PAGE_LIMIT entries per page, so
        # every non-PR entry of the page is returned (issue #610 review).
        observations = page_observation.issues
        items = _compose_page_items(
            pool,
            workspace_id=workspace_id,
            repository_id=repository_id,
            observations=observations,
        )
        # The binding is re-proved after the provider reads and BEFORE any
        # composition: a route that moved between resolution and the page
        # read fails closed — the data was read under a superseded
        # installation and is never presented (issue #610 review).
        current_route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        if current_route.installation_id != route.installation_id:
            raise StaleOperationError(
                "the repository's github installation route changed during the read"
            )
        # Honest continuation semantics: a filtered page can be empty while
        # the provider still has more pages, so ``has_more`` — the provider's
        # own Link fact — is the only continuation authority.
        next_cursor = (
            encode_issue_page_cursor(
                repository_id=repository_id,
                github_repository_id=route.repository.identity.github_repository_id,
                state=state,
                page=page + 1,
            )
            if page_observation.has_more
            else None
        )
        return items, next_cursor


def get_repository_issue_for_owner_by_number(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    repository_id: UUID,
    issue_number: int,
) -> RepositoryIssueDetail:
    """Return one authorized issue's composed detail by its repository-local number.

    GitHub's targeted repository-local issue-number read (issue #610) — no
    listing scan, no prerequisite mirror or discovery. Authorization is
    proven first (uniform anti-probing not-found), the fresh route-bound
    address is observed for the stable repository ID, and the targeted read
    binds the answer to the addressed repository, number, and stable GitHub
    identity. A PR-shaped response, an inaccessible or missing subject, or a
    number/identity mismatch is the typed not-available outcome. The detail
    resource carries the complete authorized nullable body; the composition
    is database-only and side-effect free.
    """
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    _require_issue_number_command(issue_number)
    with application_span(_READS_TRACER_SCOPE, _DETAIL_BY_NUMBER_SPAN_NAME) as span:
        annotate_span(span, operation=_DETAIL_BY_NUMBER_SPAN_NAME)
        require_workspace_repository(
            pool, profile_id=profile_id, workspace_id=workspace_id, repository_id=repository_id
        )
        route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        owner_login, repository_name, _ = _fresh_repository_address(github, route=route)
        try:
            observation = github.get_repository_issue(
                github_installation_id=route.github_installation_id,
                owner_login=owner_login,
                repository_name=repository_name,
                issue_number=issue_number,
            )
        except (
            GitHubAuthorizationRejectedError,
            GitHubRateLimitedError,
            GitHubAuthenticationRejectedError,
            GitHubRequestRejectedError,
            GitHubOutcomeUncertainError,
        ) as error:
            raise _translate_github_outcome(error) from error
        # The binding is re-proved after the provider reads and BEFORE any
        # composition (issue #610 review) — see the list path.
        current_route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        if current_route.installation_id != route.installation_id:
            raise StaleOperationError(
                "the repository's github installation route changed during the read"
            )
        if observation.is_pull_request:
            # A PR viewed through the issues endpoint is a typed decline,
            # never a pseudo-issue presentation.
            raise NotFoundError("the requested github issue is not available in this repository")
        if observation.issue_number != issue_number:
            raise NotFoundError("the requested github issue is not available in this repository")
        items = _compose_page_items(
            pool,
            workspace_id=workspace_id,
            repository_id=repository_id,
            observations=(observation,),
        )
        return RepositoryIssueDetail(item=items[0], body=observation.body)
