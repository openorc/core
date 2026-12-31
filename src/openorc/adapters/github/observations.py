"""Normalized GitHub observation facts for authoritative reconciliation
(issue #59).

Adapter-local normalized results for the two documented GitHub reads the
reconciliation boundary performs:

1. **Repository observation** — parsed from the documented
   ``GET /installation/repositories`` listing entry that matches the exact
   stable repository ID: the same documented operation that proves
   membership (issue #58) also carries the authoritative repository object.
   There is no documented REST operation to fetch a repository by stable
   ID, and addressing by stored owner/name breaks exactly when a rename or
   ownership transfer must be reconciled, so the stable-ID listing entry is
   both the access proof and the observation source.
2. **Issue observation** — parsed from the documented
   ``GET /repos/{owner}/{repo}/issues/{issue_number}`` response, bound to
   the addressed subject by the response's own ``number`` member and by its
   GitHub-returned ``repository_url`` reference validated as the addressed
   repository's documented opaque API address (issue #122: the URL is never
   decomposed into owner/name parts).

Both parsers fail closed: any shape that cannot be interpreted as the
documented fact set classifies as an uncertain outcome, never as silently
accepted partial truth. The documented ``pull_request`` member is GitHub's
own discriminator marking the addressed number as a pull request viewed
through the issues endpoint; the parser records it as a typed fact and
application services decide the workflow consequence. Error messages never
contain provider URLs, response bodies, or credential material.

Issue #375 adds the repository open-issue listing entry parser
(:func:`parse_repository_issue_list_entry`) — the shared issue-object core
used by the single-issue read, applied to the documented
``GET /repos/{owner}/{repo}/issues`` listing entries so a bounded
synchronization observation carries the same normalized fact set — and
extends the issue fact set with the agreed presentation metadata
(``state_reason``, the verbatim provider ``html_url``, provider
created/closed instants, and the bounded nested user/label/assignee/
milestone subsets), which application services persist as presentation
facts only.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from openorc.adapters.github.capabilities import parse_instant
from openorc.adapters.github.errors import GitHubOutcomeUncertainError
from openorc.adapters.github.transport import github_repository_api_address, is_github_api_origin
from openorc.domain.github_issues import (
    GitHubIssueLabel,
    GitHubIssueMilestone,
    GitHubIssueUserRef,
)

__all__ = [
    "GitHubIssueObservation",
    "GitHubRepositoryIssueListing",
    "GitHubRepositoryObservation",
    "parse_installation_repository_entry",
    "parse_issue_payload",
    "parse_repository_issue_list_entry",
]

_DOCUMENTED_ISSUE_STATES = frozenset({"open", "closed"})


def _require_non_empty_str(value: object, description: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return value


def _require_positive_int(value: object, description: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return value


def _parse_nullable_str(value: object, description: str) -> str | None:
    """Preserve a documented nullable string fact verbatim (issue #375)."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return value


def _parse_required_user_ref(value: object, description: str) -> GitHubIssueUserRef:
    """Normalize one documented user/assignee object to the bounded subset."""
    if not isinstance(value, dict):
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return GitHubIssueUserRef(
        id=_require_positive_int(value.get("id"), f"{description} identity"),
        login=_require_non_empty_str(value.get("login"), f"{description} login"),
    )


def _parse_user_refs(value: object, description: str) -> tuple[GitHubIssueUserRef, ...]:
    """Normalize one documented user/assignee array to the bounded subset."""
    if not isinstance(value, list):
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return tuple(_parse_required_user_ref(entry, description) for entry in value)


def _parse_labels(value: object) -> tuple[GitHubIssueLabel, ...]:
    """Normalize one documented label array to the bounded native-field subset."""
    if not isinstance(value, list):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the issue labels are malformed"
        )
    labels: list[GitHubIssueLabel] = []
    for entry in value:
        if not isinstance(entry, dict):
            raise GitHubOutcomeUncertainError(
                "the GitHub response is not interpretable: an issue label is malformed"
            )
        labels.append(
            GitHubIssueLabel(
                id=_require_positive_int(entry.get("id"), "the label identity"),
                name=_require_non_empty_str(entry.get("name"), "the label name"),
                color=_parse_nullable_str(entry.get("color"), "the label color"),
                description=_parse_nullable_str(entry.get("description"), "the label description"),
            )
        )
    return tuple(labels)


def _parse_milestone(value: object) -> GitHubIssueMilestone | None:
    """Normalize the documented nullable milestone object to the bounded subset."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the issue milestone is malformed"
        )
    return GitHubIssueMilestone(
        id=_require_positive_int(value.get("id"), "the milestone identity"),
        number=_require_positive_int(value.get("number"), "the milestone number"),
        title=_require_non_empty_str(value.get("title"), "the milestone title"),
        state=_require_non_empty_str(value.get("state"), "the milestone state"),
        html_url=_require_non_empty_str(value.get("html_url"), "the milestone URL"),
        description=_parse_nullable_str(value.get("description"), "the milestone description"),
        due_on=(
            None
            if value.get("due_on") is None
            else parse_instant(value.get("due_on"), "the milestone due instant")
        ),
    )


@dataclass(frozen=True, slots=True)
class GitHubRepositoryObservation:
    """Normalized current observation of one installation repository.

    Parsed from the documented installation-repositories listing entry
    matched by the exact stable repository ID. All fields except the stable
    ID are mutable observed metadata (owner login, name, URL, visibility,
    default branch); none of them is ever identity. ``default_branch`` is
    ``None`` for an empty repository that has no branch yet.
    """

    github_repository_id: int
    owner_login: str
    name: str
    html_url: str
    is_private: bool
    default_branch: str | None


def parse_installation_repository_entry(
    entry: object, *, github_repository_id: int
) -> GitHubRepositoryObservation:
    """Normalize one installation-repositories listing entry.

    The entry binds to the exact stable repository identity the adapter
    addressed: an entry reporting a different numeric ``id`` is an
    uninterpretable outcome — never a silently accepted fact. Any malformed
    documented field classifies as an uncertain outcome because the
    repository observation cannot be trusted as a fact.
    """
    if not isinstance(entry, dict):
        raise GitHubOutcomeUncertainError(
            "the installation repository listing is not interpretable: "
            "the repository entry is malformed"
        )
    reported_id = _require_positive_int(entry.get("id"), "the repository identity")
    if reported_id != github_repository_id:
        raise GitHubOutcomeUncertainError(
            "the installation repository listing is not interpretable: "
            "it reports a different repository"
        )
    owner = entry.get("owner")
    if not isinstance(owner, dict):
        raise GitHubOutcomeUncertainError(
            "the installation repository listing is not interpretable: "
            "the repository owner is malformed"
        )
    owner_login = _require_non_empty_str(owner.get("login"), "the repository owner login")
    name = _require_non_empty_str(entry.get("name"), "the repository name")
    html_url = _require_non_empty_str(entry.get("html_url"), "the repository URL")
    is_private = entry.get("private")
    if not isinstance(is_private, bool):
        raise GitHubOutcomeUncertainError(
            "the installation repository listing is not interpretable: "
            "the repository visibility is malformed"
        )
    default_branch_raw = entry.get("default_branch")
    if default_branch_raw is None:
        default_branch: str | None = None
    elif isinstance(default_branch_raw, str) and default_branch_raw.strip():
        default_branch = default_branch_raw
    else:
        raise GitHubOutcomeUncertainError(
            "the installation repository listing is not interpretable: "
            "the default branch is malformed"
        )
    return GitHubRepositoryObservation(
        github_repository_id=reported_id,
        owner_login=owner_login,
        name=name,
        html_url=html_url,
        is_private=is_private,
        default_branch=default_branch,
    )


@dataclass(frozen=True, slots=True)
class GitHubIssueObservation:
    """Normalized current observation of one GitHub issue.

    Parsed from the documented ``GET /repos/{owner}/{repo}/issues/{number}``
    response. ``github_issue_id`` is the stable identity; ``issue_number``
    is the repository-local address. ``body`` is GitHub's documented
    nullable body verbatim. ``is_pull_request`` is GitHub's documented
    ``pull_request`` member — the response's own discriminator that the
    addressed number is a pull request viewed through the issues endpoint —
    carried as a typed fact; application services decide the consequence.

    Issue #375 adds the agreed presentation facts, all normalized to the
    documented bounded native-field subsets: ``state_reason``, the
    provider-supplied ``html_url`` carried verbatim (a navigation fact, never
    reconstructed and never authority), the provider ``created_at``/
    ``closed_at`` instants, and the nested user/labels/assignees/milestone
    subsets. Nullable provider facts (``state_reason``, ``closed_at``,
    ``milestone``, a null ``user``) stay ``None`` verbatim; the label and
    assignee collections are always observed arrays on the documented issue
    object.
    """

    github_issue_id: int
    issue_number: int
    title: str
    body: str | None
    state: str
    provider_updated_at: datetime
    is_pull_request: bool
    state_reason: str | None
    html_url: str
    provider_created_at: datetime
    provider_closed_at: datetime | None
    user: GitHubIssueUserRef | None
    labels: tuple[GitHubIssueLabel, ...]
    assignees: tuple[GitHubIssueUserRef, ...]
    milestone: GitHubIssueMilestone | None


@dataclass(frozen=True, slots=True)
class GitHubRepositoryIssueListing:
    """One bounded open-issue listing observation of one repository (issue #375).

    ``issues`` carries every successfully parsed, repository-bound issue
    entry of the bounded page walk. ``pull_request_entries_skipped`` counts
    the documented ``pull_request`` entries the walk observed and rejected
    as pseudo-issues — typed evidence, never projected issues.
    ``complete`` states whether the bounded walk exhausted the provider's
    pagination chain: ``False`` means the listing was bounded before GitHub
    reported its end, so the observation is deliberately partial — the
    application service must never infer closure, deletion, or complete
    discovery from it, and unlisted issues are simply not synchronized by
    this observation.
    """

    issues: tuple[GitHubIssueObservation, ...]
    pull_request_entries_skipped: int
    complete: bool


@dataclass(frozen=True, slots=True)
class GitHubRepositoryIssuePage:
    """One bounded provider issue page of one repository (issue #610).

    ``issues`` carries every successfully parsed, repository-bound non-PR
    issue entry of the requested page. ``pull_request_entries_skipped``
    counts the documented ``pull_request`` entries the page observed and
    rejected as pseudo-issues — typed evidence, never projected issues.
    ``has_more`` is the provider's own pagination fact for this page (a
    ``Link`` ``next`` relation was observed): a filtered page can be empty
    while ``has_more`` stays true, and a bounded page without a next
    relation is the honest end of the listing — closure or deletion is
    never inferred either way.
    """

    issues: tuple[GitHubIssueObservation, ...]
    pull_request_entries_skipped: int
    has_more: bool


def _parse_issue_object(
    payload: object, *, owner_login: str, repository_name: str
) -> GitHubIssueObservation:
    """Normalize one documented issue object, bound to the addressed repository.

    Shared core of the single-issue read and the repository open-issue
    listing entry (issue #375): the same documented fact set — identity,
    number, title, nullable body, state, provider instants, the
    ``pull_request`` discriminator, and the #375 presentation facts — with
    the response's ``repository_url`` validated as the addressed
    repository's documented opaque API address on the exact trusted GitHub
    API origin (case-insensitively, matching GitHub's documented
    case-insensitive name handling; never decomposed into owner/name parts —
    issue #122). A mismatch means the answer does not bind to the addressed
    repository and classifies as an uninterpretable outcome rather than a
    silently accepted fact. The provider-supplied ``html_url`` is carried
    verbatim as a navigation fact: never reconstructed and never authority.
    """
    if not isinstance(payload, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the object shape is unexpected"
        )
    reported_id = _require_positive_int(payload.get("id"), "the issue identity")
    reported_number = _require_positive_int(payload.get("number"), "the issue number")
    title = _require_non_empty_str(payload.get("title"), "the issue title")
    body_raw = payload.get("body")
    if body_raw is not None and not isinstance(body_raw, str):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the issue body is malformed"
        )
    state = _require_non_empty_str(payload.get("state"), "the issue state")
    if state not in _DOCUMENTED_ISSUE_STATES:
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the issue state is unexpected"
        )
    provider_updated_at = parse_instant(payload.get("updated_at"), "the issue update instant")
    provider_created_at = parse_instant(payload.get("created_at"), "the issue creation instant")
    closed_at_raw = payload.get("closed_at")
    provider_closed_at = (
        None if closed_at_raw is None else parse_instant(closed_at_raw, "the issue closure instant")
    )
    state_reason = _parse_nullable_str(payload.get("state_reason"), "the issue state reason")
    html_url = _require_non_empty_str(payload.get("html_url"), "the issue URL")
    user = _parse_user_ref_object(payload.get("user"))
    labels = _parse_labels(payload.get("labels"))
    assignees = _parse_user_refs(payload.get("assignees"), "the issue assignees")
    milestone = _parse_milestone(payload.get("milestone"))
    repository_url = _require_non_empty_str(
        payload.get("repository_url"), "the issue repository reference"
    )
    # The GitHub-returned repository reference is an opaque navigation fact
    # (issue #122): it must target the exact trusted HTTPS GitHub API origin
    # and equal the addressed repository's documented API address in full
    # (case-insensitively). The URL is never decomposed into owner/name
    # parts — repository identity/address facts are never recovered by
    # dissecting the returned URL path.
    if not is_github_api_origin(repository_url):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the repository reference "
            "does not target the exact trusted GitHub API origin"
        )
    addressed = github_repository_api_address(
        owner_login=owner_login, repository_name=repository_name
    ).lower()
    if repository_url.lower() != addressed:
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: it does not bind to the addressed repository"
        )
    is_pull_request = payload.get("pull_request") is not None
    return GitHubIssueObservation(
        github_issue_id=reported_id,
        issue_number=reported_number,
        title=title,
        body=body_raw,
        state=state,
        provider_updated_at=provider_updated_at,
        is_pull_request=is_pull_request,
        state_reason=state_reason,
        html_url=html_url,
        provider_created_at=provider_created_at,
        provider_closed_at=provider_closed_at,
        user=user,
        labels=labels,
        assignees=assignees,
        milestone=milestone,
    )


def _parse_user_ref_object(value: object) -> GitHubIssueUserRef | None:
    """Normalize the documented nullable issue ``user`` object (issue #375).

    GitHub documents ``user`` as nullable — a deleted account reports a null
    user — so ``None`` is a preserved provider fact on a fresh observation.
    """
    if value is None:
        return None
    return _parse_required_user_ref(value, "the issue user")


def parse_issue_payload(
    payload: object, *, owner_login: str, repository_name: str, issue_number: int
) -> GitHubIssueObservation:
    """Normalize one documented issue response, bound to the addressed subject.

    The response binds to the exact subject the adapter addressed: its
    ``number`` must equal the addressed number and its ``repository_url``
    must be the addressed repository's documented opaque API address on the
    exact trusted GitHub API origin (case-insensitively, matching GitHub's
    documented case-insensitive name handling; never decomposed into
    owner/name parts — issue #122). A mismatch means the answer does not
    bind to the addressed subject — for example a transfer racing the two
    reconciliation reads — and classifies as an uninterpretable outcome
    rather than a silently accepted fact.
    """
    observation = _parse_issue_object(
        payload, owner_login=owner_login, repository_name=repository_name
    )
    if observation.issue_number != issue_number:
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: it reports a different issue number"
        )
    return observation


def parse_repository_issue_list_entry(
    entry: object, *, owner_login: str, repository_name: str
) -> GitHubIssueObservation:
    """Normalize one documented repository-issue-listing entry (issue #375).

    The documented ``GET /repos/{owner}/{repo}/issues`` listing answers full
    issue objects carrying the same documented fact set as the single-issue
    read, so the entry parser is exactly the shared issue-object parser:
    every entry binds to the addressed repository through its own
    ``repository_url`` and carries the same presentation facts. A
    ``pull_request`` member is GitHub's own discriminator that the entry is
    a pull request viewed through the issues endpoint — carried as a typed
    fact so the application service can reject the pseudo-issue without
    inventing any workflow meaning here.
    """
    return _parse_issue_object(entry, owner_login=owner_login, repository_name=repository_name)
