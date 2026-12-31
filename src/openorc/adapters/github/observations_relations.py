"""GitHub adapter observations for issue dependencies (issue #609).

Adapter-local normalized result for the one remaining relationship read at
the GitHub boundary: the minimal documented GraphQL
``Issue.issueDependenciesSummary`` observation. It fails closed: any shape
that cannot be interpreted as the documented fact set classifies as an
uncertain outcome, never as silently accepted partial truth, and a
failed/ambiguous GitHub answer is never reinterpreted as authoritative
dependency state.

- **Dependencies-summary observation** — parsed from the documented GraphQL
  ``Issue.issueDependenciesSummary`` object. Its scalar ``blockedBy`` count
  is the OUTSTANDING count (issues with an open state that block the
  subject), deliberately distinct from ``totalBlockedBy``, the full
  open+closed relationship count; the two are never conflated. The answer
  also carries the stable numeric identifiers of the addressed subject (the
  repository's and the issue's documented ``databaseId`` fields) so the
  application service can bind the answer to the exact subject a fresh
  reconciliation established. Nothing else is selected and no dependency
  edges, related-issue listings, or repository metadata are read.

Error messages never contain provider URLs, response bodies, or credential
material.
"""

from __future__ import annotations

from dataclasses import dataclass

from openorc.adapters.github.errors import GitHubOutcomeUncertainError

__all__ = [
    "GitHubIssueDependenciesSummaryObservation",
    "parse_graphql_issue_dependencies_summary",
]


def _require_positive_int(value: object, description: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return value


def _require_non_negative_int(value: object, description: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise GitHubOutcomeUncertainError(
            f"the GitHub response is not interpretable: {description} is malformed"
        )
    return value


@dataclass(frozen=True, slots=True)
class GitHubIssueDependenciesSummaryObservation:
    """The authoritative dependencies summary of one issue from GraphQL.

    ``github_repository_id`` and ``github_issue_id`` are the stable numeric
    identities the answer itself reports for the addressed subject, so the
    application service can positively bind the summary to the exact
    subject a fresh reconciliation established — owner/name and issue
    number address the query, never verify the answer.

    ``outstanding_blocked_by`` is the documented scalar ``blockedBy`` count:
    the issues with an OPEN state that currently block the subject.
    ``total_blocked_by`` is the documented scalar ``totalBlockedBy``: the
    full count of blocked-by relationships including closed ones. The two
    are never conflated; only the outstanding count is advisory-warning
    input. The outstanding count can never exceed the open+closed total —
    the parser rejects a contradictory pair outright.
    """

    github_repository_id: int
    github_issue_id: int
    outstanding_blocked_by: int
    total_blocked_by: int


def parse_graphql_issue_dependencies_summary(
    payload: object,
) -> GitHubIssueDependenciesSummaryObservation:
    """Normalize the documented ``Issue.issueDependenciesSummary`` answer.

    The expected shape is ``{"data": {"repository": {"databaseId": <int>,
    "issue": {"databaseId": <int>, "issueDependenciesSummary": {"blockedBy":
    <int>, "totalBlockedBy": <int>}}}}}``. A non-empty top-level ``errors``
    array — the GraphQL error location, a sibling of ``data`` — is rejected
    BEFORE any data is accepted: an errored answer (even one carrying
    otherwise parseable partial data) can never produce a dependency fact.
    Any other uninterpretable shape — a missing or malformed member, a
    non-integer/negative count, or a contradictory pair whose outstanding
    count exceeds the open+closed total — raises the classified uncertain
    outcome instead of manufacturing a count or an authoritative zero.
    """
    if not isinstance(payload, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the object shape is unexpected"
        )
    if isinstance(payload.get("errors"), list) and payload["errors"]:
        # GraphQL documents ``errors`` as a top-level sibling of ``data``;
        # partial data alongside errors is not authoritative truth.
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the GraphQL answer reports errors"
        )
    data = payload.get("data")
    if not isinstance(data, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the GraphQL data member is missing"
        )
    repository = data.get("repository")
    if not isinstance(repository, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the repository member is missing"
        )
    github_repository_id = _require_positive_int(
        repository.get("databaseId"), "the repository identity"
    )
    issue = repository.get("issue")
    if not isinstance(issue, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the issue member is missing"
        )
    github_issue_id = _require_positive_int(issue.get("databaseId"), "the issue identity")
    summary = issue.get("issueDependenciesSummary")
    if not isinstance(summary, dict):
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the dependencies summary is missing"
        )
    outstanding_blocked_by = _require_non_negative_int(
        summary.get("blockedBy"), "the outstanding blocked-by count"
    )
    total_blocked_by = _require_non_negative_int(
        summary.get("totalBlockedBy"), "the total blocked-by count"
    )
    if outstanding_blocked_by > total_blocked_by:
        # The outstanding count (open blockers) can never exceed the
        # open+closed relationship total: a contradictory pair is not
        # interpretable truth and must never produce an acknowledgeable
        # warning built from it.
        raise GitHubOutcomeUncertainError(
            "the GitHub response is not interpretable: the dependency counts are contradictory"
        )
    return GitHubIssueDependenciesSummaryObservation(
        github_repository_id=github_repository_id,
        github_issue_id=github_issue_id,
        outstanding_blocked_by=outstanding_blocked_by,
        total_blocked_by=total_blocked_by,
    )
