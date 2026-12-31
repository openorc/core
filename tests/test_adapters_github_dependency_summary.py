"""Deterministic tests for the GitHub dependencies-summary observation (issue #609).

The fail-closed normalization of the documented GraphQL
``Issue.issueDependenciesSummary`` answer: the outstanding scalar
``blockedBy`` count is deliberately distinct from the full open+closed
``totalBlockedBy`` count, the stable subject identities are carried for the
service's binding check, and every uninterpretable shape — a top-level
``errors`` array, a missing/malformed member, a non-integer or negative
count — classifies as the uncertain outcome, never as an authoritative zero.
No live GitHub access.
"""

from __future__ import annotations

import pytest

from openorc.adapters.github import GitHubOutcomeUncertainError
from openorc.adapters.github.observations_relations import (
    GitHubIssueDependenciesSummaryObservation,
    parse_graphql_issue_dependencies_summary,
)

_GITHUB_REPOSITORY_ID = 987654321
_GITHUB_ISSUE_ID = 503


def _payload(
    *,
    outstanding: object = 2,
    total: object = 5,
    repository_id: object = _GITHUB_REPOSITORY_ID,
    issue_id: object = _GITHUB_ISSUE_ID,
) -> dict[str, object]:
    return {
        "data": {
            "repository": {
                "databaseId": repository_id,
                "issue": {
                    "databaseId": issue_id,
                    "issueDependenciesSummary": {
                        "blockedBy": outstanding,
                        "totalBlockedBy": total,
                    },
                },
            }
        }
    }


def test_a_well_formed_answer_normalizes_both_distinct_counts() -> None:
    observation = parse_graphql_issue_dependencies_summary(_payload())

    assert observation == GitHubIssueDependenciesSummaryObservation(
        github_repository_id=_GITHUB_REPOSITORY_ID,
        github_issue_id=_GITHUB_ISSUE_ID,
        outstanding_blocked_by=2,
        total_blocked_by=5,
    )


def test_the_all_closed_relationships_case_is_a_known_zero_outstanding() -> None:
    """Only the outstanding scalar is advisory input; closed edges never count."""
    observation = parse_graphql_issue_dependencies_summary(_payload(outstanding=0, total=7))

    assert observation.outstanding_blocked_by == 0
    assert observation.total_blocked_by == 7


def test_a_contradictory_count_pair_classifies_uncertain() -> None:
    """The outstanding count can never exceed the open+closed relationship
    total: `blockedBy: 3` with `totalBlockedBy: 1` is not interpretable
    truth and must never produce an acknowledgeable three-blocker warning.
    The valid all-closed case (`0` outstanding within any total) is
    preserved."""
    with pytest.raises(GitHubOutcomeUncertainError):
        parse_graphql_issue_dependencies_summary(_payload(outstanding=3, total=1))
    # The boundary stays valid: an outstanding count equal to the total.
    observation = parse_graphql_issue_dependencies_summary(_payload(outstanding=2, total=2))
    assert observation.outstanding_blocked_by == 2
    assert observation.total_blocked_by == 2


def test_an_errored_answer_is_never_authoritative_truth() -> None:
    payload = _payload() | {"errors": [{"message": "rate limited"}]}

    with pytest.raises(GitHubOutcomeUncertainError):
        parse_graphql_issue_dependencies_summary(payload)


@pytest.mark.parametrize(
    "payload",
    [
        "not-an-object",
        {},
        {"data": None},
        {"data": {}},
        {"data": {"repository": None}},
        {"data": {"repository": {}}},
        {"data": {"repository": {"databaseId": _GITHUB_REPOSITORY_ID}}},
        {"data": {"repository": {"databaseId": _GITHUB_REPOSITORY_ID, "issue": {}}}},
        {
            "data": {
                "repository": {
                    "databaseId": _GITHUB_REPOSITORY_ID,
                    "issue": {"databaseId": _GITHUB_ISSUE_ID},
                }
            }
        },
        _payload(repository_id=0),
        _payload(repository_id=True),
        _payload(issue_id=None),
        _payload(outstanding=None),
        _payload(total=None),
        _payload(outstanding="2"),
        _payload(outstanding=-1),
        _payload(total=-3),
        _payload(outstanding=1.0),
        _payload(outstanding=3, total=1),
    ],
)
def test_any_uninterpretable_shape_classifies_uncertain(payload: object) -> None:
    with pytest.raises(GitHubOutcomeUncertainError):
        parse_graphql_issue_dependencies_summary(payload)
