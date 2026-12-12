"""Shared review_result envelope serialization tests (issue #492).

Ordinary deterministic tests: no database, no network. These prove the one
shared outbound Producer-handoff boundary serializes a validated typed
Reviewer outcome to its canonical v1 wire value — never an internal domain
representation — while preserving the substantive Reviewer fields verbatim
and round-tripping through the shared formal-response parser.
"""

from __future__ import annotations

import json

import pytest

from openorc.domain.reviews import ReviewOutcome
from openorc.protocol import parsing
from openorc.protocol.models import (
    REVIEW_OUTCOME_ACCEPTED,
    REVIEW_OUTCOME_CHANGES_REQUESTED,
    REVIEW_RESULT_FAMILY,
    SCHEMA_VERSION,
    ReviewFinding,
    ReviewResult,
)
from openorc.services.errors import ConflictError
from openorc.services.review_result_envelope import serialize_review_result

_SUMMARY = "The implementation resolves the reported defect."
_FINDINGS = (
    ReviewFinding(summary="Clarify scope", details="Say which module changes."),
    ReviewFinding(summary="Add tests", details="Cover the duplicate-send edge."),
)

_OUTCOME_CASES = [
    (ReviewOutcome.ACCEPTED, REVIEW_OUTCOME_ACCEPTED, ()),
    (REVIEW_OUTCOME_ACCEPTED, REVIEW_OUTCOME_ACCEPTED, ()),
    (ReviewOutcome.CHANGES_REQUESTED, REVIEW_OUTCOME_CHANGES_REQUESTED, _FINDINGS),
    (
        REVIEW_OUTCOME_CHANGES_REQUESTED,
        REVIEW_OUTCOME_CHANGES_REQUESTED,
        _FINDINGS,
    ),
]


@pytest.mark.parametrize(("outcome", "wire_outcome", "findings"), _OUTCOME_CASES)
def test_serialization_emits_the_canonical_wire_outcome(
    outcome: str, wire_outcome: str, findings: tuple[ReviewFinding, ...]
) -> None:
    """Both validated typed outcome representations serialize to the exact
    canonical uppercase wire value with the substantive fields verbatim."""
    review_result = ReviewResult(outcome=outcome, summary=_SUMMARY, findings=findings)

    payload = json.loads(serialize_review_result(review_result))

    assert payload == {
        "type": REVIEW_RESULT_FAMILY,
        "schema_version": SCHEMA_VERSION,
        "outcome": wire_outcome,
        "summary": _SUMMARY,
        "findings": [
            {"summary": finding.summary, "details": finding.details} for finding in findings
        ],
    }


@pytest.mark.parametrize(("outcome", "wire_outcome", "findings"), _OUTCOME_CASES)
def test_serialized_envelope_round_trips_through_the_formal_parser(
    outcome: str, wire_outcome: str, findings: tuple[ReviewFinding, ...]
) -> None:
    """The emitted envelope validates against the canonical v1 schema and
    parses back into the identical typed Reviewer result."""
    review_result = ReviewResult(outcome=outcome, summary=_SUMMARY, findings=findings)

    parsed = parsing.parse_formal_response(
        serialize_review_result(review_result), expected_family=REVIEW_RESULT_FAMILY
    )

    assert isinstance(parsed, ReviewResult)
    assert parsed.outcome == wire_outcome
    assert parsed.summary == _SUMMARY
    assert parsed.findings == findings


def test_serialization_refuses_an_outcome_outside_the_reviewer_vocabulary() -> None:
    """An outcome that is neither validated representation fails closed
    instead of emitting a non-canonical envelope."""
    review_result = ReviewResult(outcome="conditionally_accepted", summary=_SUMMARY, findings=())

    with pytest.raises(ConflictError, match="outside the validated"):
        serialize_review_result(review_result)
