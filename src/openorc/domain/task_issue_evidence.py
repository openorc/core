"""Task-owned current issue evidence (issue #610).

GitHub owns the backlog; OpenOrc owns Tasks. Every Task — current or
archived — carries its own immutable-under-archival evidence of the exact
GitHub issue it was created from and the LAST OBSERVED issue facts. No
independent issue entity, projection UUID, or backlog mirror backs this
evidence: the stable GitHub issue ID and repository-local number are the
only identities, and for an issue with no Task no durable row is required.

- ``provenance`` is truthful observation history. ``observed`` evidence was
  written by an applicable authoritative observation of the exact current
  Task. ``legacy_retained_observation`` evidence was backfilled by the #610
  migration from the retired shared projection row — for an archived
  attempt, that row may have changed since archival, so the label records a
  RETAINED observation, never a verified as-of-archive observation, and the
  recorded provider instants are copied verbatim (never invented).
- ``latest_requirements_fingerprint`` is the computed title+body digest of
  the last observation. It is deliberately NOT the Owner-accepted
  ``source_requirements_fingerprint``: that baseline stays NULL until
  successful Start and only Start and safe exact Ignore capture or change
  it under the existing rules. A mere observation never overwrites the
  accepted baseline and never fabricates accepted requirements.
- Honest nullability: ``html_url``, ``observed_at``, and
  ``provider_updated_at`` are ``None`` when the fact was never observed.
  Unknown is never conflated with empty, and presentation facts never feed
  the requirements fingerprint.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

__all__ = [
    "TaskIssueEvidence",
    "TaskIssueEvidenceProvenance",
    "TaskIssueEvidenceState",
]

_FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")


class TaskIssueEvidenceProvenance(StrEnum):
    """The truthful observation provenance of one evidence row."""

    OBSERVED = "observed"
    LEGACY_RETAINED_OBSERVATION = "legacy_retained_observation"


class TaskIssueEvidenceState(StrEnum):
    """The observed open/closed state vocabulary of the evidence."""

    OPEN = "open"
    CLOSED = "closed"


@dataclass(frozen=True, slots=True)
class TaskIssueEvidence:
    """One Task's owned evidence of its exact source issue (issue #610).

    ``task_id`` is the owning Task (the primary key: one evidence row per
    Task, never shared across attempts). ``github_issue_id`` and
    ``issue_number`` are the stable identity and repository-local address of
    the source issue; ``title``/``html_url``/``state`` are the last observed
    presentation facts; ``latest_requirements_fingerprint`` is the computed
    digest of the last observed title+body. The provenance and instants are
    truthful: migration-backfilled rows for archived attempts are labeled
    ``legacy_retained_observation`` and never claimed as verified
    as-of-archive facts.
    """

    task_id: UUID
    workspace_id: UUID
    repository_id: UUID
    github_issue_id: int
    issue_number: int
    title: str
    state: TaskIssueEvidenceState
    provenance: TaskIssueEvidenceProvenance
    html_url: str | None = None
    latest_requirements_fingerprint: str | None = None
    observed_at: datetime | None = None
    provider_updated_at: datetime | None = None

    def __post_init__(self) -> None:
        for name in ("task_id", "workspace_id", "repository_id"):
            if not isinstance(getattr(self, name), UUID):
                raise ValueError(f"TaskIssueEvidence.{name} must be a UUID")
        for name in ("github_issue_id", "issue_number"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(
                    f"TaskIssueEvidence.{name} must be a positive integer, got {value!r}"
                )
        if not isinstance(self.title, str) or not self.title.strip():
            raise ValueError("TaskIssueEvidence.title must be a non-empty string")
        if not isinstance(self.state, TaskIssueEvidenceState):
            raise ValueError("TaskIssueEvidence.state must be a TaskIssueEvidenceState value")
        if not isinstance(self.provenance, TaskIssueEvidenceProvenance):
            raise ValueError(
                "TaskIssueEvidence.provenance must be a TaskIssueEvidenceProvenance value"
            )
        if self.html_url is not None and (
            not isinstance(self.html_url, str) or not self.html_url.strip()
        ):
            raise ValueError("TaskIssueEvidence.html_url must be None or a non-empty string")
        if self.latest_requirements_fingerprint is not None and (
            not isinstance(self.latest_requirements_fingerprint, str)
            or not _FINGERPRINT_PATTERN.match(self.latest_requirements_fingerprint)
        ):
            raise ValueError(
                "TaskIssueEvidence.latest_requirements_fingerprint must be a "
                "lowercase hex SHA-256 digest or None"
            )
        for name in ("observed_at", "provider_updated_at"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, datetime):
                raise ValueError(f"TaskIssueEvidence.{name} must be None or a datetime")
