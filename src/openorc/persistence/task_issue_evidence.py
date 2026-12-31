"""Repositories for Task-owned current issue evidence (issue #610).

Focused SQL access over ``openorc.task_issue_evidence`` — the one-to-one
owned child of the Task aggregate. The evidence is created with the new Task
inside the existing short intake transaction (after fresh authoritative
verification), and only applicable authoritative observations of the exact
CURRENT Task can update it, change-only, under the caller's lock. Rows are
keyed by exact Task; stable identity and scope are immutable on every path.

The batched composition support (:func:`find_task_issue_evidence_by_ids`)
backs the on-demand issue reads' bounded current-Task join — one query over
the page's stable issue identities and scoped Repository, never a per-row
provider/detail/runtime fan-out. The attempt-history read
(:func:`list_task_attempts_for_issue`) is database-only by exact
Workspace/Repository and stable issue ID, including archives by default.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from openorc.domain.task_issue_evidence import (
    TaskIssueEvidence,
    TaskIssueEvidenceProvenance,
    TaskIssueEvidenceState,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.time import normalize_utc
from openorc.persistence.transactions import transaction

__all__ = [
    "create_task_issue_evidence",
    "find_task_issue_evidence",
    "find_task_issue_evidence_by_ids",
    "TaskAttemptHistoryEntry",
    "list_task_attempts_for_issue",
    "update_task_issue_evidence",
]

_EVIDENCE_COLUMNS = (
    "task_id, workspace_id, repository_id, github_issue_id, issue_number, title, "
    "html_url, state, latest_requirements_fingerprint, provenance, observed_at, "
    "provider_updated_at"
)
# The same columns, e-qualified for joins with the Task aggregate row.
_EVIDENCE_COLUMNS_QUALIFIED = (
    "e.task_id, e.workspace_id, e.repository_id, e.github_issue_id, e.issue_number, "
    "e.title, e.html_url, e.state, e.latest_requirements_fingerprint, e.provenance, "
    "e.observed_at, e.provider_updated_at"
)


def _evidence_from_row(row: Sequence[Any]) -> TaskIssueEvidence:
    return TaskIssueEvidence(
        task_id=row[0],
        workspace_id=row[1],
        repository_id=row[2],
        github_issue_id=row[3],
        issue_number=row[4],
        title=row[5],
        state=TaskIssueEvidenceState(row[7]),
        provenance=TaskIssueEvidenceProvenance(row[9]),
        html_url=row[6],
        latest_requirements_fingerprint=row[8],
        observed_at=None if row[10] is None else normalize_utc(row[10]),
        provider_updated_at=None if row[11] is None else normalize_utc(row[11]),
    )


def find_task_issue_evidence(pool: DatabasePool, *, task_id: UUID) -> TaskIssueEvidence | None:
    """Return one Task's evidence row, or ``None`` when unobserved/absent."""
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_EVIDENCE_COLUMNS} from openorc.task_issue_evidence where task_id = %s",
            (task_id,),
        ).fetchone()
    return None if row is None else _evidence_from_row(row)


def find_task_issue_evidence_by_ids(
    pool: DatabasePool, *, repository_id: UUID, task_ids: Sequence[UUID]
) -> dict[UUID, TaskIssueEvidence]:
    """Return the evidence rows of the addressed Tasks, batched (issue #610).

    One query over the exact Task identities scoped to the addressed
    Repository — the bounded batched read the issue-page composition uses;
    a foreign or absent Task id is the honest no-evidence fact the wire
    presents as nulls.
    """
    distinct_ids = list(dict.fromkeys(task_ids))
    if not distinct_ids:
        return {}
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_EVIDENCE_COLUMNS} from openorc.task_issue_evidence "
            "where repository_id = %s and task_id = any(%s) order by github_issue_id",
            (repository_id, distinct_ids),
        ).fetchall()
    return {evidence.task_id: evidence for evidence in map(_evidence_from_row, rows)}


@dataclass(frozen=True, slots=True)
class TaskAttemptHistoryEntry:
    """One Task attempt's evidence joined with its lifecycle facts (issue #610).

    ``evidence`` is the attempt's own Task-owned issue evidence;
    ``status``/``archived_at``/``created_at`` are the attempt's immutable
    lifecycle facts from the Task aggregate row — database-only, never a
    live provider fact.
    """

    evidence: TaskIssueEvidence
    status: str
    archived_at: datetime | None
    created_at: datetime
    updated_at: datetime


def list_task_attempts_for_issue(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    github_issue_id: int,
) -> list[TaskAttemptHistoryEntry]:
    """Return every Task attempt's evidence for one stable issue identity.

    The authorized DB-only attempt history (issue #610): all attempts —
    including archives by default — of the exact stable issue identity within
    the addressed Workspace Repository, each joined with its attempt's
    lifecycle facts. No provider lookup, no projection UUID; an authorized
    absent attempt set is empty, never a claim about the issue's existence
    in GitHub.
    """
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_EVIDENCE_COLUMNS_QUALIFIED}, t.status, t.archived_at, "
            "t.created_at, t.updated_at from openorc.task_issue_evidence e "
            "join openorc.tasks t on t.id = e.task_id "
            "where e.workspace_id = %s and e.repository_id = %s "
            "and e.github_issue_id = %s "
            "order by t.created_at, e.task_id",
            (workspace_id, repository_id, github_issue_id),
        ).fetchall()

    def _entry(row: Sequence[Any]) -> TaskAttemptHistoryEntry:
        return TaskAttemptHistoryEntry(
            evidence=_evidence_from_row(row[:12]),
            status=row[12],
            archived_at=None if row[13] is None else normalize_utc(row[13]),
            created_at=normalize_utc(row[14]),
            updated_at=normalize_utc(row[15]),
        )

    return [_entry(row) for row in rows]


def lock_task_issue_evidence(conn: Any, *, task_id: UUID) -> TaskIssueEvidence | None:
    """Read one Task's evidence row under an exclusive row lock, or ``None``.

    The authoritative observation write phase's before-image read (issue
    #610): the caller owns the transaction and the currentness proof; the
    locked evidence row is the true durable state the conditional update
    compares against.
    """
    row = conn.execute(
        f"select {_EVIDENCE_COLUMNS} from openorc.task_issue_evidence "
        "where task_id = %s for update",
        (task_id,),
    ).fetchone()
    return None if row is None else _evidence_from_row(row)


def create_task_issue_evidence(conn: Any, *, evidence: TaskIssueEvidence) -> None:
    """Insert one evidence row inside the caller's intake transaction.

    The caller owns the transaction: creation happens with the new Task in
    the existing short intake transaction after fresh authoritative
    verification. The row is the Task's own evidence; a conflict (an evidence
    row already keyed by this Task) is a violated durable invariant surfacing
    as the driver exception, never a silent rewrite.
    """
    conn.execute(
        "insert into openorc.task_issue_evidence "
        "(task_id, workspace_id, repository_id, github_issue_id, issue_number, "
        "title, html_url, state, latest_requirements_fingerprint, provenance, "
        "observed_at, provider_updated_at) "
        "values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now(), %s)",
        (
            evidence.task_id,
            evidence.workspace_id,
            evidence.repository_id,
            evidence.github_issue_id,
            evidence.issue_number,
            evidence.title,
            evidence.html_url,
            evidence.state.value,
            evidence.latest_requirements_fingerprint,
            evidence.provenance.value,
            evidence.provider_updated_at,
        ),
    )


def update_task_issue_evidence(
    conn: Any,
    *,
    task_id: UUID,
    workspace_id: UUID,
    repository_id: UUID,
    github_issue_id: int,
    title: str,
    state: TaskIssueEvidenceState,
    latest_requirements_fingerprint: str,
    html_url: str | None,
    provider_updated_at: Any,
) -> tuple[bool, bool]:
    """Apply one authoritative observation of the exact current Task, change-only.

    The caller owns the transaction; the evidence row is already locked by
    the caller's :func:`lock_task_issue_evidence` read. The owning Task row
    is locked FIRST — the same row lock archival takes — so the currentness
    check below serializes with a concurrent archival instead of racing it:
    an archived attempt's evidence can never be mutated by an in-flight
    observation (issue #608), and the archived fact is reported truthfully
    rather than being indistinguishable from a no-op. Same-value
    observations are true no-ops (``updated_at``/``observed_at``
    preserved); scope and stable identity are immutable. Returns ``(applied,
    archived)``: ``applied`` is the change-only write fact; ``archived``
    reports a positively observed archival — a moved-on Task whose evidence
    this invocation correctly did not touch. ``archived`` is never returned
    for a missing row: the caller's locked read is the missing-row guard.
    """
    locked = conn.execute(
        "select archived_at is not null from openorc.tasks where id = %s for update",
        (task_id,),
    ).fetchone()
    if locked is None:  # pragma: no cover - the parent Task cannot vanish
        return False, False
    if bool(locked[0]):
        return False, True
    row = conn.execute(
        "update openorc.task_issue_evidence set "
        "title = %s, state = %s, latest_requirements_fingerprint = %s, "
        "html_url = %s, observed_at = now(), provider_updated_at = %s, "
        "provenance = %s, updated_at = now() "
        "where task_id = %s and workspace_id = %s and repository_id = %s "
        "and github_issue_id = %s "
        "and exists (select 1 from openorc.tasks t where t.id = task_issue_evidence.task_id "
        "and t.archived_at is null) "
        "and (title, state, latest_requirements_fingerprint, html_url, "
        "provider_updated_at) is distinct from (%s, %s, %s, %s, %s) "
        "returning task_id, (select archived_at is not null "
        "from openorc.tasks where id = task_issue_evidence.task_id)",
        (
            title,
            state.value,
            latest_requirements_fingerprint,
            html_url,
            provider_updated_at,
            TaskIssueEvidenceProvenance.OBSERVED.value,
            task_id,
            workspace_id,
            repository_id,
            github_issue_id,
            title,
            state.value,
            latest_requirements_fingerprint,
            html_url,
            provider_updated_at,
        ),
    ).fetchone()
    return row is not None, False
