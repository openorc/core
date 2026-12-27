"""Repositories for operational-failure disposition state (F4, issue #251).

Explicit SQL repositories over the ``openorc`` schema for
``openorc.operational_failure_episodes`` and
``openorc.operational_failure_attempts`` — the durable failure-episode and
authorized-attempt facts of the Level 2 operational-failure disposition.
Rows map to transport-independent domain objects from
:mod:`openorc.domain.operational_failures`; instants returned from Postgres
are normalized to timezone-aware UTC at this boundary. Subjects are canonical
JSON objects through the domain canonicalizer and an explicit ``Jsonb``
adapter.

The disposition lifecycle is enforced by conditional statements and the
migration's unique backstops only:

- the episode insert is protected by the
  ``operational_failure_episodes_original_attempt_uniq`` unique constraint:
  exactly one episode per original durable logical attempt identity, so a
  repeated or raced failure report can never mint a second episode. A
  violated uniqueness surfaces as ``UniqueViolation``; translating it into
  typed application outcomes is a service-layer concern.
- the attempt insert is protected by
  ``operational_failure_attempts_episode_ordinal_uniq`` (one ordinal per
  episode) and ``operational_failure_attempts_source_attempt_uniq`` (at most
  one successor per failed attempt across the whole history): a duplicate or
  replayed disposition is a rejected no-op, never a second authorization.
- the escalation marking is a conditional set-once transition
  (``escalated_task_block_id IS NULL`` -> the exact TaskBlock id): the
  episode's terminal disposition is written exactly once, atomically with
  the F3 installation that owns it, and never cleared afterwards.

Rows carry only safe identity/classification facts. No prompts, exception
text or stacks, provider messages, credentials, or transcripts belong here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from openorc.domain.operational_failures import (
    GitHubMergeOperation,
    OperationalFailureAttempt,
    OperationalFailureAttemptKind,
    OperationalFailureCode,
    OperationalFailureEpisode,
    OperationalFailureFamily,
    OperationalFailureSourceKind,
    OriginalAttemptKind,
    OutstandingAuthorizedRetryAttempt,
    PRAuthorizationPresentationOperation,
    canonical_failure_subject,
    operational_failure_family_from_value,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.persistence.pool import DatabasePool
from openorc.persistence.time import normalize_utc
from openorc.persistence.transactions import transaction

__all__ = [
    "bind_retry_attempt_execution",
    "consume_operational_failure_attempt",
    "create_operational_failure_attempt",
    "create_operational_failure_episode",
    "find_operational_failure_attempt_by_resulting_execution",
    "get_operational_failure_attempt",
    "get_operational_failure_attempt_by_source",
    "get_operational_failure_attempt_for_update",
    "list_outstanding_response_correction_attempts",
    "resolve_response_correction_attempt_outcome",
    "get_operational_failure_episode",
    "get_operational_failure_episode_by_original_attempt",
    "list_operational_failure_attempts",
    "list_outstanding_authorized_retry_attempts",
    "mark_episode_escalated",
]

_EPISODE_COLUMNS = (
    "id, workspace_id, task_id, operation_family, original_attempt_kind, "
    "original_attempt_id, subject, escalated_task_block_id, created_at"
)

_ATTEMPT_COLUMNS = (
    "id, workspace_id, task_id, episode_id, ordinal, source_kind, "
    "source_attempt_id, error_code, not_before, resulting_execution_id, "
    "consumed_at, created_at, attempt_kind, resolved_kind, resolved_at"
)

# The F12 startup-recovery enumeration's supported retry families (issue
# #316): exactly the three families F4's eligibility matrix can authorize.
# The per-family outstanding predicate is expressed beside them in the
# lookup below; no other family ever yields a recovery candidate.
# The startup-recovery enumeration's supported corrective families (issue
# #580): exactly the three planning/review families the one-shot corrective
# disposition can authorize. The reviewer family's executing expectation
# admits both Task flavors its iterations address (planning review and
# PR/head review); the executing service re-proves the exact subject itself.
_CORRECTION_FAMILY_VALUES = (
    PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH.value,
    PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH.value,
    PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW.value,
)

_OUTSTANDING_RETRY_FAMILY_VALUES = (
    PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION.value,
    GitHubMergeOperation.EXACT_HEAD_MERGE.value,
    PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION.value,
)


def _require_uuid(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise ValueError(f"operational-failure {name} must be a UUID")


def _episode_from_row(row: Sequence[Any]) -> OperationalFailureEpisode:
    return OperationalFailureEpisode(
        id=row[0],
        workspace_id=row[1],
        task_id=row[2],
        operation_family=operational_failure_family_from_value(row[3]),
        original_attempt_kind=OriginalAttemptKind(row[4]),
        original_attempt_id=row[5],
        subject=row[6],
        escalated_task_block_id=row[7],
        created_at=normalize_utc(row[8]),
    )


def _attempt_from_row(row: Sequence[Any]) -> OperationalFailureAttempt:
    return OperationalFailureAttempt(
        id=row[0],
        workspace_id=row[1],
        task_id=row[2],
        episode_id=row[3],
        ordinal=row[4],
        source_kind=OperationalFailureSourceKind(row[5]),
        source_attempt_id=row[6],
        error_code=OperationalFailureCode(row[7]),
        not_before=normalize_utc(row[8]),
        resulting_execution_id=row[9],
        consumed_at=None if row[10] is None else normalize_utc(row[10]),
        created_at=normalize_utc(row[11]),
        attempt_kind=OperationalFailureAttemptKind(row[12]),
        resolved_kind=row[13],
        resolved_at=None if row[14] is None else normalize_utc(row[14]),
    )


def _outstanding_from_row(row: Sequence[Any]) -> OutstandingAuthorizedRetryAttempt:
    return OutstandingAuthorizedRetryAttempt(
        attempt_id=row[0],
        workspace_id=row[1],
        task_id=row[2],
        episode_id=row[3],
        ordinal=row[4],
        operation_family=operational_failure_family_from_value(row[5]),
        not_before=normalize_utc(row[6]),
    )


def get_operational_failure_episode_by_original_attempt(
    pool: DatabasePool,
    *,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: UUID,
) -> OperationalFailureEpisode | None:
    """Return the episode rooted at one original attempt identity, or ``None``."""
    _require_uuid(original_attempt_id, "original_attempt_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_EPISODE_COLUMNS} from openorc.operational_failure_episodes "
            "where original_attempt_kind = %s and original_attempt_id = %s",
            (original_attempt_kind.value, original_attempt_id),
        ).fetchone()
    return None if row is None else _episode_from_row(row)


def get_operational_failure_episode(
    pool: DatabasePool, *, episode_id: UUID
) -> OperationalFailureEpisode | None:
    """Return one failure episode by id, or ``None`` when it does not exist."""
    _require_uuid(episode_id, "episode_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_EPISODE_COLUMNS} from openorc.operational_failure_episodes where id = %s",
            (episode_id,),
        ).fetchone()
    return None if row is None else _episode_from_row(row)


def create_operational_failure_episode(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    operation_family: OperationalFailureFamily,
    original_attempt_kind: OriginalAttemptKind,
    original_attempt_id: UUID,
    subject: Any,
) -> OperationalFailureEpisode:
    """Insert one failure episode exactly once for its original attempt identity.

    The unique ``(original_attempt_kind, original_attempt_id)`` backstop
    rejects a second episode for the same logical attempt with
    ``UniqueViolation``. The composite foreign key keeps the episode in the
    addressed Task/Workspace scope (``ForeignKeyViolation`` otherwise).
    ``created_at`` is database-stamped.
    """
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(original_attempt_id, "original_attempt_id")
    canonical_subject = canonical_failure_subject(subject)
    with transaction(pool) as conn:
        row = conn.execute(
            "insert into openorc.operational_failure_episodes "
            "(workspace_id, task_id, operation_family, original_attempt_kind, "
            "original_attempt_id, subject) "
            "values (%s, %s, %s, %s, %s, %s) "
            f"returning {_EPISODE_COLUMNS}",
            (
                workspace_id,
                task_id,
                operation_family.value,
                original_attempt_kind.value,
                original_attempt_id,
                Jsonb(dict(canonical_subject)),
            ),
        ).fetchone()
    assert row is not None
    return _episode_from_row(row)


def list_operational_failure_attempts(
    pool: DatabasePool, *, episode_id: UUID
) -> list[OperationalFailureAttempt]:
    """List an episode's authorized attempts in ordinal order."""
    _require_uuid(episode_id, "episode_id")
    with transaction(pool) as conn:
        rows = conn.execute(
            f"select {_ATTEMPT_COLUMNS} from openorc.operational_failure_attempts "
            "where episode_id = %s order by ordinal",
            (episode_id,),
        ).fetchall()
    return [_attempt_from_row(row) for row in rows]


def get_operational_failure_attempt(
    pool: DatabasePool, *, attempt_id: UUID
) -> OperationalFailureAttempt | None:
    """Return one authorized attempt by id, or ``None`` when it does not exist."""
    _require_uuid(attempt_id, "attempt_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_ATTEMPT_COLUMNS} from openorc.operational_failure_attempts where id = %s",
            (attempt_id,),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def get_operational_failure_attempt_by_source(
    pool: DatabasePool,
    *,
    source_kind: OperationalFailureSourceKind,
    source_attempt_id: UUID,
) -> OperationalFailureAttempt | None:
    """Return the one successor of a failed attempt, or ``None`` when undisposed.

    The ``operational_failure_attempts_source_attempt_uniq`` unique
    constraint guarantees at most one successor per failed attempt across
    the whole history; this read resolves it for duplicate-report detection
    and idempotent disposition echoes.
    """
    _require_uuid(source_attempt_id, "source_attempt_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_ATTEMPT_COLUMNS} from openorc.operational_failure_attempts "
            "where source_kind = %s and source_attempt_id = %s",
            (source_kind.value, source_attempt_id),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def find_operational_failure_attempt_by_resulting_execution(
    pool: DatabasePool,
    *,
    resulting_execution_id: UUID,
) -> OperationalFailureAttempt | None:
    """Return the authorized attempt bound to one resulting Execution, or ``None``.

    The read-side of ``bind_retry_attempt_execution``'s set-once binding: the
    failure-reporting seam resolves whether a failing Execution is a durably
    authorized retry's effect row. A binding is unique per Execution; nothing
    is written here.
    """
    _require_uuid(resulting_execution_id, "resulting_execution_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_ATTEMPT_COLUMNS} from openorc.operational_failure_attempts "
            "where resulting_execution_id = %s",
            (resulting_execution_id,),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def create_operational_failure_attempt(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    episode_id: UUID,
    ordinal: int,
    source_kind: OperationalFailureSourceKind,
    source_attempt_id: UUID,
    error_code: OperationalFailureCode,
    not_before: Any,
    attempt_kind: OperationalFailureAttemptKind = OperationalFailureAttemptKind.RETRY,
) -> OperationalFailureAttempt:
    """Insert one authorized additional attempt exactly once.

    The episode/ordinal and source-attempt unique backstops reject a second
    successor for the same failed attempt with ``UniqueViolation``; the
    composite foreign key keeps the attempt in its episode's Task/Workspace
    scope. ``not_before`` must be a timezone-aware UTC instant computed by
    the calling service's injectable clock at authorization time. The
    authorization flavor defaults to the established retry form; the
    corrective-response flavor (issue #580) is set explicitly at its own
    authorization and never consumes the retry budget.
    """
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(episode_id, "episode_id")
    _require_uuid(source_attempt_id, "source_attempt_id")
    with transaction(pool) as conn:
        row = conn.execute(
            "insert into openorc.operational_failure_attempts "
            "(workspace_id, task_id, episode_id, ordinal, source_kind, "
            "source_attempt_id, error_code, not_before, attempt_kind) "
            "values (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            f"returning {_ATTEMPT_COLUMNS}",
            (
                workspace_id,
                task_id,
                episode_id,
                ordinal,
                source_kind.value,
                source_attempt_id,
                error_code.value,
                not_before,
                attempt_kind.value,
            ),
        ).fetchone()
    assert row is not None
    return _attempt_from_row(row)


def bind_retry_attempt_execution(
    pool: DatabasePool,
    *,
    attempt_id: UUID,
    task_id: UUID,
    workspace_id: UUID,
    resulting_execution_id: UUID,
) -> OperationalFailureAttempt | None:
    """Bind one consumed authorization to its resulting Execution exactly once.

    The narrow, durable association a subsequent failure report must match:
    one atomic conditional update applies while the attempt is in the
    addressed Task/Workspace scope and either still unbound
    (``resulting_execution_id IS NULL``) or already bound to exactly the
    proposed Execution (the documented idempotent rebind). A different
    already-bound Execution leaves zero rows: the set-once guard refuses the
    second identity before any foreign-key check, and the calling service
    fails closed on ``None``. The binding is never cleared or rewritten.
    """
    _require_uuid(attempt_id, "attempt_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(resulting_execution_id, "resulting_execution_id")
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.operational_failure_attempts "
            "set resulting_execution_id = %s "
            "where id = %s and task_id = %s and workspace_id = %s "
            "and (resulting_execution_id is null or resulting_execution_id = %s) "
            f"returning {_ATTEMPT_COLUMNS}",
            (
                resulting_execution_id,
                attempt_id,
                task_id,
                workspace_id,
                resulting_execution_id,
            ),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def consume_operational_failure_attempt(
    pool: DatabasePool,
    *,
    attempt_id: UUID,
    task_id: UUID,
    workspace_id: UUID,
    consumed_at: Any,
) -> OperationalFailureAttempt | None:
    """Consume one authorized merge attempt exactly once (F5d, issue #267).

    The set-once consumption stamp the executing seam writes atomically
    BEFORE the outbound merge it runs — the minimum durable claim/consumption
    and subsequent-failure evidence for a merge attempt, without a fake
    resulting Execution. One atomic conditional update applies while the
    attempt is in the addressed Task/Workspace scope and still unconsumed
    (``consumed_at IS NULL``); a consumed, out-of-scope, or missing attempt
    leaves zero rows and the calling service fails closed on ``None`` — a
    duplicate or replayed execution can never re-consume the authorization
    or resend the mutation. The stamp is never cleared or rewritten.
    """
    _require_uuid(attempt_id, "attempt_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(workspace_id, "workspace_id")
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.operational_failure_attempts "
            "set consumed_at = %s "
            "where id = %s and task_id = %s and workspace_id = %s "
            "and consumed_at is null "
            f"returning {_ATTEMPT_COLUMNS}",
            (consumed_at, attempt_id, task_id, workspace_id),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def mark_episode_escalated(
    pool: DatabasePool,
    *,
    episode_id: UUID,
    task_id: UUID,
    workspace_id: UUID,
    escalated_task_block_id: UUID,
) -> OperationalFailureEpisode | None:
    """Stamp the episode's terminal disposition exactly once.

    The conditional update applies only while the episode is in the addressed
    Task/Workspace scope and still unescalated
    (``escalated_task_block_id IS NULL``), writing the exact TaskBlock the
    F3 installation returned. ``None`` means the episode is missing, out of
    scope, or already terminally disposed — a rejected no-op that must never
    be retried blindly; the calling service fails closed instead of marking
    twice. The stamp is never cleared afterwards.
    """
    _require_uuid(episode_id, "episode_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(escalated_task_block_id, "escalated_task_block_id")
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.operational_failure_episodes "
            "set escalated_task_block_id = %s "
            "where id = %s and task_id = %s and workspace_id = %s "
            "and escalated_task_block_id is null "
            f"returning {_EPISODE_COLUMNS}",
            (escalated_task_block_id, episode_id, task_id, workspace_id),
        ).fetchone()
    return None if row is None else _episode_from_row(row)


def get_operational_failure_attempt_for_update(
    pool: DatabasePool,
    *,
    attempt_id: UUID,
) -> OperationalFailureAttempt | None:
    """Return one authorized attempt row-locked, or ``None`` when missing.

    The locked read the corrective-disposition seams use to serialize the
    attempt's consumption and outcome writes with the triage's own reads,
    in Task-lock-first order.
    """
    _require_uuid(attempt_id, "attempt_id")
    with transaction(pool) as conn:
        row = conn.execute(
            f"select {_ATTEMPT_COLUMNS} from openorc.operational_failure_attempts "
            "where id = %s for update",
            (attempt_id,),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def resolve_response_correction_attempt_outcome(
    pool: DatabasePool,
    *,
    attempt_id: UUID,
    task_id: UUID,
    workspace_id: UUID,
    resolved_kind: str,
    resolved_at: Any,
) -> OperationalFailureAttempt | None:
    """Stamp a corrective attempt's terminal outcome exactly once (issue #580).

    The set-once conditional update applies while the attempt is in the
    addressed Task/Workspace scope, is corrective-flavored, and carries no
    resolution yet (``resolved_at IS NULL``). ``None`` means the attempt is
    missing, out of scope, retry-flavored, or already resolved — the calling
    seam fails closed instead of rewriting a settled outcome. The stamp is
    never cleared or rewritten; the bounded startup recovery skips resolved
    attempts.
    """
    _require_uuid(attempt_id, "attempt_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(workspace_id, "workspace_id")
    if not isinstance(resolved_kind, str) or not resolved_kind:
        raise ValueError("the corrective outcome requires a non-empty resolution kind")
    with transaction(pool) as conn:
        row = conn.execute(
            "update openorc.operational_failure_attempts "
            "set resolved_kind = %s, resolved_at = %s "
            "where id = %s and task_id = %s and workspace_id = %s "
            "and attempt_kind = 'response_correction' and resolved_at is null "
            f"returning {_ATTEMPT_COLUMNS}",
            (resolved_kind, resolved_at, attempt_id, task_id, workspace_id),
        ).fetchone()
    return None if row is None else _attempt_from_row(row)


def list_outstanding_response_correction_attempts(
    pool: DatabasePool,
    *,
    limit: int,
    after_episode_id: UUID | None = None,
) -> list[OutstandingAuthorizedRetryAttempt]:
    """List the bounded startup-recovery corrective candidates (issue #580).

    Exactly the authorized, not-yet-executed, not-yet-resolved one-shot
    corrective-response attempts of non-escalated episodes in the three
    in-scope planning/review families, on Tasks whose status still matches
    the family's executing expectation — the same enumeration discipline as
    the retry lookup, with the corrective attempt kind as the candidate
    source. A consumed or resolved attempt is never enumerated: consumption
    means the corrective turn was submitted (its receipt owns the outcome)
    and a resolution means the authorization reached a terminal outcome, so
    neither can be re-submitted.

    Keyset paging orders by episode id and ``limit`` bounds one page; the
    read never mutates the ledger and yields no workflow authority: the
    executing service re-proves everything.
    """
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError("the outstanding-correction lookup requires a positive limit")
    if after_episode_id is not None:
        _require_uuid(after_episode_id, "after_episode_id")
    with transaction(pool) as conn:
        rows = conn.execute(
            "select a.id, a.workspace_id, a.task_id, a.episode_id, a.ordinal, "
            "e.operation_family, a.not_before "
            "from openorc.operational_failure_attempts a "
            "join openorc.operational_failure_episodes e on e.id = a.episode_id "
            "join openorc.tasks t on t.id = a.task_id "
            "where e.escalated_task_block_id is null "
            "and e.operation_family = any(%s) "
            "and a.attempt_kind = 'response_correction' "
            "and a.consumed_at is null and a.resolved_at is null "
            "and a.ordinal = (select max(a2.ordinal) "
            "from openorc.operational_failure_attempts a2 "
            "where a2.episode_id = a.episode_id) "
            "and ((e.operation_family = %s and t.status = 'planning') "
            "or (e.operation_family = %s and t.status = 'planning') "
            "or (e.operation_family = %s and t.status in ('planning', 'reviewing'))) "
            "and (%s::uuid is null or a.episode_id > %s::uuid) "
            "order by a.episode_id "
            "limit %s",
            (
                _CORRECTION_FAMILY_VALUES,
                PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH.value,
                PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH.value,
                PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW.value,
                after_episode_id,
                after_episode_id,
                limit,
            ),
        ).fetchall()
    return [_outstanding_from_row(row) for row in rows]


def list_outstanding_authorized_retry_attempts(
    pool: DatabasePool,
    *,
    limit: int,
    after_episode_id: UUID | None = None,
) -> list[OutstandingAuthorizedRetryAttempt]:
    """List the bounded startup-recovery retry candidates (F12, issue #316).

    Exactly the latest authorized attempt of each non-escalated episode in a
    supported retry family whose one-shot evidence still proves the
    authorization unexecuted: an implementation-execution attempt without its
    bound resulting Execution, or a merge/presentation attempt without its
    consumption stamp. A predecessor attempt is always durably consumed by
    the time a successor is authorized, so the per-episode maximum ordinal is
    the only candidate.

    The enumeration is additionally scoped to the coarse Task status each
    supported family's executing service expects (the SQL expression of the
    recovery's family→status expectations): a candidate whose Task has since
    moved on is never enumerated at all, so historical candidates cannot
    occupy — or permanently starve — the recovery pass's bounded budget. The
    arranging worker still re-derives the exact current Task facts from
    committed state at arrangement time.

    Keyset paging orders by episode id — ``after_episode_id`` is a paging
    hint, never authority — and ``limit`` bounds one page; the caller's next
    page revisits the rest. The read never mutates the ledger, never clears
    or rewrites history, and yields no workflow authority: the executing
    service re-proves everything.
    """
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError("the outstanding-retry lookup requires a positive limit")
    if after_episode_id is not None:
        _require_uuid(after_episode_id, "after_episode_id")
    with transaction(pool) as conn:
        rows = conn.execute(
            "select a.id, a.workspace_id, a.task_id, a.episode_id, a.ordinal, "
            "e.operation_family, a.not_before "
            "from openorc.operational_failure_attempts a "
            "join openorc.operational_failure_episodes e on e.id = a.episode_id "
            "join openorc.tasks t on t.id = a.task_id "
            "where e.escalated_task_block_id is null "
            "and e.operation_family = any(%s) "
            "and a.ordinal = (select max(a2.ordinal) "
            "from openorc.operational_failure_attempts a2 "
            "where a2.episode_id = a.episode_id) "
            "and ((e.operation_family = %s and a.resulting_execution_id is null) "
            "or (e.operation_family in (%s, %s) and a.consumed_at is null)) "
            "and ((e.operation_family = %s and t.status = 'implementing') "
            "or (e.operation_family = %s and t.status = 'waiting_for_owner') "
            "or (e.operation_family = %s and t.status = 'implementing')) "
            "and (%s::uuid is null or a.episode_id > %s::uuid) "
            "order by a.episode_id "
            "limit %s",
            (
                list(_OUTSTANDING_RETRY_FAMILY_VALUES),
                PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION.value,
                GitHubMergeOperation.EXACT_HEAD_MERGE.value,
                PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION.value,
                PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION.value,
                GitHubMergeOperation.EXACT_HEAD_MERGE.value,
                PRAuthorizationPresentationOperation.EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION.value,
                after_episode_id,
                after_episode_id,
                limit,
            ),
        ).fetchall()
    return [_outstanding_from_row(row) for row in rows]
