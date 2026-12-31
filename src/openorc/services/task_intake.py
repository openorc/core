"""Authoritative Task intake services (issue #609).

Create a Task only after a fresh authoritative GitHub check, immediately
before the short creation transaction. GitHub owns issue decomposition,
hierarchy, and dependencies: OpenOrc maintains no dependency mirror and
consults dependencies exactly once, at Create Task, as an ADVISORY
warning an authorized caller may explicitly acknowledge. The critical
path is strictly ordered to minimize the race window the
fresh-observation contract exists for:

1. the fresh B3 issue reconciliation (issue existence/open state + the
   requirements fingerprint, refreshing the projection) — external GitHub
   I/O with no database transaction open. It resolves and validates the
   explicit currently usable installation route (a hard prerequisite) and
   establishes the exact stable repository/issue identity and the fresh
   repository address every later step reuses; the freshly reconciled
   fingerprint refreshes the issue projection only and is deliberately
   NOT frozen onto the Task (issue #233);
2. the current-Task pre-check: an existing current Task converges onto
   the winner with ``created=False`` BEFORE any dependency consultation —
   a duplicate intake never pays the advisory cost and never receives a
   warning;
3. the minimal authoritative dependency consultation: ONE documented
   GraphQL ``Issue.issueDependenciesSummary`` read for the exact issue,
   reusing the route and fresh address B3 verified, binding the answer to
   the stable identities B3 established (a well-formed answer for a
   different subject is a hard identity conflict, never an acknowledgeable
   unknown), and classifying every observation failure as explicitly
   UNKNOWN rather than an authoritative zero. No dependency edges, no
   related-issue listings, no graph traversal, no mirror, no cache;
4. the guard and the advisory decision share ONE short transaction: the
   account-deletion barrier is the FIRST lock acquisition, the Repository
   row lock re-proves the exact installation route (a rebound or unbound
   route is a typed stale refusal no acknowledgement can bypass), and the
   current-Task recheck plus the warning/acknowledgement decision are
   evaluated under those same held locks — a route rebind or account
   revocation cannot commit in the gap between the guard and the returned
   decision, so neither a creation nor a warning ever rests on a
   superseded route or a revoked account;
5. the advisory decision itself: known zero creates without warning
   (ordinary clients unchanged); a positive outstanding count or
   explicitly unknown status, without a matching acknowledgement, returns
   the structured ``confirmation_required`` decision — a normal advisory
   outcome with NO Task, no event, no queue entry, no gate — but only
   after the in-transaction current-Task re-check, because the warning
   applies exactly when a NEW Task would be created; a matching
   acknowledgement proceeds to the creation transaction;
6. the final short creation transaction: the account barrier first, the
   route revalidated under the repository row lock again, the
   current-Task re-check, then ``create_task`` with NO source
   requirements baseline — Owner Start (issue #233), not intake, is the
   commitment point that freezes it — and the atomic ``task_created``
   event. A concurrent duplicate converges on the existing database
   partial-unique invariant and is classified from re-read durable state,
   never from the constraint name.

Once that Create-Task decision has been made, Start, FIFO admission and
subsequent execution never consult or act on dependencies: a dependency
change after Create Task is GitHub/Owner responsibility, never grounds to
block, wake, or invalidate a Task.

Eligibility is exactly: the issue exists and is open (with the
dependency status either known-clear or explicitly acknowledged); the
Repository has an explicit currently usable GitHub installation route; no
current non-archived Task exists for the stable Repository + GitHub issue
ID; the owning account is operational. No new Workspace/Project policy is
invented here beyond the existing ownership/route resolvers.
Cancellation/reopen semantics follow the Phase 1 currentness model: a
cancelled archived Task releases the issue; a fresh Task follows a
completed one only when authoritative GitHub state shows the issue open
again.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from psycopg.errors import UniqueViolation

from openorc.adapters.github import (
    GitHubAppClient,
    GitHubAuthenticationRejectedError,
    GitHubAuthorizationRejectedError,
    GitHubOutcomeUncertainError,
    GitHubRateLimitedError,
    GitHubRequestRejectedError,
)
from openorc.domain.events import WorkflowEventActor, WorkflowEventType
from openorc.domain.github_issues import GitHubIssueProjection, GitHubIssueState
from openorc.domain.task_issue_evidence import (
    TaskIssueEvidence,
    TaskIssueEvidenceProvenance,
    TaskIssueEvidenceState,
)
from openorc.domain.tasks import Task, TaskStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence.events import record_workflow_event
from openorc.persistence.ownership import get_repository_for_update, get_workspace
from openorc.persistence.pool import DatabasePool
from openorc.persistence.task_issue_evidence import create_task_issue_evidence
from openorc.persistence.tasks import create_task, find_current_task_for_issue
from openorc.persistence.transactions import transaction
from openorc.services import github_reconciliation
from openorc.services.errors import (
    ConflictError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.event_coordination import WorkflowActorContext
from openorc.services.github_installation_route import (
    resolve_system_repository_installation_route,
)
from openorc.services.github_reconciliation import RepositoryIssueReconciliation
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_repository

__all__ = [
    "DependencyWarningKind",
    "RepositoryTaskIntake",
    "TaskDependencyAcknowledgement",
    "TaskDependencyWarning",
    "TaskIntakeConfirmationRequired",
    "durably_eligible_for_create_task_action",
    "intake_repository_task",
    "intake_repository_task_for_owner",
]

logger = logging.getLogger(__name__)

_SERVICE_TRACER_SCOPE = "openorc.services.task_intake"
_INTAKE_SPAN_NAME = "task_intake.intake_repository_task"
_OWNER_INTAKE_SPAN_NAME = "task_intake.intake_repository_task_for_owner"
_OWNER_INTAKE_PROJECTION_SPAN_NAME = (
    "task_intake.intake_repository_task_for_issue_projection_for_owner"
)

_OPENORC_ACTOR = WorkflowActorContext(WorkflowEventActor.OPENORC, None)


class DependencyWarningKind(StrEnum):
    """The two advisory dependency-warning kinds of the intake consultation.

    ``outstanding`` — GitHub positively reports a positive count of issues
    with an open state that block the addressed issue; the warning carries
    that count. ``unknown`` — the dependency status could not be observed
    (a missing, malformed, partial, or inaccessible summary, including a
    rate-limited or otherwise failed provider read); the warning carries no
    count and never an invented zero.
    """

    OUTSTANDING = "outstanding"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class TaskDependencyWarning:
    """The advisory dependency warning of one intake consultation.

    ``outstanding_count`` is set exactly for the ``outstanding`` kind and
    is the positively validated count of open blockers GitHub reported;
    ``issue_html_url`` is the native link of the authorized issue, carried
    verbatim from the freshly reconciled projection. No provider error
    bodies, secrets, or related-issue details are ever carried.
    """

    kind: DependencyWarningKind
    outstanding_count: int | None
    issue_html_url: str | None


@dataclass(frozen=True, slots=True)
class TaskDependencyAcknowledgement:
    """The typed explicit acknowledgement of one dependency warning.

    ``outstanding`` acknowledges the reported count and must carry that
    exact positive count; ``unknown`` acknowledges the explicitly unknown
    dependency status and must carry no count. The acknowledgement applies
    to this exact authorized issue intake invocation only — it is informed
    acceptance of the reported count/uncertainty, never an approval of a
    maintained set of dependencies, and it can never waive any hard
    prerequisite.
    """

    kind: DependencyWarningKind
    outstanding_count: int | None = None

    def __post_init__(self) -> None:
        if self.kind is DependencyWarningKind.OUTSTANDING:
            if (
                isinstance(self.outstanding_count, bool)
                or not isinstance(self.outstanding_count, int)
                or self.outstanding_count <= 0
            ):
                raise InvalidCommandError(
                    "an outstanding dependency acknowledgement must carry the "
                    "positive outstanding count"
                )
        elif self.outstanding_count is not None:
            raise InvalidCommandError(
                "an unknown dependency acknowledgement must not carry a count"
            )


@dataclass(frozen=True, slots=True)
class RepositoryTaskIntake:
    """The durable outcome of one authoritative Task intake invocation.

    ``task`` is the current Task attempt carrying NO source requirements
    baseline yet — Owner Start freezes it (issue #233); ``created`` is true
    exactly for the invocation whose insert won the current-Task uniqueness
    invariant (a concurrent duplicate intake classifies onto the existing
    current Task with ``created=False`` rather than producing two current
    Tasks).
    """

    task: Task
    created: bool


@dataclass(frozen=True, slots=True)
class TaskIntakeConfirmationRequired:
    """The advisory ``confirmation_required`` decision of one intake.

    A normal, expected decision outcome — never a lifecycle failure and
    never durable state: no Task was created, no event recorded, no queue
    entry, gate, or workflow status exists. The caller may cancel (do
    nothing) or re-invoke the same exactly scoped Create Task command with
    the matching :class:`TaskDependencyAcknowledgement`.
    """

    warning: TaskDependencyWarning


def _validated_acknowledgement(
    value: TaskDependencyAcknowledgement | None,
) -> TaskDependencyAcknowledgement | None:
    """Validate the optional acknowledgement command argument, failing closed."""
    if value is None:
        return None
    if not isinstance(value, TaskDependencyAcknowledgement):
        raise InvalidCommandError("dependencies_acknowledgement must be a typed acknowledgement")
    # __post_init__ enforced the kind/count consistency; this re-touch keeps
    # a programmatically bypassed instance from crossing the boundary.
    TaskDependencyAcknowledgement(kind=value.kind, outstanding_count=value.outstanding_count)
    return value


def _require_uuid_command(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_issue_number_command(value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidCommandError("issue_number must be a positive integer")


def _revalidate_intake_route(
    tx_pool: DatabasePool, *, workspace_id: UUID, repository_id: UUID, read_installation_id: UUID
) -> None:
    """Revalidate the account barrier and the exact installation route under lock.

    The established order is load-bearing: the account-deletion barrier is
    derived from durable Workspace ownership FIRST, then the Repository row
    is re-loaded under lock and the exact route verified, so an observation
    authorized through installation A is never committed — nor reported as
    an advisory warning — after the route moved to B. A moved or unbound
    route is stale and fails the invocation closed regardless of any
    acknowledgement.
    """
    workspace = get_workspace(tx_pool, workspace_id)
    if workspace is None:
        raise NotFoundError("the requested workspace is not available")
    require_account_operational(tx_pool, profile_id=workspace.owner_profile_id)
    reloaded = get_repository_for_update(tx_pool, repository_id)
    if reloaded is None or reloaded.workspace_id != workspace_id:
        raise NotFoundError("the requested repository is not available in this workspace")
    if reloaded.github_installation_id != read_installation_id:
        raise StaleOperationError(
            "the repository's github installation route changed during task intake"
        )


def _consult_issue_dependencies(
    github: GitHubAppClient,
    *,
    reconciliation: RepositoryIssueReconciliation,
    issue_number: int,
) -> int | None:
    """Consult GitHub's native dependencies summary for the exact issue.

    ONE documented GraphQL ``Issue.issueDependenciesSummary`` read, reusing
    the route and fresh repository address B3's reconciliation verified —
    no second lookup, so installation/access authority stays on the hard
    prerequisite path. The answer is positively bound to the stable
    repository and issue identities B3 established: a well-formed answer
    addressing a different subject contradicts the verified identity and is
    a hard conflict, never an acknowledgeable unknown. Only a genuinely
    missing, malformed, partial, or inaccessible summary — including a
    rate-limited or otherwise failed provider read — classifies as UNKNOWN
    (``None``), the acknowledgeable branch. The outstanding scalar count is
    returned; the total relationship count is never conflated with it.
    """
    try:
        observation = github.get_issue_dependencies_summary(
            github_installation_id=reconciliation.external_github_installation_id,
            owner_login=reconciliation.fresh_owner_login,
            repository_name=reconciliation.fresh_repository_name,
            issue_number=issue_number,
        )
    except (
        GitHubAuthorizationRejectedError,
        GitHubRateLimitedError,
        GitHubAuthenticationRejectedError,
        GitHubRequestRejectedError,
        GitHubOutcomeUncertainError,
    ) as error:
        # The dependency-only observation failure: explicitly unknown, the
        # acknowledgeable branch — all independent hard prerequisites were
        # already established. Logged as a safe type classification only.
        logger.warning(
            "task intake dependency consultation did not complete (%s); "
            "the dependency status is explicitly unknown",
            type(error).__name__,
        )
        return None
    if (
        observation.github_repository_id != reconciliation.repository.identity.github_repository_id
        or observation.github_issue_id != reconciliation.issue.identity.github_issue_id
    ):
        raise ConflictError(
            "the GitHub dependencies summary addresses a different stable issue "
            "identity than the freshly reconciled subject"
        )
    return observation.outstanding_blocked_by


def _dependency_warning(
    outstanding: int | None, projection: GitHubIssueProjection
) -> TaskDependencyWarning | None:
    """Map the consultation outcome to the advisory warning, or ``None`` for zero."""
    if outstanding is None:
        return TaskDependencyWarning(
            kind=DependencyWarningKind.UNKNOWN,
            outstanding_count=None,
            issue_html_url=projection.html_url,
        )
    if outstanding > 0:
        return TaskDependencyWarning(
            kind=DependencyWarningKind.OUTSTANDING,
            outstanding_count=outstanding,
            issue_html_url=projection.html_url,
        )
    return None


def _acknowledgement_matches(
    acknowledgement: TaskDependencyAcknowledgement | None,
    warning: TaskDependencyWarning,
) -> bool:
    """Whether the acknowledgement matches the currently required warning."""
    if acknowledgement is None:
        return False
    if acknowledgement.kind is not warning.kind:
        return False
    if warning.kind is DependencyWarningKind.OUTSTANDING:
        return acknowledgement.outstanding_count == warning.outstanding_count
    return True


def intake_repository_task(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    issue_number: int,
    expected_github_issue_id: int | None = None,
    dependencies_acknowledgement: TaskDependencyAcknowledgement | None = None,
) -> RepositoryTaskIntake | TaskIntakeConfirmationRequired:
    """Create a Task only after a fresh authoritative GitHub check.

    The trusted, system-capable intake primitive for the later
    webhook-intake and repeatable-reconciliation layers: durably resolved
    Workspace/Repository identity, no authenticated actor, fail closed
    uniformly. Raises ``NotFoundError`` uniformly for an absent or
    foreign-Workspace repository, an unconfigured route, or a fresh
    authoritative check reporting the issue closed; ``ConflictError`` when
    the addressed number is a pull request, the fresh provider issue does
    not match the caller's expected stable ``github_issue_id`` (issue #610:
    the number alone can never silently rebind a Task or confirmation), the
    dependencies summary addresses a different stable identity, or an
    intake write could not be serialized against current durable state;
    ``StaleOperationError`` when the repository's installation route moved
    during the invocation; ``AuthorizationError``/
    ``ExternalOperationFailedError``/``ExternalOperationUncertainError`` for
    the classified GitHub outcomes of the hard prerequisite reads. A
    positive outstanding dependency count or an explicitly unknown
    dependency status — with no matching acknowledgement — is the structured
    ``TaskIntakeConfirmationRequired`` advisory decision, never an error and
    never durable state.

    The created Task carries NO source requirements baseline: issue
    title/body edits while it remains ``ready_to_plan`` are not source
    drift, and Owner Start freezes the freshly verified fingerprint
    atomically with its successful transition (issue #233).
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    _require_issue_number_command(issue_number)
    acknowledgement = _validated_acknowledgement(dependencies_acknowledgement)
    with application_span(_SERVICE_TRACER_SCOPE, _INTAKE_SPAN_NAME) as span:
        annotate_span(span, operation=_INTAKE_SPAN_NAME, workspace_id=str(workspace_id))
        # (1) The hard prerequisites: one fresh authoritative B3
        # reconciliation — route resolution and installation access
        # validation, stable repository/issue identity, open state, and the
        # requirements fingerprint — with no database transaction open.
        reconciliation = github_reconciliation.reconcile_repository_issue(
            pool,
            github,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=issue_number,
        )
        projection = reconciliation.issue
        if projection.state is not GitHubIssueState.OPEN:
            # The fresh authoritative check: a closed issue is not startable.
            raise NotFoundError("the addressed GitHub issue is not open")
        github_issue_id = projection.identity.github_issue_id
        if expected_github_issue_id is not None:
            if (
                isinstance(expected_github_issue_id, bool)
                or not isinstance(expected_github_issue_id, int)
                or expected_github_issue_id <= 0
            ):
                raise InvalidCommandError("expected_github_issue_id must be a positive integer")
            if github_issue_id != expected_github_issue_id:
                # Issue #610: the fresh provider issue must match BOTH the
                # addressed number and the caller's expected stable identity
                # before admission — the number alone can never silently
                # rebind a Task or a confirmation.
                raise ConflictError(
                    "the addressed github issue number resolves to a different "
                    "stable issue identity"
                )
        # (2) The current-Task pre-check: an existing current Task converges
        # onto the winner before any dependency consultation.
        current = find_current_task_for_issue(
            pool, repository_id=repository_id, github_issue_id=github_issue_id
        )
        if current is not None:
            return RepositoryTaskIntake(task=current, created=False)
        # (3) The minimal authoritative dependency consultation.
        outstanding = _consult_issue_dependencies(
            github, reconciliation=reconciliation, issue_number=issue_number
        )
        # (4) The guard and the advisory decision share ONE short
        # transaction: the account-deletion barrier is the first lock
        # acquisition, the Repository row lock re-proves the exact
        # installation route, and the current-Task recheck plus the
        # warning/acknowledgement decision are evaluated under those same
        # held locks. GitHub I/O stays outside the transaction — the
        # consultation already completed above with none open.
        with composed_transaction(pool) as tx_pool:
            _revalidate_intake_route(
                tx_pool,
                workspace_id=workspace_id,
                repository_id=repository_id,
                read_installation_id=reconciliation.installation_id,
            )
            warning = _dependency_warning(outstanding, projection)
            current = find_current_task_for_issue(
                tx_pool, repository_id=repository_id, github_issue_id=github_issue_id
            )
            if current is not None:
                # The whole advisory decision applies only when a NEW Task
                # would be created: a Task that appeared while the
                # consultation was in flight converges on the winner.
                return RepositoryTaskIntake(task=current, created=False)
            if warning is not None and not _acknowledgement_matches(acknowledgement, warning):
                return TaskIntakeConfirmationRequired(warning=warning)
        # (5) Known zero, or a matching explicit acknowledgement: the same
        # creation transaction, re-proving the route under lock again.
        task, created = _apply_intake_creation(
            pool,
            workspace_id=workspace_id,
            repository_id=repository_id,
            github_issue_id=github_issue_id,
            github_issue_number=projection.issue_number,
            read_installation_id=reconciliation.installation_id,
            observed_projection=projection,
        )
        return RepositoryTaskIntake(task=task, created=created)


def _apply_intake_creation(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    github_issue_id: int,
    github_issue_number: int,
    read_installation_id: UUID,
    observed_projection: GitHubIssueProjection,
) -> tuple[Task, bool]:
    """Re-prove the route under lock and create the Task in one short transaction.

    The established order is load-bearing: the account-deletion barrier is
    the FIRST lock acquisition, then the Repository row lock and the exact
    route verification (a moved or unbound route is a typed stale refusal
    no acknowledgement can bypass), then the current-Task re-check, then
    the race-classified insert — with NO source baseline, because Owner
    Start (not intake) is the commitment point that freezes it (issue
    #233) — the Task-owned current issue evidence created from the same
    fresh authoritative observation in the same transaction (issue #610),
    and the ``task_created`` event. A lost current-Task uniqueness race is
    classified from re-read durable state, never from the constraint name.
    """
    with composed_transaction(pool) as tx_pool:
        _revalidate_intake_route(
            tx_pool,
            workspace_id=workspace_id,
            repository_id=repository_id,
            read_installation_id=read_installation_id,
        )
        current = find_current_task_for_issue(
            tx_pool, repository_id=repository_id, github_issue_id=github_issue_id
        )
        if current is not None:
            # The classified duplicate-intake outcome: converge on the
            # existing current Task rather than producing two.
            return current, False
        try:
            task = create_task(
                tx_pool,
                workspace_id=workspace_id,
                repository_id=repository_id,
                github_issue_id=github_issue_id,
                github_issue_number=github_issue_number,
                status=TaskStatus.READY_TO_PLAN,
            )
        except UniqueViolation:
            # A concurrent intake committed first: the current-Task partial
            # unique index won. Classify from re-read durable state.
            winner = find_current_task_for_issue(
                tx_pool, repository_id=repository_id, github_issue_id=github_issue_id
            )
            if winner is None:  # pragma: no cover - unresolvable concurrent state
                raise ConflictError(
                    "the Task creation could not be serialized against current durable state"
                ) from None
            return winner, False
        # The Task-owned current issue evidence (issue #610): created with
        # the new Task in this same short transaction, from the same fresh
        # authoritative observation that admitted it — the last observed
        # title, native link, state, and computed fingerprint, with truthful
        # `observed` provenance. The Owner-accepted baseline stays NULL
        # until successful Start.
        with transaction(tx_pool) as evidence_conn:
            create_task_issue_evidence(
                evidence_conn,
                evidence=TaskIssueEvidence(
                    task_id=task.id,
                    workspace_id=workspace_id,
                    repository_id=repository_id,
                    github_issue_id=github_issue_id,
                    issue_number=observed_projection.issue_number,
                    title=observed_projection.title,
                    state=TaskIssueEvidenceState(observed_projection.state.value),
                    provenance=TaskIssueEvidenceProvenance.OBSERVED,
                    html_url=observed_projection.html_url,
                    latest_requirements_fingerprint=observed_projection.requirements_fingerprint,
                    observed_at=observed_projection.updated_at,
                    provider_updated_at=observed_projection.provider_updated_at,
                ),
            )
        record_workflow_event(
            tx_pool,
            workspace_id=workspace_id,
            task_id=task.id,
            event_type=WorkflowEventType.TASK_CREATED,
            actor_type=_OPENORC_ACTOR.actor_type,
            actor_id=_OPENORC_ACTOR.actor_id,
        )
        return task, True


def intake_repository_task_for_owner(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    repository_id: UUID,
    issue_number: int,
    expected_github_issue_id: int | None = None,
    dependencies_acknowledgement: TaskDependencyAcknowledgement | None = None,
) -> RepositoryTaskIntake | TaskIntakeConfirmationRequired:
    """Intake a Task under the authenticated Owner authorization boundary."""
    _require_uuid_command(profile_id, "profile_id")
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    _require_issue_number_command(issue_number)
    if expected_github_issue_id is not None and (
        isinstance(expected_github_issue_id, bool)
        or not isinstance(expected_github_issue_id, int)
        or expected_github_issue_id <= 0
    ):
        raise InvalidCommandError("expected_github_issue_id must be a positive integer")
    acknowledgement = _validated_acknowledgement(dependencies_acknowledgement)
    with application_span(_SERVICE_TRACER_SCOPE, _OWNER_INTAKE_SPAN_NAME) as span:
        annotate_span(span, operation=_OWNER_INTAKE_SPAN_NAME, workspace_id=str(workspace_id))
        require_workspace_repository(
            pool, profile_id=profile_id, workspace_id=workspace_id, repository_id=repository_id
        )
        return intake_repository_task(
            pool,
            github,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=issue_number,
            expected_github_issue_id=expected_github_issue_id,
            dependencies_acknowledgement=acknowledgement,
        )


def page_level_create_task_eligibility(
    pool: DatabasePool, *, workspace_id: UUID, repository_id: UUID
) -> bool:
    """Assess the page-level ``create_task`` prerequisites (issue #610).

    The batched, read-side prerequisite half of the offered-action
    composition behind the on-demand issue page: the Repository has an
    explicit currently usable installation route and the owning Workspace's
    account is operational (the account-deletion barrier). Per-issue facts
    (open state, no current Task) are composed separately from the batched
    current-Task join, so the whole page costs exactly one route/workspace
    assessment — never a per-row fan-out. Expected prerequisite refusals are
    ordinary ineligibility; unexpected operational failures still propagate.
    The offered action is never fresh eligibility: the existing intake
    command boundary revalidates everything freshly and authoritatively at
    invocation.
    """
    workspace = get_workspace(pool, workspace_id)
    if workspace is None:
        return False
    try:
        require_account_operational(pool, profile_id=workspace.owner_profile_id)
        resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
    except (ConflictError, NotFoundError):
        return False
    return True


def durably_eligible_for_create_task_action(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    projection: GitHubIssueProjection,
) -> bool:
    """Assess the backend-generated ``create_task`` action eligibility (issue #375).

    The read-side, DB-only eligibility assessment behind the authorized issue
    read surface's ``openorc.actions`` — a best-effort hint composed from the
    existing durable intake prerequisites, never a second policy engine and
    never persisted. The action is offered only when durable facts POSITIVELY
    support it:

    - the issue's durably observed state is open;
    - no current (non-archived) Task exists for the stable issue identity —
      archived-only history permits a fresh attempt;
    - the Repository has an explicit currently usable installation route; and
    - the owning Workspace's account is operational (the account-deletion
      barrier).

    Dependencies are deliberately absent from the predicate (issue #609):
    an outstanding or unknown dependency status is not read-side
    ineligibility — only the actual Create Task command assesses the
    advisory warning. Expected prerequisite refusals — the typed
    account-deletion barrier and the uniform not-found of an
    absent/unusable installation route — are ordinary ineligibility that
    withholds the action without failing the authorized read of retained
    issue facts; unexpected operational failures still propagate.

    The offered action is never fresh eligibility: the existing intake
    command boundary revalidates everything freshly and authoritatively at
    invocation. No automatic intake or Start exists anywhere.
    """
    if projection.state is not GitHubIssueState.OPEN:
        return False
    if (
        find_current_task_for_issue(
            pool, repository_id=repository_id, github_issue_id=projection.identity.github_issue_id
        )
        is not None
    ):
        return False
    workspace = get_workspace(pool, workspace_id)
    if workspace is None:
        return False
    try:
        # Expected prerequisite refusals are ordinary action ineligibility:
        # the account-deletion barrier and the uniform not-found of an
        # absent/unusable installation route withhold the action without
        # failing the authorized read of the retained issue facts. Anything
        # unexpected — a real operational failure — still propagates.
        require_account_operational(pool, profile_id=workspace.owner_profile_id)
        resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
    except (ConflictError, NotFoundError):
        return False
    return True
