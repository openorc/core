"""The scoped on-demand GitHub refresh executor (issues #62, #375).

The executor behind the authorized Workspace/Repository on-demand refresh:
it composes the authoritative reconciliation capabilities (B3/B4/B7,
issues #59/#60/#63), the #375 bounded open-issue listing synchronization,
and the webhook dispatch boundary (#120) so that one authorized refresh
re-reads current authoritative GitHub state for its scope and converges the
mirrored OpenOrc state onto it. The execution is a correctness backstop,
not a second webhook path: every unit re-reads current authoritative GitHub
state and compares it to current durable OpenOrc state, so replayed,
duplicated, and out-of-order executions converge on the newest authority.

One operation — :func:`run_github_reconciliation_sweep` — executes one
durable refresh record, claimed through its CAS at execution start. The
execution:

- claims the record (``accepted → running``) and re-derives its authorized
  scope from durable state — the queued payload carries only the refresh
  identity and is never authorization;
- derives a bounded, current-work work set from durable Postgres only: the
  scope's repositories explicitly routed to an installation, the bounded
  open-issue listing synchronization (one-way, through the existing
  identity-guarded reconciliation primitive), the known-relevant issue set
  (open tracked projections unioned with current-Task issues), the canonical
  branches/PR records of current Tasks, and the delivery routes inside the
  scope whose processing is still unresolved. Historical/closed subjects
  with no current Task never enter the known-relevant set, and nothing is
  ever crawled on GitHub;
- performs no GitHub I/O itself outside the composed units: every unit
  composes an existing focused capability that owns its own short
  transactions around its external reads, so no database transaction ever
  spans a GitHub call;
- isolates unit failures: a known failure, an uncertain outcome, or an
  unexpected error in one repository/issue/Task unit never rolls back or
  blocks the independent units, and the execution is safe to re-run;
- closes issues only through an explicit fresh authoritative read — never
  from absence in an open-issue listing or an incomplete page chain;
- reports normalized durable fact changes to the later workflow layer and
  applies exactly two narrow workflow consequences (issues #227/#229): a
  successfully reconciled merged canonical PR invokes the shared completion
  seam, and a successfully reconciled closed-unmerged canonical PR invokes
  the trusted cancellation entrypoint. Every other Phase 2E consequence is
  still decided elsewhere. Hierarchy changes are recovered for presentation
  only and never become blocking semantics; requirements drift is detected
  against the Task's immutable B4 source baseline without rewriting it;
  access loss is a normalized integration fact without any credential
  fallback;
- aggregates the contract summary counts (actual completed observations and
  durable changes, never queued work) and the bounded sanitized per-unit
  error classifications, and stamps the durable record's truthful terminal
  outcome through its completion CAS.

Delivery recovery re-enters the untouched #120 dispatch boundary per
unresolved delivery within the scope — dispatching only in-scope routes,
stamping each resolved route's per-route completion evidence, and marking
the delivery processed only when every routed route of the whole fan-out is
resolved. Provider delivery identity is never rewritten, and inbox status
is never GitHub truth.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from openorc.adapters.github import GitHubAppClient
from openorc.domain.github_issues import GitHubIssueState
from openorc.domain.github_refreshes import (
    GitHubRefreshStatus,
    GitHubRefreshSummary,
    GitHubRefreshUnitError,
)
from openorc.domain.pull_requests import TaskPullRequestState
from openorc.domain.tasks import Task
from openorc.observability import annotate_span, application_span
from openorc.persistence.github_issues import list_open_repository_github_issues
from openorc.persistence.github_refreshes import (
    claim_github_refresh,
    complete_github_refresh,
)
from openorc.persistence.github_webhook_deliveries import (
    list_github_webhook_deliveries_requiring_recovery,
)
from openorc.persistence.ownership import list_github_routed_repositories
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import get_task_pull_request_for_task
from openorc.persistence.tasks import list_current_repository_tasks
from openorc.services import (
    canonical_branch,
    commit_checks_projection,
    github_issue_relations,
    github_reconciliation,
    github_webhook_dispatch,
    task_cancellation,
    task_merge_lifecycle,
    task_pull_request_reconciliation,
)
from openorc.services.errors import (
    ApplicationError,
    AuthorizationError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.github_webhook_dispatch import (
    GitHubWebhookDispatchResult,
    GitHubWebhookDispatchRouteStatus,
    GitHubWebhookRouteScope,
)
from openorc.services.task_detached_turn_observation import (
    InitializationRecoveryOutcome,
    InitializationRecoveryUnit,
)

if TYPE_CHECKING:
    from openorc.services.task_terminal_finalization import TerminalFinalizationSubmission

__all__ = [
    "GitHubReconciliationSweepFamily",
    "InitializationRecoveryPass",
    "GitHubReconciliationSweepOutcome",
    "GitHubReconciliationSweepResult",
    "GitHubReconciliationSweepUnitStatus",
    "MAX_RECOVERY_DELIVERY_BATCH",
    "MAX_REFRESH_ERROR_FACTS",
    "run_github_reconciliation_sweep",
]

logger = logging.getLogger(__name__)

# Application-service span boundary (issues #108/#109): one span per public
# use-case operation. Only the safe attribute vocabulary is attachable.
_SERVICE_TRACER_SCOPE = "openorc.services.github_reconciliation_recovery"
_SWEEP_SPAN_NAME = "github_reconciliation_recovery.run_github_reconciliation_sweep"

# The delivery-recovery batch cap: one refresh invocation re-dispatches at
# most this many unresolved in-scope deliveries, oldest first. Completed
# deliveries leave the eligible set through the per-route completion evidence
# and the bounded ``processed_at`` marking, so repeated refreshes drain any
# backlog; persistently failing deliveries stay visible in each execution's
# outcomes. A bounded cap keeps one execution's provider work bounded
# regardless of how long an outage lasted.
MAX_RECOVERY_DELIVERY_BATCH = 50

# The bounded per-unit error facts a refresh record carries: sanitized typed
# classifications only (family, safe resource identities, error code), never
# provider payloads, secrets, or other Workspace information.
MAX_REFRESH_ERROR_FACTS = 50


class GitHubReconciliationSweepFamily(StrEnum):
    """The bounded sweep unit families, in one invocation's execution order."""

    REPOSITORY = "repository"
    ISSUE_LISTING = "issue_listing"
    ISSUE = "issue"
    RELATIONS = "relations"
    BRANCH = "branch"
    PULL_REQUEST = "pull_request"
    CHECKS = "checks"
    DELIVERY = "delivery"
    # The bounded stranded-initialization recovery unit (issue #496): the
    # Owner-invoked refresh's independent runtime unit, composed beside the
    # GitHub families and contained so neither side's failure affects the
    # other.
    RUNTIME_INITIALIZATION = "runtime_initialization"


class GitHubReconciliationSweepUnitStatus(StrEnum):
    """The bounded outcome of one sweep unit.

    ``reconciled`` — the composed authoritative capability completed.
    ``declined`` — a typed, expected product outcome with nothing to
    reconcile (a canonical subject that vanished between the work-set read
    and the unit). ``failed_known`` — a typed known failure (including the
    durable route/installation conditions); recoverable and retried by the
    next rotation. ``failed_uncertain`` — an unknown outcome, surfaced
    explicitly and never destructive. ``failed_unexpected`` — an unexpected
    invariant failure, contained with a safe type classification only.
    ``access_lost`` — the normalized integration/authorization condition
    (lost installation/repository access, a missing/deleted canonical
    branch); mirrors stay byte-identical and no credential fallback exists.
    ``recovery_unresolved`` / ``recovery_unavailable`` — the bounded
    stranded-initialization recovery unit's own truthful failure codes
    (issue #496): ambiguous evidence that refuses unsafe settlement, and an
    observation/consultation that could not be established. Both are typed
    known failures of that unit only; the GitHub families' semantics are
    untouched.
    """

    RECONCILED = "reconciled"
    DECLINED = "declined"
    FAILED_KNOWN = "failed_known"
    FAILED_UNCERTAIN = "failed_uncertain"
    FAILED_UNEXPECTED = "failed_unexpected"
    ACCESS_LOST = "access_lost"
    RECOVERY_UNRESOLVED = "recovery_unresolved"
    RECOVERY_UNAVAILABLE = "recovery_unavailable"


@dataclass(frozen=True, slots=True)
class GitHubReconciliationSweepOutcome:
    """One sweep unit's bounded outcome and its normalized fact deltas.

    Only the addressed unit's family fields carry values; every other field
    keeps its default ("nothing observed"). The facts are the durable
    before→current transitions the composed capabilities established, plus
    the pure comparisons the sweep performs for the later workflow layer —
    never workflow decisions.
    """

    family: GitHubReconciliationSweepFamily
    status: GitHubReconciliationSweepUnitStatus
    workspace_id: UUID | None = None
    repository_id: UUID | None = None
    task_id: UUID | None = None
    github_issue_id: int | None = None
    delivery_guid: str | None = None
    # Repository unit facts.
    repository_metadata_changed: bool = False
    # Issue unit facts: the reconciled projection's before→current transition
    # and the pure baseline-drift comparison against the immutable Task
    # source fingerprint (None when no current Task backs the issue).
    issue_created: bool = False
    issue_state_changed: bool = False
    issue_requirements_changed: bool = False
    issue_previous_fingerprint: str | None = None
    issue_current_fingerprint: str | None = None
    # The serialized pre-image observed state: the direction of an open/closed
    # transition (the #375 summary's issues_closed counting).
    issue_previous_state: GitHubIssueState | None = None
    # A durable write whose fingerprint and state did not change persisted
    # presentation-fact changes only (issue #375).
    issue_presentation_changed: bool = False
    task_baseline_drift: bool | None = None
    # Listing unit facts: the bounded open-issue listing observation's
    # completeness and skipped-pseudo-issue counts (issue #375).
    issue_listing_complete: bool | None = None
    issue_listing_pr_entries_skipped: int | None = None
    # Relations unit facts: the dependency (blocking-sequencing) mirror and
    # the presentation-only hierarchy mirror transitions.
    dependency_blocked: bool | None = None
    dependency_mirror_changed: bool = False
    hierarchy_changed: bool = False
    # Branch unit facts: the observed bound-branch head (read model).
    branch_observed: bool = False
    branch_head_sha: str | None = None
    # Pull-request unit facts: the canonical PR's before→current observation
    # and the merged / closed-unmerged lifecycle classification.
    pull_request_updated: bool = False
    pull_request_head_changed: bool = False
    pull_request_base_changed: bool = False
    pull_request_state_changed: bool = False
    pull_request_previous_head_sha: str | None = None
    pull_request_previous_state: TaskPullRequestState | None = None
    pull_request_merged: bool = False
    pull_request_closed_unmerged: bool = False
    # Checks unit facts: the exact-head projection summary (read model; the
    # detailed check/status surfaces are re-projectable on demand).
    checks_projected: bool = False
    checks_head_sha: str | None = None
    checks_combined_status_state: str | None = None
    checks_check_run_count: int | None = None
    # Delivery unit facts: whether the re-dispatched delivery's routed
    # reconciliations all completed (the bounded processed_at marking).
    delivery_processed: bool | None = None


@dataclass(frozen=True, slots=True)
class GitHubReconciliationSweepResult:
    """The typed result of one scoped refresh execution.

    ``refresh_id``/``workspace_id``/``repository_id`` are the claimed
    record's durable scope (``repository_id`` ``None`` for the workspace
    scope). ``outcomes`` is the deterministic, execution-ordered record of
    every serviced unit — including its failures — so partial executions
    stay visible and re-runnable.
    """

    refresh_id: UUID
    workspace_id: UUID
    repository_id: UUID | None
    outcomes: tuple[GitHubReconciliationSweepOutcome, ...]


def _known_failure_outcome(
    family: GitHubReconciliationSweepFamily,
    *,
    workspace_id: UUID | None,
    repository_id: UUID | None,
    task_id: UUID | None,
    github_issue_id: int | None,
    delivery_guid: str | None,
    error: ApplicationError,
) -> GitHubReconciliationSweepOutcome:
    """Classify one unit's typed failure into the bounded sweep status."""
    status = (
        GitHubReconciliationSweepUnitStatus.FAILED_UNCERTAIN
        if isinstance(error, ExternalOperationUncertainError)
        else GitHubReconciliationSweepUnitStatus.FAILED_KNOWN
    )
    logger.info(
        "github reconciliation sweep unit did not complete (%s/%s; workspace %s); "
        "the unit remains recoverable by the next rotation",
        family.value,
        status.value,
        workspace_id,
    )
    return GitHubReconciliationSweepOutcome(
        family=family,
        status=status,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        github_issue_id=github_issue_id,
        delivery_guid=delivery_guid,
    )


def _unexpected_failure_outcome(
    family: GitHubReconciliationSweepFamily,
    *,
    workspace_id: UUID | None,
    repository_id: UUID | None,
    task_id: UUID | None,
    github_issue_id: int | None,
    delivery_guid: str | None,
    error: Exception,
) -> GitHubReconciliationSweepOutcome:
    """Contain one unit's unexpected failure with a safe type classification.

    Arbitrary exception content may carry provider bodies or customer
    content; only the exception type name is ever logged.
    """
    logger.warning(
        "github reconciliation sweep unit failed with an unexpected error of "
        "type %s (%s; workspace %s); the unit remains recoverable",
        type(error).__name__,
        family.value,
        workspace_id,
    )
    return GitHubReconciliationSweepOutcome(
        family=family,
        status=GitHubReconciliationSweepUnitStatus.FAILED_UNEXPECTED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        github_issue_id=github_issue_id,
        delivery_guid=delivery_guid,
    )


def _access_lost_outcome(
    family: GitHubReconciliationSweepFamily,
    *,
    workspace_id: UUID | None,
    repository_id: UUID | None,
    task_id: UUID | None,
    github_issue_id: int | None,
    delivery_guid: str | None,
) -> GitHubReconciliationSweepOutcome:
    """Surface the normalized access-loss condition without any fallback.

    Lost installation/repository access (and a missing/deleted canonical
    branch, the same classified condition) is a durable integration fact the
    later workflow layer owns. The composed capabilities leave their mirrors
    byte-identical; the sweep records the fact and moves on.
    """
    logger.info(
        "github reconciliation sweep unit reported lost GitHub access "
        "(%s; workspace %s); no credential fallback exists",
        family.value,
        workspace_id,
    )
    return GitHubReconciliationSweepOutcome(
        family=family,
        status=GitHubReconciliationSweepUnitStatus.ACCESS_LOST,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        github_issue_id=github_issue_id,
        delivery_guid=delivery_guid,
    )


def _declined_outcome(
    family: GitHubReconciliationSweepFamily,
    *,
    workspace_id: UUID | None,
    repository_id: UUID | None,
    task_id: UUID | None,
    github_issue_id: int | None,
    delivery_guid: str | None,
) -> GitHubReconciliationSweepOutcome:
    """Record a typed nothing-outstanding decline for one unit."""
    return GitHubReconciliationSweepOutcome(
        family=family,
        status=GitHubReconciliationSweepUnitStatus.DECLINED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        github_issue_id=github_issue_id,
        delivery_guid=delivery_guid,
    )


def _sweep_repository_unit(
    pool: DatabasePool, github: GitHubAppClient, *, workspace_id: UUID, repository_id: UUID
) -> GitHubReconciliationSweepOutcome:
    """Reconcile one configured repository's mutable metadata from fresh authority.

    A not-found route/installation condition is a known, recoverable
    configuration fact here — not a decline — so a repository whose durable
    route drifted stays visible and is retried by the next rotation.
    """
    try:
        result = github_reconciliation.reconcile_repository_observation(
            pool, github, workspace_id=workspace_id, repository_id=repository_id
        )
    except NotFoundError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.REPOSITORY,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.REPOSITORY,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=None,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.REPOSITORY,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.REPOSITORY,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    return GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.REPOSITORY,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        repository_metadata_changed=result.metadata_changed,
    )


def _sweep_issue_unit(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    github_issue_id: int,
    issue_number: int,
    current_task: Task | None,
) -> GitHubReconciliationSweepOutcome:
    """Reconcile one work-set issue's projection from fresh authority.

    The composed capability performs the fresh authoritative read and the
    serialized change-only write; the sweep then reports the before→current
    facts and the pure requirements-baseline comparison against the backing
    current Task's immutable source fingerprint. The baseline is never
    rewritten and no Phase 2E consequence is decided here. A not-found
    route/installation condition is a known recoverable failure — the
    repository is otherwise durably configured and the subject itself cannot
    be absent through this primitive.
    """
    try:
        reconciliation = github_reconciliation.reconcile_repository_issue(
            pool,
            github,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=issue_number,
        )
    except NotFoundError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.ISSUE,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.ISSUE,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.ISSUE,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.ISSUE,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    # A never-started Task (issue #233) carries no frozen baseline yet, so
    # there is nothing to drift from: pre-start requirements changes are not
    # drift evidence. A frozen baseline compares exactly as before.
    drift: bool | None = (
        None
        if current_task is None or current_task.source_requirements_fingerprint is None
        else reconciliation.issue.requirements_fingerprint
        != current_task.source_requirements_fingerprint
    )
    return GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.ISSUE,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=github_issue_id,
        issue_created=reconciliation.issue_created,
        issue_state_changed=reconciliation.issue_state_changed,
        issue_requirements_changed=reconciliation.requirements_changed,
        issue_previous_fingerprint=reconciliation.previous_fingerprint,
        issue_current_fingerprint=reconciliation.issue.requirements_fingerprint,
        issue_previous_state=reconciliation.previous_state,
        issue_presentation_changed=reconciliation.issue_presentation_changed,
        task_baseline_drift=drift,
    )


def _sweep_issue_listing_unit(
    pool: DatabasePool, github: GitHubAppClient, *, workspace_id: UUID, repository_id: UUID
) -> tuple[GitHubReconciliationSweepOutcome, list[GitHubReconciliationSweepOutcome]]:
    """Synchronize one repository's bounded open-issue listing (issue #375).

    Returns the listing observation's own outcome plus one ISSUE-family
    outcome per synchronized entry. The listing observation is one-way
    GitHub-authoritative synchronization through the existing primitive's
    guarded internals: discovery is the insertion outcome, closure is never
    inferred from absence, and a bounded (incomplete) listing is a typed
    partial fact — the unit reconciles what it observed and reports the
    incompleteness truthfully.
    """
    try:
        synchronization = github_reconciliation.synchronize_repository_open_issue_listing(
            pool, github, workspace_id=workspace_id, repository_id=repository_id
        )
    except AuthorizationError:
        return (
            _access_lost_outcome(
                GitHubReconciliationSweepFamily.ISSUE_LISTING,
                workspace_id=workspace_id,
                repository_id=repository_id,
                task_id=None,
                github_issue_id=None,
                delivery_guid=None,
            ),
            [],
        )
    except ApplicationError as error:
        return (
            _known_failure_outcome(
                GitHubReconciliationSweepFamily.ISSUE_LISTING,
                workspace_id=workspace_id,
                repository_id=repository_id,
                task_id=None,
                github_issue_id=None,
                delivery_guid=None,
                error=error,
            ),
            [],
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return (
            _unexpected_failure_outcome(
                GitHubReconciliationSweepFamily.ISSUE_LISTING,
                workspace_id=workspace_id,
                repository_id=repository_id,
                task_id=None,
                github_issue_id=None,
                delivery_guid=None,
                error=error,
            ),
            [],
        )
    listing_outcome = GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.ISSUE_LISTING,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        issue_listing_complete=synchronization.listing_complete,
        issue_listing_pr_entries_skipped=synchronization.pull_request_entries_skipped,
    )
    entry_status = {
        github_reconciliation.RepositoryIssueListingEntryOutcome.RECONCILED: (
            GitHubReconciliationSweepUnitStatus.RECONCILED
        ),
        github_reconciliation.RepositoryIssueListingEntryOutcome.DECLINED: (
            GitHubReconciliationSweepUnitStatus.DECLINED
        ),
        github_reconciliation.RepositoryIssueListingEntryOutcome.FAILED_KNOWN: (
            GitHubReconciliationSweepUnitStatus.FAILED_KNOWN
        ),
        github_reconciliation.RepositoryIssueListingEntryOutcome.FAILED_UNCERTAIN: (
            GitHubReconciliationSweepUnitStatus.FAILED_UNCERTAIN
        ),
        github_reconciliation.RepositoryIssueListingEntryOutcome.FAILED_UNEXPECTED: (
            GitHubReconciliationSweepUnitStatus.FAILED_UNEXPECTED
        ),
        github_reconciliation.RepositoryIssueListingEntryOutcome.ACCESS_LOST: (
            GitHubReconciliationSweepUnitStatus.ACCESS_LOST
        ),
    }
    entry_outcomes = [
        GitHubReconciliationSweepOutcome(
            family=GitHubReconciliationSweepFamily.ISSUE,
            status=entry_status[entry.outcome],
            workspace_id=workspace_id,
            repository_id=repository_id,
            github_issue_id=(
                entry.reconciliation.issue.identity.github_issue_id
                if entry.reconciliation is not None
                else None
            ),
            issue_created=(
                entry.reconciliation.issue_created if entry.reconciliation is not None else False
            ),
            issue_state_changed=(
                entry.reconciliation.issue_state_changed
                if entry.reconciliation is not None
                else False
            ),
            issue_requirements_changed=(
                entry.reconciliation.requirements_changed
                if entry.reconciliation is not None
                else False
            ),
            issue_previous_fingerprint=(
                entry.reconciliation.previous_fingerprint
                if entry.reconciliation is not None
                else None
            ),
            issue_current_fingerprint=(
                entry.reconciliation.issue.requirements_fingerprint
                if entry.reconciliation is not None
                else None
            ),
            issue_previous_state=(
                entry.reconciliation.previous_state if entry.reconciliation is not None else None
            ),
            issue_presentation_changed=(
                entry.reconciliation.issue_presentation_changed
                if entry.reconciliation is not None
                else False
            ),
        )
        for entry in synchronization.entries
    ]
    return listing_outcome, entry_outcomes


def _sweep_relations_unit(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    github_issue_id: int,
    issue_number: int,
) -> GitHubReconciliationSweepOutcome:
    """Re-synchronize one work-set issue's dependency and hierarchy mirrors.

    The dependency unit (authoritative input to later sequencing/eligibility
    decisions) runs first; the hierarchy unit (presentation-only, never
    blocking/executability semantics) runs only after a completed dependency
    unit, and its own failure classifies the outcome without discarding the
    already-durable dependency facts. Every composed capability leaves its
    mirror byte-identical on failure.
    """
    outcome = GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.RELATIONS,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=github_issue_id,
    )
    try:
        dependency_result = github_issue_relations.synchronize_repository_issue_dependencies(
            pool,
            github,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=issue_number,
            github_issue_id=github_issue_id,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    outcome = dataclasses.replace(
        outcome,
        dependency_blocked=dependency_result.blocked,
        dependency_mirror_changed=dependency_result.changed,
    )
    try:
        hierarchy_result = github_issue_relations.synchronize_repository_issue_hierarchy(
            pool,
            github,
            workspace_id=workspace_id,
            repository_id=repository_id,
            issue_number=issue_number,
            github_issue_id=github_issue_id,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.RELATIONS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=None,
            github_issue_id=github_issue_id,
            delivery_guid=None,
            error=error,
        )
    return dataclasses.replace(outcome, hierarchy_changed=hierarchy_result.changed)


def _sweep_branch_unit(
    pool: DatabasePool, github: GitHubAppClient, *, workspace_id: UUID, task: Task
) -> GitHubReconciliationSweepOutcome:
    """Observe one current Task's bound canonical branch from fresh authority.

    A not-found outcome (the Task or its bound-branch fact vanished between
    the work-set read and the observation) is a typed decline — nothing
    remains to reconcile. A missing/deleted branch or lost access is the
    normalized access-loss condition, never runtime-local trust.
    """
    try:
        observation = canonical_branch.observe_bound_canonical_task_branch(
            pool, github, workspace_id=workspace_id, task_id=task.id
        )
    except NotFoundError:
        return _declined_outcome(
            GitHubReconciliationSweepFamily.BRANCH,
            workspace_id=workspace_id,
            repository_id=task.repository_id,
            task_id=task.id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.BRANCH,
            workspace_id=workspace_id,
            repository_id=task.repository_id,
            task_id=task.id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.BRANCH,
            workspace_id=workspace_id,
            repository_id=task.repository_id,
            task_id=task.id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.BRANCH,
            workspace_id=workspace_id,
            repository_id=task.repository_id,
            task_id=task.id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    return GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.BRANCH,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=task.repository_id,
        task_id=task.id,
        branch_observed=True,
        branch_head_sha=observation.head_sha,
    )


def _sweep_pull_request_unit(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    task_id: UUID,
) -> GitHubReconciliationSweepOutcome:
    """Reconcile one current Task's canonical pull request from fresh authority.

    The strictly update-only observed-snapshot write yields the serialized
    before→current facts; the sweep additionally classifies the merged and
    closed-unmerged lifecycle observations. No Phase 2E consequence is
    decided inside the unit: the E10a merged-completion consequence
    (issue #227) and the E10c closed-unmerged cancellation consequence
    (issue #229) are applied by the sweep orchestration after a RECONCILED
    outcome. A not-found outcome is a typed decline (the canonical subject
    vanished between the work-set read and the unit).
    """
    try:
        reconciliation = task_pull_request_reconciliation.reconcile_task_pull_request(
            pool, github, workspace_id=workspace_id, task_id=task_id
        )
    except NotFoundError:
        return _declined_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    observed = reconciliation.pull_request
    return GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.PULL_REQUEST,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        pull_request_updated=reconciliation.updated,
        pull_request_head_changed=reconciliation.head_changed,
        pull_request_base_changed=reconciliation.base_changed,
        pull_request_state_changed=reconciliation.state_changed,
        pull_request_previous_head_sha=reconciliation.previous_head_sha,
        pull_request_previous_state=reconciliation.previous_state,
        pull_request_merged=(
            observed.state is TaskPullRequestState.CLOSED and observed.merged_at is not None
        ),
        pull_request_closed_unmerged=(
            observed.state is TaskPullRequestState.CLOSED and observed.merged_at is None
        ),
    )


def _complete_merged_task_consequence(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    task_id: UUID,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> GitHubReconciliationSweepOutcome | None:
    """Apply the narrow E10a completion consequence for one reconciled merged PR.

    The shared completion seam (issue #227) owns the durable completion/audit
    effects and is idempotent under duplicate sweep, webhook, and Owner
    completion races, so a successful application (or an idempotent
    already-completed no-op) adds no extra outcome: the PR unit's own
    RECONCILED merged outcome already records the observation. A failure is
    contained with the sweep's standard classification and reported as its
    own outcome so the consequence gap stays visible and re-runnable.
    """
    try:
        task_merge_lifecycle.complete_confirmed_task_merge(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            terminal_finalization_submission=terminal_finalization_submission,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    return None


def _cancel_closed_unmerged_task_consequence(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    task_id: UUID,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> GitHubReconciliationSweepOutcome | None:
    """Apply the narrow E10c cancellation consequence for one closed-unmerged PR.

    The trusted GitHub-observation cancellation entrypoint (issue #229) owns
    the durable terminal effects and is idempotent under duplicate sweep,
    webhook, and Owner cancellation races, so a successful application (or
    an idempotent already-terminal no-op) adds no extra outcome: the PR
    unit's own RECONCILED closed-unmerged outcome already records the
    observation. A failure is contained with the sweep's standard
    classification and reported as its own outcome so the consequence gap
    stays visible and re-runnable.
    """
    try:
        task_cancellation.cancel_task_for_confirmed_pr_closure(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            terminal_finalization_submission=terminal_finalization_submission,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.PULL_REQUEST,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    return None


def _sweep_checks_unit(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    task_id: UUID,
) -> GitHubReconciliationSweepOutcome:
    """Project one canonical PR's checks/status surfaces for its exact head.

    The projection is the typed read model mirroring the #120 CHECKS
    dispatch; the sweep records the bounded projection summary for the later
    workflow layer (the detailed check/status surfaces are re-projectable on
    demand). A not-found outcome is a typed decline. The sweep invokes this
    unit only after the same Task's PR reconciliation completed: the exact
    head it addresses is established by that reconciliation, never the stale
    durable ``head_sha``.
    """
    try:
        projection = commit_checks_projection.project_commit_checks(
            pool, github, workspace_id=workspace_id, task_id=task_id
        )
    except NotFoundError:
        return _declined_outcome(
            GitHubReconciliationSweepFamily.CHECKS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except AuthorizationError:
        return _access_lost_outcome(
            GitHubReconciliationSweepFamily.CHECKS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
        )
    except ApplicationError as error:
        return _known_failure_outcome(
            GitHubReconciliationSweepFamily.CHECKS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    except Exception as error:  # noqa: BLE001 - contained with safe classification
        return _unexpected_failure_outcome(
            GitHubReconciliationSweepFamily.CHECKS,
            workspace_id=workspace_id,
            repository_id=repository_id,
            task_id=task_id,
            github_issue_id=None,
            delivery_guid=None,
            error=error,
        )
    return GitHubReconciliationSweepOutcome(
        family=GitHubReconciliationSweepFamily.CHECKS,
        status=GitHubReconciliationSweepUnitStatus.RECONCILED,
        workspace_id=workspace_id,
        repository_id=repository_id,
        task_id=task_id,
        checks_projected=True,
        checks_head_sha=projection.head_sha,
        checks_combined_status_state=projection.combined_status_state,
        checks_check_run_count=len(projection.check_runs),
    )


def _delivery_dispatch_status(
    result: GitHubWebhookDispatchResult,
) -> GitHubReconciliationSweepUnitStatus:
    """Map a re-dispatched delivery's bounded outcomes to one sweep status.

    ``processed`` is the known success. Otherwise the applicable in-scope
    route outcomes decide, independently of the whole-delivery ``processed_at``
    instant: every dispatched route reconciled or typedly declined is the
    scoped recovery's success — the delivery's whole-fan-out processed
    marking remains the dispatch boundary's rule, so another Workspace's
    still-outstanding route is not this scope's failure. Uncertainty takes
    precedence over unexpected over known failures so an unknown outcome is
    never reported as a clean known failure. An empty applicable-outcome set
    (an unexpected durable shape, logged by the dispatch boundary)
    conservatively stays a known failure.
    """
    if result.processed:
        return GitHubReconciliationSweepUnitStatus.RECONCILED
    route_statuses = {outcome.status for outcome in result.route_outcomes}
    if not route_statuses:
        return GitHubReconciliationSweepUnitStatus.FAILED_KNOWN
    if GitHubWebhookDispatchRouteStatus.FAILED_UNCERTAIN in route_statuses:
        return GitHubReconciliationSweepUnitStatus.FAILED_UNCERTAIN
    if GitHubWebhookDispatchRouteStatus.FAILED_UNEXPECTED in route_statuses:
        return GitHubReconciliationSweepUnitStatus.FAILED_UNEXPECTED
    if route_statuses <= {
        GitHubWebhookDispatchRouteStatus.RECONCILED,
        GitHubWebhookDispatchRouteStatus.DECLINED,
    }:
        return GitHubReconciliationSweepUnitStatus.RECONCILED
    return GitHubReconciliationSweepUnitStatus.FAILED_KNOWN


def _sweep_delivery_units(
    pool: DatabasePool,
    github: GitHubAppClient,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
    *,
    route_scope: GitHubWebhookRouteScope,
) -> list[GitHubReconciliationSweepOutcome]:
    """Recover recorded deliveries whose downstream dispatch did not complete.

    The work set is selected durably within the addressed scope — only
    deliveries with at least one unresolved route of the scope are listed
    (the scope filter applies before the bounded batch cap), so an unrelated
    Workspace's backlog can never exhaust the batch, starve in-scope
    recovery, or leak its delivery identities into this execution's
    outcomes. Each listed delivery re-enters the untouched #120 dispatch
    boundary: it reloads durable state by the delivery GUID, re-validates
    current routing, re-runs the routed authoritative reconciliation, and
    marks only the bounded ``processed_at`` recovery instant when every
    routed reconciliation of the whole fan-out completed or typedly
    declined. With the ``route_scope``, only the scope's routes are
    dispatched — never an out-of-scope route — and a shared fan-out delivery
    is never marked processed solely because one selected route completed.
    The provider delivery identity is never rewritten, inbox status is never
    GitHub truth, and the oldest-first batch cap keeps the recovery work
    bounded while the backlog drains across repeated refreshes.
    """
    outcomes: list[GitHubReconciliationSweepOutcome] = []
    deliveries = list_github_webhook_deliveries_requiring_recovery(
        pool,
        workspace_id=route_scope.workspace_id,
        repository_id=route_scope.repository_id,
        limit=MAX_RECOVERY_DELIVERY_BATCH,
    )
    for delivery in deliveries:
        try:
            result = github_webhook_dispatch.dispatch_github_webhook_delivery(
                pool,
                github,
                delivery_guid=delivery.delivery_guid,
                terminal_finalization_submission=terminal_finalization_submission,
                route_scope=route_scope,
            )
        except ApplicationError as error:
            outcomes.append(
                _known_failure_outcome(
                    GitHubReconciliationSweepFamily.DELIVERY,
                    workspace_id=None,
                    repository_id=None,
                    task_id=None,
                    github_issue_id=None,
                    delivery_guid=delivery.delivery_guid,
                    error=error,
                )
            )
            continue
        except Exception as error:  # noqa: BLE001 - contained with safe classification
            outcomes.append(
                _unexpected_failure_outcome(
                    GitHubReconciliationSweepFamily.DELIVERY,
                    workspace_id=None,
                    repository_id=None,
                    task_id=None,
                    github_issue_id=None,
                    delivery_guid=delivery.delivery_guid,
                    error=error,
                )
            )
            continue
        outcomes.append(
            GitHubReconciliationSweepOutcome(
                family=GitHubReconciliationSweepFamily.DELIVERY,
                status=_delivery_dispatch_status(result),
                delivery_guid=delivery.delivery_guid,
                delivery_processed=result.processed,
            )
        )
    return outcomes


def _repository_issue_work_set(
    pool: DatabasePool, *, workspace_id: UUID, repository_id: UUID
) -> list[tuple[int, int, Task | None]]:
    """Derive one repository's bounded issue work set from durable current state.

    The set is the union of the open tracked issue projections and the
    issues of the repository's current (non-archived) Tasks — the issues the
    current workflow actually needs reconciled — deduplicated, resolved to
    their durable address numbers (the projection's when tracked, otherwise
    the current Task's), ordered by stable issue identity, and paired with
    the backing current Task (for the immutable-baseline drift comparison).
    Closed historical issues with no current Task never enter the set, so
    sweep cost cannot grow with repository history.
    """
    open_projections = list_open_repository_github_issues(
        pool, workspace_id=workspace_id, repository_id=repository_id
    )
    current_tasks = list_current_repository_tasks(
        pool, workspace_id=workspace_id, repository_id=repository_id
    )
    issue_numbers: dict[int, int] = {}
    current_task_by_issue: dict[int, Task] = {}
    for projection in open_projections:
        issue_numbers.setdefault(projection.identity.github_issue_id, projection.issue_number)
    for task in current_tasks:
        issue_numbers.setdefault(task.github_issue_id, task.github_issue_number)
        current_task_by_issue[task.github_issue_id] = task
    return sorted(
        (
            (
                github_issue_id,
                issue_number,
                current_task_by_issue.get(github_issue_id),
            )
            for github_issue_id, issue_number in issue_numbers.items()
        ),
        key=lambda entry: entry[0],
    )


class InitializationRecoveryPass(Protocol):
    """The bounded stranded-initialization recovery pass seam (issue #496).

    The composition-rooted runtime unit the refresh execution composes beside
    its GitHub families: the executing process resolves its own pass — the
    serving process's observation host in regular execution mode, the remote
    registrar proxy's bounded reconciliation handshake in queue mode. The
    pass re-derives its candidates from durable state inside the authorized
    scope (the queued scope is never authorization) and returns one closed
    outcome per recovered receipt; a failure raises for the caller's own
    containment and never affects the GitHub families.
    """

    def reconcile_stranded_initialization_receipts(
        self,
        *,
        workspace_id: UUID,
        repository_id: UUID | None,
    ) -> tuple[InitializationRecoveryUnit, ...]: ...


# The recovery outcome → sweep unit status mapping: a settled receipt is a
# reconciled durable change; a deferred receipt (a healthy observer's
# in-flight completion owns it) is the typed expected no-op; an unresolved or
# unavailable recovery is that unit's own truthful typed failure.
_INITIALIZATION_RECOVERY_UNIT_STATUSES: Mapping[
    InitializationRecoveryOutcome, GitHubReconciliationSweepUnitStatus
] = MappingProxyType(
    {
        InitializationRecoveryOutcome.SETTLED: (GitHubReconciliationSweepUnitStatus.RECONCILED),
        InitializationRecoveryOutcome.DEFERRED: (GitHubReconciliationSweepUnitStatus.DECLINED),
        InitializationRecoveryOutcome.UNRESOLVED: (
            GitHubReconciliationSweepUnitStatus.RECOVERY_UNRESOLVED
        ),
        InitializationRecoveryOutcome.UNAVAILABLE: (
            GitHubReconciliationSweepUnitStatus.RECOVERY_UNAVAILABLE
        ),
    }
)


def _sweep_initialization_recovery_units(
    initialization_recovery: InitializationRecoveryPass | None,
    *,
    workspace_id: UUID,
    repository_id: UUID | None,
) -> list[GitHubReconciliationSweepOutcome]:
    """Run the bounded stranded-initialization recovery unit, contained.

    The runtime unit is strictly independent of the GitHub families: the
    families have already completed when this unit runs, and every failure
    here — an enumeration failure, a pass transport failure, a missing unit
    outcome — is this unit's own contained typed outcome, never a GitHub
    reconciliation effect and never a raised error past the sweep.
    """
    if initialization_recovery is None:
        return []
    try:
        units = initialization_recovery.reconcile_stranded_initialization_receipts(
            workspace_id=workspace_id,
            repository_id=repository_id,
        )
    except Exception as error:  # noqa: BLE001 - the runtime unit stays contained
        logger.warning(
            "the stranded-initialization recovery pass failed (%s); the github "
            "reconciliation outcome is unaffected",
            type(error).__name__,
        )
        return [
            GitHubReconciliationSweepOutcome(
                family=GitHubReconciliationSweepFamily.RUNTIME_INITIALIZATION,
                status=GitHubReconciliationSweepUnitStatus.RECOVERY_UNAVAILABLE,
                workspace_id=workspace_id,
                repository_id=repository_id,
            )
        ]
    outcomes: list[GitHubReconciliationSweepOutcome] = []
    for unit in units:
        unit_status = _INITIALIZATION_RECOVERY_UNIT_STATUSES.get(unit.outcome)
        if unit_status is None:
            # A closed-vocabulary violation is the defensive unexpected
            # classification, never a guessed success.
            unit_status = GitHubReconciliationSweepUnitStatus.FAILED_UNEXPECTED
        outcomes.append(
            GitHubReconciliationSweepOutcome(
                family=GitHubReconciliationSweepFamily.RUNTIME_INITIALIZATION,
                status=unit_status,
                workspace_id=workspace_id,
                repository_id=repository_id,
                task_id=unit.task_id,
            )
        )
    return outcomes


def _summarize_and_complete(
    pool: DatabasePool,
    *,
    refresh_id: UUID,
    outcomes: list[GitHubReconciliationSweepOutcome],
) -> None:
    """Stamp the durable record's truthful terminal outcome (issue #375).

    The summary counts actual completed observations and durable changes —
    never queued work. ``completed`` requires every unit reconciled or
    typedly declined and every listing complete; ``failed`` means nothing
    reconciled and at least one unit attempted and failed; everything else
    (including any partial listing) is truthfully ``partially_completed``.
    The errors list is the bounded sanitized per-unit classification: a
    family token, a safe code, and the unit's own safe stable identifiers —
    never provider payloads, secrets, or other Workspace information.
    """
    summary = GitHubRefreshSummary(
        repositories_checked=sum(
            1
            for outcome in outcomes
            if outcome.family is GitHubReconciliationSweepFamily.REPOSITORY
            and outcome.status is GitHubReconciliationSweepUnitStatus.RECONCILED
        ),
        issues_discovered=sum(1 for outcome in outcomes if outcome.issue_created),
        issues_updated=sum(
            1
            for outcome in outcomes
            if outcome.family is GitHubReconciliationSweepFamily.ISSUE
            and outcome.status is GitHubReconciliationSweepUnitStatus.RECONCILED
            and not outcome.issue_created
            and (
                outcome.issue_state_changed
                or outcome.issue_requirements_changed
                or outcome.issue_presentation_changed
            )
        ),
        issues_closed=sum(
            1
            for outcome in outcomes
            if outcome.family is GitHubReconciliationSweepFamily.ISSUE
            and outcome.status is GitHubReconciliationSweepUnitStatus.RECONCILED
            and outcome.issue_previous_state is GitHubIssueState.OPEN
            and not outcome.issue_created
            and outcome.issue_state_changed
        ),
        pull_requests_checked=sum(
            1
            for outcome in outcomes
            if outcome.family is GitHubReconciliationSweepFamily.PULL_REQUEST
            and outcome.status is GitHubReconciliationSweepUnitStatus.RECONCILED
        ),
    )
    failure_statuses = {
        GitHubReconciliationSweepUnitStatus.FAILED_KNOWN,
        GitHubReconciliationSweepUnitStatus.FAILED_UNCERTAIN,
        GitHubReconciliationSweepUnitStatus.FAILED_UNEXPECTED,
        GitHubReconciliationSweepUnitStatus.ACCESS_LOST,
        GitHubReconciliationSweepUnitStatus.RECOVERY_UNRESOLVED,
        GitHubReconciliationSweepUnitStatus.RECOVERY_UNAVAILABLE,
    }
    clean_statuses = {
        GitHubReconciliationSweepUnitStatus.RECONCILED,
        GitHubReconciliationSweepUnitStatus.DECLINED,
    }
    errors = tuple(
        GitHubRefreshUnitError(
            family=outcome.family.value,
            code=outcome.status.value,
            workspace_id=outcome.workspace_id,
            repository_id=outcome.repository_id,
            github_issue_id=outcome.github_issue_id,
            delivery_guid=outcome.delivery_guid,
            # The runtime recovery unit's own subject identity (issue #496);
            # the GitHub families' error shapes are byte-identical to their
            # established encoding.
            task_id=(
                outcome.task_id
                if outcome.family is GitHubReconciliationSweepFamily.RUNTIME_INITIALIZATION
                else None
            ),
        )
        for outcome in outcomes
        if outcome.status in failure_statuses
    )[:MAX_REFRESH_ERROR_FACTS]
    attempted = any(
        outcome.status is not GitHubReconciliationSweepUnitStatus.DECLINED for outcome in outcomes
    )
    listings_complete = all(
        outcome.issue_listing_complete is not False
        for outcome in outcomes
        if outcome.family is GitHubReconciliationSweepFamily.ISSUE_LISTING
        and outcome.status is GitHubReconciliationSweepUnitStatus.RECONCILED
    )
    all_clean = all(outcome.status in clean_statuses for outcome in outcomes) and listings_complete
    if all_clean or not attempted:
        terminal = GitHubRefreshStatus.COMPLETED
    elif all(outcome.status in failure_statuses for outcome in outcomes):
        terminal = GitHubRefreshStatus.FAILED
    else:
        terminal = GitHubRefreshStatus.PARTIALLY_COMPLETED
    complete_github_refresh(
        pool,
        refresh_id=refresh_id,
        status=terminal,
        summary=summary,
        errors=errors,
    )


def run_github_reconciliation_sweep(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    refresh_id: UUID,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
    initialization_recovery: InitializationRecoveryPass | None = None,
) -> GitHubReconciliationSweepResult:
    """Execute one durable scoped GitHub refresh (issues #62, #375).

    The queued payload carries only the refresh identity; the execution
    claims the durable record through its CAS and re-derives the authorized
    scope from durable state — the queued scope is never authorization. A
    refused claim (an expired or already-recovered record) is a stale
    operation: the execution never claims expired work and never fabricates
    completion. Within the re-derived scope the families run in order —
    repository metadata, the bounded open-issue listing synchronization plus
    the known-relevant issue/relations units, bound branches and canonical
    PRs with their checks projections, then the bounded scope-filtered
    delivery recovery, and — when the composition supplies it (issue #496) —
    the independent bounded stranded-initialization recovery unit — and the
    record's truthful terminal outcome is stamped through its completion
    CAS. Every unit re-derives its subject from durable Postgres and re-reads
    fresh authoritative state, so any replayed, delayed, or reordered
    execution is harmless and converges on current truth without ever
    promoting webhook or queue state into authority. The runtime unit is
    strictly independent of the GitHub families: neither side's failure
    affects the other.
    """
    if not isinstance(refresh_id, UUID):
        raise InvalidCommandError("refresh_id must be a UUID")
    with application_span(_SERVICE_TRACER_SCOPE, _SWEEP_SPAN_NAME) as span:
        annotate_span(span, operation=_SWEEP_SPAN_NAME)
        record = claim_github_refresh(pool, refresh_id=refresh_id)
        if record is None:
            # The record expired and was recovered to ``unknown``, or moved
            # on: never claimable by this stale job, and never completed by
            # it either.
            raise StaleOperationError(
                "the addressed github refresh is no longer claimable for execution"
            )
        scope_workspace_id = record.workspace_id
        scope_repository_id = record.repository_id
        annotate_span(span, workspace_id=str(scope_workspace_id))
        outcomes: list[GitHubReconciliationSweepOutcome] = []
        # The durable, re-derived scope: only the scope's explicitly routed
        # repositories participate (a repository-scope refresh whose mapping
        # vanished between admission and execution has no units to run).
        repositories = list_github_routed_repositories(pool, workspace_id=scope_workspace_id)
        if scope_repository_id is not None:
            repositories = [
                repository for repository in repositories if repository.id == scope_repository_id
            ]

        # Family 1 — repository metadata.
        for repository in repositories:
            outcomes.append(
                _sweep_repository_unit(
                    pool,
                    github,
                    workspace_id=repository.workspace_id,
                    repository_id=repository.id,
                )
            )

        # Family 2 — the bounded open-issue listing synchronization (one-way,
        # through the existing identity-guarded primitive), then the
        # known-relevant issue + relations units. Closure is established only
        # by the explicit fresh per-issue reads — never by listing absence.
        for repository in repositories:
            listing_outcome, entry_outcomes = _sweep_issue_listing_unit(
                pool,
                github,
                workspace_id=repository.workspace_id,
                repository_id=repository.id,
            )
            outcomes.append(listing_outcome)
            outcomes.extend(entry_outcomes)
            for github_issue_id, issue_number, current_task in _repository_issue_work_set(
                pool, workspace_id=repository.workspace_id, repository_id=repository.id
            ):
                outcomes.append(
                    _sweep_issue_unit(
                        pool,
                        github,
                        workspace_id=repository.workspace_id,
                        repository_id=repository.id,
                        github_issue_id=github_issue_id,
                        issue_number=issue_number,
                        current_task=current_task,
                    )
                )
                outcomes.append(
                    _sweep_relations_unit(
                        pool,
                        github,
                        workspace_id=repository.workspace_id,
                        repository_id=repository.id,
                        github_issue_id=github_issue_id,
                        issue_number=issue_number,
                    )
                )

        # Family 3 — branch / pull-request / checks units over the scope's
        # current Tasks. The checks unit is strictly dependent on its PR
        # unit: only a completed PR reconciliation establishes the current
        # authoritative head in this execution, so a failed, uncertain,
        # unexpected, or declined PR unit is never followed by a checks
        # projection — the durable ``head_sha`` it would address is the last
        # reconciled head, and presenting it as current CI evidence would
        # misrepresent stale state. A re-run re-derives the unit pair from
        # durable state.
        for repository in repositories:
            for task in list_current_repository_tasks(
                pool, workspace_id=repository.workspace_id, repository_id=repository.id
            ):
                if task.canonical_feature_branch is not None:
                    outcomes.append(
                        _sweep_branch_unit(
                            pool,
                            github,
                            workspace_id=repository.workspace_id,
                            task=task,
                        )
                    )
                if get_task_pull_request_for_task(pool, task_id=task.id) is None:
                    continue
                pull_request_outcome = _sweep_pull_request_unit(
                    pool,
                    github,
                    workspace_id=repository.workspace_id,
                    repository_id=repository.id,
                    task_id=task.id,
                )
                outcomes.append(pull_request_outcome)
                if (
                    pull_request_outcome.status
                    is not GitHubReconciliationSweepUnitStatus.RECONCILED
                ):
                    continue
                if pull_request_outcome.pull_request_merged:
                    # The narrow E10a workflow consequence for an observed
                    # merge (issue #227): the reconciliation unit already
                    # persisted the authoritative merged facts update-only;
                    # the shared completion seam owns the durable
                    # completion/audit effects and is idempotent under
                    # duplicate refresh/webhook/Owner completion races. The
                    # checks unit below still projects the merged PR's
                    # checks surface.
                    consequence_failure = _complete_merged_task_consequence(
                        pool,
                        workspace_id=repository.workspace_id,
                        repository_id=repository.id,
                        task_id=task.id,
                        terminal_finalization_submission=terminal_finalization_submission,
                    )
                    if consequence_failure is not None:
                        outcomes.append(consequence_failure)
                if pull_request_outcome.pull_request_closed_unmerged:
                    # The narrow E10c workflow consequence for an observed
                    # closed-unmerged canonical PR (issue #229): the
                    # reconciliation unit already persisted the authoritative
                    # closed-unmerged facts update-only; the trusted
                    # GitHub-observation cancellation entrypoint owns the
                    # durable terminal effects and is idempotent under
                    # duplicate refresh/webhook races.
                    consequence_failure = _cancel_closed_unmerged_task_consequence(
                        pool,
                        workspace_id=repository.workspace_id,
                        repository_id=repository.id,
                        task_id=task.id,
                        terminal_finalization_submission=terminal_finalization_submission,
                    )
                    if consequence_failure is not None:
                        outcomes.append(consequence_failure)
                outcomes.append(
                    _sweep_checks_unit(
                        pool,
                        github,
                        workspace_id=repository.workspace_id,
                        repository_id=repository.id,
                        task_id=task.id,
                    )
                )

        # Family 4 — the bounded, scope-filtered delivery-recovery batch
        # (oldest first): only the scope's routes are dispatched, and a
        # shared fan-out delivery is processed only when its whole fan-out
        # carries completion evidence.
        outcomes.extend(
            _sweep_delivery_units(
                pool,
                github,
                terminal_finalization_submission,
                route_scope=GitHubWebhookRouteScope(
                    workspace_id=scope_workspace_id,
                    repository_id=scope_repository_id,
                ),
            )
        )

        # Family 5 — the bounded stranded-initialization recovery pass
        # (issue #496): the refresh execution's independent runtime unit,
        # composed beside the GitHub families. The unit is strictly
        # contained — a runtime failure is its own typed outcome and never
        # prevents the GitHub reconciliation (which has already run), and a
        # GitHub failure never prevents this unit. The pass re-derives its
        # subjects from durable state inside the re-derived authorized
        # scope; the queued payload carries none of them.
        outcomes.extend(
            _sweep_initialization_recovery_units(
                initialization_recovery,
                workspace_id=scope_workspace_id,
                repository_id=scope_repository_id,
            )
        )

        _summarize_and_complete(pool, refresh_id=refresh_id, outcomes=outcomes)
        return GitHubReconciliationSweepResult(
            refresh_id=refresh_id,
            workspace_id=scope_workspace_id,
            repository_id=scope_repository_id,
            outcomes=tuple(outcomes),
        )
