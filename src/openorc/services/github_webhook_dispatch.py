"""GitHub webhook dispatch services (issue #120).

Dispatch accepted, durably deduplicated GitHub webhook notifications into the
existing authoritative reconciliation capabilities (B3/B4/B7). A webhook
delivery is a notification that triggers authoritative reconciliation —
never GitHub truth and never workflow authority: no webhook payload and no
queue state exists here at all. Dispatch reads only the durable delivery
record and its resolved Workspace routing linkages (recorded by #61 intake),
and every supported path invokes the relevant authoritative GitHub API
capability whose fresh reads — never the payload state — determine what
canonical OpenOrc state becomes.

Three operations:

- :func:`intake_and_dispatch_github_webhook` — the facade the thin FastAPI
  route calls. It composes the untouched #61 intake boundary with submission,
  so the transport owns no duplicate/relevance/processing semantics and no
  enqueue decision.
- :func:`submit_github_webhook_dispatch` — the enqueue boundary. Reloads the
  durable delivery by its provider delivery GUID, reads the persisted routes,
  marks the bounded ``processed_at`` recovery instant for terminal deliveries
  (nothing outstanding), and otherwise hands the delivery GUID — the only
  safe payload member — to the injected queue seam. Queue submission outcomes
  are explicit: known failure and uncertain outcome are distinct, and an
  uncertain outcome never causes a blind duplicate enqueue or any
  reconciliation here; unresolved processing remains recoverable by #62's
  independent reconciliation path.
- :func:`dispatch_github_webhook_delivery` — the worker-invoked
  reconciliation boundary. Reloads durable state by the delivery GUID, reads
  the persisted routes, fans out deterministically over them, and marks the
  delivery processed only when every routed reconciliation completed or
  typedly declined with nothing outstanding. Duplicate, replayed, delayed,
  and out-of-order notifications converge because every reconciliation
  re-reads current authoritative GitHub state.

Ordinary repository-scoped PR reconciliation (issue #606) addresses only the
canonical records of current (non-archived) Tasks: the push/check/status
work sets are the current-only selections and the exact-PR-number subject is
the current-only lookup, with currentness re-proven immediately before every
capability invocation so a Task that archives after selection is a
successful skip. Capability failures keep their existing route
classification. Issue #608: the typed archival refusal a capability raises
when its subject archives mid-call is handled at the same per-subject
boundary as the successful skip — never as a route failure — and no
post-archival PR-close obligation exists: an archived attempt's canonical PR
is retained history this dispatch path never touches.

No database transaction ever spans queue or GitHub I/O: the durable reads and
the processed-marking are short transactions, the enqueue is a queue call
with none open, and the invoked reconciliation services own their own short
transactions around their external reads.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

from openorc.adapters.github import GitHubAppClient
from openorc.config import Settings
from openorc.domain.github_webhooks import (
    GitHubWebhookDelivery,
    GitHubWebhookDeliveryClassification,
    GitHubWebhookResolvedRoute,
    GitHubWebhookRoutingResolution,
    GitHubWebhookRoutingTarget,
)
from openorc.domain.pull_requests import TaskPullRequestState
from openorc.observability import annotate_span, application_span
from openorc.persistence.github_issues import list_repository_github_issues
from openorc.persistence.github_webhook_deliveries import (
    count_unresolved_github_webhook_delivery_routes,
    get_github_webhook_delivery,
    list_github_webhook_delivery_routes,
    mark_github_webhook_delivery_processed,
    mark_github_webhook_delivery_route_resolved,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import (
    find_current_task_pull_request_by_number,
    list_current_task_pull_requests_for_repository,
)
from openorc.persistence.tasks import is_current_task
from openorc.services import (
    commit_checks_projection,
    github_issue_relations,
    github_reconciliation,
    task_cancellation,
    task_merge_lifecycle,
    task_pull_request_reconciliation,
)
from openorc.services.errors import (
    ApplicationError,
    ArchivedSubjectError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
)
from openorc.services.github_webhook_intake import GitHubWebhookIntake, intake_github_webhook

if TYPE_CHECKING:
    from openorc.services.task_terminal_finalization import TerminalFinalizationSubmission

__all__ = [
    "EnqueueOutcome",
    "GitHubWebhookDispatchResult",
    "GitHubWebhookDispatchRouteOutcome",
    "GitHubWebhookDispatchRouteStatus",
    "GitHubWebhookDispatchSubmissionResult",
    "GitHubWebhookIntakeAndDispatch",
    "GitHubWebhookRouteScope",
    "WebhookDispatchSubmission",
    "dispatch_github_webhook_delivery",
    "intake_and_dispatch_github_webhook",
    "submit_github_webhook_dispatch",
]


@dataclass(frozen=True, slots=True)
class GitHubWebhookRouteScope:
    """The scoped on-demand refresh's delivery-recovery containment (#375).

    Only routes matching the addressed scope are dispatched: every route of
    the addressed Workspace (``repository_id`` ``None`` — the workspace
    scope) or the one addressed Workspace Repository. The delivery-level
    processed rule still requires every routed route's completion evidence,
    so an out-of-scope route is never dispatched and a shared fan-out
    delivery is never marked processed solely because one selected route
    completed.
    """

    workspace_id: UUID
    repository_id: UUID | None = None


logger = logging.getLogger(__name__)

# Application-service span boundaries (issues #108/#109): one span per public
# use-case operation. Only the safe attribute vocabulary is attachable.
_SERVICE_TRACER_SCOPE = "openorc.services.github_webhook_dispatch"
_SUBMIT_SPAN_NAME = "github_webhook_dispatch.submit_github_webhook_dispatch"
_DISPATCH_SPAN_NAME = "github_webhook_dispatch.dispatch_github_webhook_delivery"
_FACADE_SPAN_NAME = "github_webhook_dispatch.intake_and_dispatch_github_webhook"


class EnqueueOutcome(StrEnum):
    """The explicit submission outcome for one accepted delivery.

    ``enqueued`` — the transport accepted the invocation for delivery.
    ``known_failed`` — a definitive submission refusal, classified for safe
    recovery. ``uncertain`` — the submission outcome is unknown (a timeout
    after sending is indistinguishable from a connect failure): never
    re-submitted blindly and never reconciled here; recovery (#62)
    re-derives from durable state.
    """

    ENQUEUED = "enqueued"
    KNOWN_FAILED = "known_failed"
    UNCERTAIN = "uncertain"


class GitHubWebhookDispatchRouteStatus(StrEnum):
    """The bounded outcome of one routed reconciliation invocation.

    ``reconciled`` — the authoritative capability completed. ``declined`` — a
    typed, expected product outcome with nothing to reconcile (a closed or
    blocked issue, an absent current canonical subject — an external PR or
    the record of an archived attempt, issue #606): the route is terminal.
    ``failed_known`` — a known provider/authorization conflict; the route
    stays recoverable. ``failed_uncertain`` — an unknown outcome, never
    replayed blindly. ``failed_unexpected`` — an unexpected invariant
    failure, logged only as a safe type classification.
    """

    RECONCILED = "reconciled"
    DECLINED = "declined"
    FAILED_KNOWN = "failed_known"
    FAILED_UNCERTAIN = "failed_uncertain"
    FAILED_UNEXPECTED = "failed_unexpected"


class WebhookDispatchSubmission(Protocol):
    """The submission seam dispatch submission hands delivery identities to.

    Implemented by the F1-backed submission bridge in
    :mod:`openorc.workers.github_operations` (issue #255); tests inject
    recording fakes. The seam owns the transport mechanics and classifies
    the submission outcome; the service owns the decision and its durable
    marking.
    """

    def enqueue(self, delivery_guid: str) -> EnqueueOutcome: ...


@dataclass(frozen=True, slots=True)
class GitHubWebhookDispatchRouteOutcome:
    """The bounded outcome of one routed reconciliation invocation."""

    workspace_id: UUID
    repository_id: UUID
    status: GitHubWebhookDispatchRouteStatus


@dataclass(frozen=True, slots=True)
class GitHubWebhookDispatchResult:
    """The typed result of one worker-invoked dispatch invocation.

    ``processed`` is true only when every routed reconciliation reconciled or
    typedly declined — the condition under which the bounded
    ``processed_at`` recovery instant is durably written.
    """

    delivery: GitHubWebhookDelivery | None
    processed: bool
    route_outcomes: tuple[GitHubWebhookDispatchRouteOutcome, ...]


@dataclass(frozen=True, slots=True)
class GitHubWebhookDispatchSubmissionResult:
    """The typed result of one dispatch submission invocation.

    ``enqueued`` is true exactly for the accepted-for-delivery outcome;
    ``enqueue_outcome`` carries the bounded known-refusal/uncertain
    classification otherwise (``None`` when nothing was submitted or the
    delivery identity was unknown).
    """

    delivery: GitHubWebhookDelivery | None
    enqueued: bool
    enqueue_outcome: EnqueueOutcome | None


@dataclass(frozen=True, slots=True)
class GitHubWebhookIntakeAndDispatch:
    """The composed intake + dispatch-submission outcome the thin route maps.

    The FastAPI router translates only this result's transport-relevant typed
    errors; every duplicate/relevance/processing decision happened here.
    """

    intake: GitHubWebhookIntake
    submission: GitHubWebhookDispatchSubmissionResult | None = None


def submit_github_webhook_dispatch(
    pool: DatabasePool,
    submission: WebhookDispatchSubmission,
    *,
    delivery_guid: str,
) -> GitHubWebhookDispatchSubmissionResult:
    """Submit one accepted delivery's dispatch, deciding only from durable state.

    Reloads the durable delivery record by the provider delivery GUID and its
    persisted routes — never the intake return object, never any payload
    content. Ignored/unusable deliveries require no submission and no
    recovery metadata; relevant deliveries whose routing resolved nothing
    are terminal and gain their bounded ``processed_at`` recovery instant;
    resolved deliveries are submitted outside any database transaction,
    with the delivery GUID as the only payload member. Known submission
    refusal and uncertain submission outcome are distinct typed results —
    an uncertain outcome is never re-submitted blindly and never
    reconciled here, and unresolved processing stays recoverable by #62's
    independent path.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _SUBMIT_SPAN_NAME) as span:
        annotate_span(span, operation=_SUBMIT_SPAN_NAME)
        delivery = get_github_webhook_delivery(pool, delivery_guid=delivery_guid)
        if delivery is None:
            # An unknown delivery identity is a bounded safe observation
            # (nothing durable to dispatch); no recovery metadata is written.
            return GitHubWebhookDispatchSubmissionResult(
                delivery=None, enqueued=False, enqueue_outcome=None
            )
        if delivery.classification is not GitHubWebhookDeliveryClassification.RELEVANT:
            # Ignored/unusable deliveries were terminal at intake: they
            # require neither submission nor recovery metadata.
            return GitHubWebhookDispatchSubmissionResult(
                delivery=delivery, enqueued=False, enqueue_outcome=None
            )
        if delivery.routing_resolution is not GitHubWebhookRoutingResolution.RESOLVED:
            # Relevant but unmapped/unconfigured/mismatched routing: no
            # Workspace route binds this delivery — terminal. The bounded
            # recovery instant records that nothing is outstanding.
            mark_github_webhook_delivery_processed(pool, delivery_id=delivery.id)
            return GitHubWebhookDispatchSubmissionResult(
                delivery=delivery, enqueued=False, enqueue_outcome=None
            )
        routes = list_github_webhook_delivery_routes(pool, delivery_id=delivery.id)
        if not routes:
            # A resolved delivery always carries persisted routes (the intake
            # invariant); an empty set is an unexpected durable-state
            # condition: no submission, the delivery stays recoverable.
            logger.warning(
                "github webhook dispatch submission found no persisted routes "
                "for a resolved delivery; the delivery remains recoverable"
            )
            return GitHubWebhookDispatchSubmissionResult(
                delivery=delivery, enqueued=False, enqueue_outcome=None
            )
        outcome = submission.enqueue(delivery_guid)
        if outcome is EnqueueOutcome.KNOWN_FAILED:
            logger.warning(
                "github webhook dispatch submission failed as a known "
                "refusal; the delivery remains recoverable"
            )
        elif outcome is EnqueueOutcome.UNCERTAIN:
            # Uncertain submission outcome: no blind re-submission, no
            # reconciliation at submission — recovery re-derives.
            logger.warning(
                "github webhook dispatch submission outcome is unknown; "
                "the delivery remains recoverable"
            )
        return GitHubWebhookDispatchSubmissionResult(
            delivery=delivery,
            enqueued=outcome is EnqueueOutcome.ENQUEUED,
            enqueue_outcome=None if outcome is EnqueueOutcome.ENQUEUED else outcome,
        )


def dispatch_github_webhook_delivery(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    delivery_guid: str,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
    route_scope: GitHubWebhookRouteScope | None = None,
) -> GitHubWebhookDispatchResult:
    """Dispatch one accepted delivery into authoritative reconciliation (#120).

    The worker-invoked boundary: reloads durable state by the provider
    delivery GUID, reads the persisted Workspace routing linkages, and fans
    out deterministically over them. Every routed invocation calls the
    target's authoritative B3/B4/B7 capability — whose fresh GitHub reads,
    never any payload state, determine canonical effects. The delivery is
    marked processed only when every route reconciled or typedly declined;
    known failures, uncertain outcomes, and unexpected conditions leave it
    recoverable for #62. Duplicate, replayed, delayed, and out-of-order jobs
    converge because every reconciliation re-reads current authoritative
    GitHub state.

    The optional ``route_scope`` (issue #375) is the scoped on-demand
    refresh's recovery containment: only routes matching the addressed
    scope are dispatched — never an out-of-scope route — and each dispatched
    route's resolution stamps its own per-route completion evidence. The
    delivery-level ``processed_at`` is marked only when EVERY routed route
    of the delivery carries completion evidence, so a shared fan-out
    delivery is processed exactly once its last outstanding route resolves,
    across invocations, and never solely because one selected route
    completed. Without a scope the boundary dispatches every route exactly
    as before.
    """
    with application_span(_SERVICE_TRACER_SCOPE, _DISPATCH_SPAN_NAME) as span:
        annotate_span(span, operation=_DISPATCH_SPAN_NAME)
        delivery = get_github_webhook_delivery(pool, delivery_guid=delivery_guid)
        if delivery is None:
            return GitHubWebhookDispatchResult(delivery=None, processed=False, route_outcomes=())
        if (
            delivery.classification is not GitHubWebhookDeliveryClassification.RELEVANT
            or delivery.routing_target is None
            or delivery.routing_resolution is not GitHubWebhookRoutingResolution.RESOLVED
        ):
            return _unexpected_delivery_shape(delivery)
        annotate_span(
            span,
            github_installation_id=(
                str(delivery.github_installation_id)
                if delivery.github_installation_id is not None
                else None
            ),
            github_repository=(
                str(delivery.github_repository_id)
                if delivery.github_repository_id is not None
                else None
            ),
            github_issue_number=delivery.github_issue_number,
            github_pull_request_number=delivery.github_pull_request_number,
        )
        routes = list_github_webhook_delivery_routes(pool, delivery_id=delivery.id)
        if not routes:
            return _unexpected_delivery_shape(delivery)
        selected_routes = [
            persisted_route
            for persisted_route in routes
            if route_scope is None
            or (
                persisted_route.workspace_id == route_scope.workspace_id
                and (
                    route_scope.repository_id is None
                    or persisted_route.repository_id == route_scope.repository_id
                )
            )
        ]
        route_outcomes = tuple(
            GitHubWebhookDispatchRouteOutcome(
                workspace_id=persisted_route.workspace_id,
                repository_id=persisted_route.repository_id,
                status=_dispatch_route(
                    pool,
                    github,
                    delivery=delivery,
                    route=GitHubWebhookResolvedRoute(
                        workspace_id=persisted_route.workspace_id,
                        repository_id=persisted_route.repository_id,
                    ),
                    terminal_finalization_submission=terminal_finalization_submission,
                ),
            )
            for persisted_route in selected_routes
        )
        # The per-route completion evidence (issue #375): a dispatched route
        # that completed or typedly decline leaves nothing outstanding for
        # itself. The unscoped path stamps every route exactly as its
        # all-routes rule requires; the scoped path stamps only its own.
        for persisted_route, outcome in zip(selected_routes, route_outcomes, strict=True):
            if outcome.status in (
                GitHubWebhookDispatchRouteStatus.RECONCILED,
                GitHubWebhookDispatchRouteStatus.DECLINED,
            ):
                mark_github_webhook_delivery_route_resolved(pool, route_id=persisted_route.id)
        # The delivery leaves the recovery set only when nothing remains
        # outstanding across its whole routed fan-out — never solely because
        # one selected route completed.
        unresolved = count_unresolved_github_webhook_delivery_routes(pool, delivery_id=delivery.id)
        processed = unresolved == 0
        if processed:
            mark_github_webhook_delivery_processed(pool, delivery_id=delivery.id)
        return GitHubWebhookDispatchResult(
            delivery=delivery, processed=processed, route_outcomes=route_outcomes
        )


def _unexpected_delivery_shape(
    delivery: GitHubWebhookDelivery,
) -> GitHubWebhookDispatchResult:
    """Classify an unexpected durable delivery shape (bounded, safe, recoverable).

    Submission never enqueues a non-relevant or unresolved delivery, so one
    reaching dispatch is an invariant condition: no reconciliation runs, and
    only the safe bounded classification is logged.
    """
    logger.warning(
        "github webhook dispatch observed an unexpected delivery shape "
        "(classification %s, resolution %s); the delivery remains recoverable",
        delivery.classification.value,
        delivery.routing_resolution.value if delivery.routing_resolution is not None else "none",
    )
    return GitHubWebhookDispatchResult(delivery=delivery, processed=False, route_outcomes=())


def _classify_route_failure(
    route: GitHubWebhookResolvedRoute, error: ApplicationError
) -> GitHubWebhookDispatchRouteStatus:
    """Map a typed application failure to the bounded route status, safely.

    Known failures (including authorization absence, which is the normalized
    integration condition — the invoked capabilities leave their mirrors
    byte-identical on it) and stale operations stay recoverable; uncertain
    outcomes stay explicitly uncertain and are never replayed blindly.
    """
    status = (
        GitHubWebhookDispatchRouteStatus.FAILED_UNCERTAIN
        if isinstance(error, ExternalOperationUncertainError)
        else GitHubWebhookDispatchRouteStatus.FAILED_KNOWN
    )
    logger.info(
        "github webhook dispatch route reconciliation did not complete (%s; "
        "workspace %s, repository %s); the delivery remains recoverable",
        status.value,
        route.workspace_id,
        route.repository_id,
    )
    return status


def _log_unexpected_route(
    route: GitHubWebhookResolvedRoute, error: Exception
) -> GitHubWebhookDispatchRouteStatus:
    """Contain an unexpected route failure with a safe type classification only.

    Arbitrary exception content may carry payload fragments or provider error
    bodies; only the exception type name is ever logged.
    """
    logger.warning(
        "github webhook dispatch route failed with an unexpected error of type %s "
        "(workspace %s, repository %s); the delivery remains recoverable",
        type(error).__name__,
        route.workspace_id,
        route.repository_id,
    )
    return GitHubWebhookDispatchRouteStatus.FAILED_UNEXPECTED


def _dispatch_route(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    delivery: GitHubWebhookDelivery,
    route: GitHubWebhookResolvedRoute,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> GitHubWebhookDispatchRouteStatus:
    """Invoke the one authoritative capability the routing target names.

    The routing decision reads only the normalized semantic target recorded
    at intake — provider event names/actions never reach this layer.
    """
    target = delivery.routing_target
    if target is GitHubWebhookRoutingTarget.ISSUE_STATE:
        return _dispatch_issue_state(pool, github, delivery=delivery, route=route)
    if target is GitHubWebhookRoutingTarget.ISSUE_RELATIONS:
        return _dispatch_issue_relations(pool, github, route=route)
    if target is GitHubWebhookRoutingTarget.REPOSITORY_METADATA:
        return _dispatch_repository_metadata(pool, github, route=route)
    if target in (
        GitHubWebhookRoutingTarget.TASK_BRANCH_OR_PULL_REQUEST,
        GitHubWebhookRoutingTarget.PULL_REQUEST_STATE,
    ):
        return _dispatch_pull_request(
            pool,
            github,
            delivery=delivery,
            route=route,
            terminal_finalization_submission=terminal_finalization_submission,
        )
    if target is GitHubWebhookRoutingTarget.CHECKS:
        return _dispatch_checks(pool, github, route=route)
    logger.warning(
        "github webhook dispatch observed an unknown routing target "
        "(workspace %s, repository %s); the delivery remains recoverable",
        route.workspace_id,
        route.repository_id,
    )
    return GitHubWebhookDispatchRouteStatus.FAILED_UNEXPECTED


def _dispatch_issue_state(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    delivery: GitHubWebhookDelivery,
    route: GitHubWebhookResolvedRoute,
) -> GitHubWebhookDispatchRouteStatus:
    """Route an issue notification into scoped issue reconciliation only.

    Issue discovery is a UI/read-model concern (issue #233): the notification
    refreshes the authoritative B3 issue projection and the relevant B4
    relationship mirrors — the same scoped composition the intake and sweep
    layers reuse — and NEVER creates a Task, records a ``task_created``
    event, or issues any Owner/task command. Every issue state (open or
    closed) reconciles; duplicate, replayed, delayed, and out-of-order
    notifications converge because the reconciliation re-reads current
    authoritative GitHub state. An absent Workspace subject is a typed
    expected decline; generic reconciliation conflicts (stable identity or
    issue-number mismatch, a PR-shaped number, an unserializable write) are
    known failures that stay recoverable; Task workflow consequences belong
    to Phase 2E.
    """
    if delivery.github_issue_number is None:
        logger.warning(
            "github webhook dispatch observed an issue-state delivery without "
            "an issue identity (workspace %s, repository %s); the delivery "
            "remains recoverable",
            route.workspace_id,
            route.repository_id,
        )
        return GitHubWebhookDispatchRouteStatus.FAILED_UNEXPECTED
    try:
        reconciliation = github_reconciliation.reconcile_repository_issue(
            pool,
            github,
            workspace_id=route.workspace_id,
            repository_id=route.repository_id,
            issue_number=delivery.github_issue_number,
        )
        github_issue_id = reconciliation.issue.identity.github_issue_id
        github_issue_relations.synchronize_repository_issue_dependencies(
            pool,
            github,
            workspace_id=route.workspace_id,
            repository_id=route.repository_id,
            issue_number=delivery.github_issue_number,
            github_issue_id=github_issue_id,
        )
    except NotFoundError:
        # Typed expected product outcome: an absent Workspace subject (an
        # absent or foreign-Workspace repository, an unconfigured/foreign
        # route, or a missing/foreign installation). Nothing remains
        # outstanding. Reconciliation conflicts do NOT decline here: they
        # stay known failures below and remain recoverable.
        return GitHubWebhookDispatchRouteStatus.DECLINED
    except ApplicationError as error:
        return _classify_route_failure(route, error)
    except Exception as error:
        return _log_unexpected_route(route, error)
    # The hierarchy mirror is presentation-only (issue #60): its failure is
    # logged as degraded relationship projection and deliberately swallowed —
    # it must never fail a delivery whose authoritative reconciliation and
    # dependency sync completed (the same non-gating treatment the intake
    # composition gives its post-creation hierarchy sync).
    try:
        github_issue_relations.synchronize_repository_issue_hierarchy(
            pool,
            github,
            workspace_id=route.workspace_id,
            repository_id=route.repository_id,
            issue_number=delivery.github_issue_number,
            github_issue_id=github_issue_id,
        )
    except ApplicationError as error:
        logger.warning(
            "github webhook dispatch issue-state hierarchy sync failed "
            "(non-gating; mirror preserved): %s",
            type(error).__name__,
        )
    except Exception as error:
        return _log_unexpected_route(route, error)
    return GitHubWebhookDispatchRouteStatus.RECONCILED


def _dispatch_issue_relations(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    route: GitHubWebhookResolvedRoute,
) -> GitHubWebhookDispatchRouteStatus:
    """Route a relation notification into authoritative B4 re-synchronization.

    ``sub_issues``/``issue_dependencies`` notifications carry no issue
    identity (their related issues may live in other repositories): the route
    re-synchronizes every tracked issue's authoritative relation state from
    its durable stable identity — fresh GitHub reads only, untracked issues
    have no subject, and a failure in any unit fails the route closed while
    leaving the prior mirror byte-identical.
    """
    try:
        projections = list_repository_github_issues(
            pool, workspace_id=route.workspace_id, repository_id=route.repository_id
        )
        for projection in projections:
            github_issue_relations.synchronize_repository_issue_dependencies(
                pool,
                github,
                workspace_id=route.workspace_id,
                repository_id=route.repository_id,
                issue_number=projection.issue_number,
                github_issue_id=projection.identity.github_issue_id,
            )
            github_issue_relations.synchronize_repository_issue_hierarchy(
                pool,
                github,
                workspace_id=route.workspace_id,
                repository_id=route.repository_id,
                issue_number=projection.issue_number,
                github_issue_id=projection.identity.github_issue_id,
            )
    except ApplicationError as error:
        return _classify_route_failure(route, error)
    except Exception as error:
        return _log_unexpected_route(route, error)
    return GitHubWebhookDispatchRouteStatus.RECONCILED


def _dispatch_repository_metadata(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    route: GitHubWebhookResolvedRoute,
) -> GitHubWebhookDispatchRouteStatus:
    """Route a repository/access notification into authoritative re-observation."""
    try:
        github_reconciliation.reconcile_repository_observation(
            pool,
            github,
            workspace_id=route.workspace_id,
            repository_id=route.repository_id,
        )
    except ApplicationError as error:
        return _classify_route_failure(route, error)
    except Exception as error:
        return _log_unexpected_route(route, error)
    return GitHubWebhookDispatchRouteStatus.RECONCILED


def _dispatch_pull_request(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    delivery: GitHubWebhookDelivery,
    route: GitHubWebhookResolvedRoute,
    terminal_finalization_submission: TerminalFinalizationSubmission | None = None,
) -> GitHubWebhookDispatchRouteStatus:
    """Route a PR identity/head or PR-state notification into B7 reconciliation.

    The canonical record is addressed by the delivery's repository-local PR
    number; reconciliation binds to the record's stable ``github_pr_id`` and
    fails closed when the number reports a different stable identity. The
    subject selection is current-only (issue #606): the by-number lookup and
    the push fan-out enumeration cover only canonical records whose owning
    Task is still current (``archived_at is null``), so an external/unrelated
    PR and an archived attempt's PR are the typed expected decline — no
    GitHub read is made and no workflow authority is re-established for an
    archived attempt. Push notifications carry no PR identity and reconcile
    the repository's current work set, independent of the archived-attempt
    count.

    Issue #606: currentness is re-proven with the focused scoped read
    immediately before every capability invocation, so a Task that archives
    after selection is a successful skip — its remaining capability calls are
    not started, the fan-out continues with the remaining current subjects,
    and the route completes. Issue #608 extends the same boundary inside a
    capability call: a subject whose Task archives while the capability's own
    provider reads are in flight raises the typed archival refusal, which is
    handled at this per-subject boundary as the same successful skip (the
    exact-number shape keeps its existing typed decline) — never through the
    route-wide handler, so the delivery is never marked failed and the
    remaining current subjects still process. Capability exceptions keep the
    existing classification: a ``NotFoundError`` (for example an unconfigured
    installation route with a still-current subject) is never proof of
    archival and keeps the existing route outcome; only the positively typed
    archival refusal is a confirmed archival.

    After a successful reconciliation of a merged canonical PR, the narrow
    E10a completion consequence (issue #227) applies the durable
    completion/audit effects through the shared seam; after a successful
    reconciliation of a closed-unmerged canonical PR, the narrow E10c
    cancellation consequence (issue #229) applies the terminal cancellation
    through the trusted GitHub-observation entrypoint on the same terms. The
    reconciliation itself stays strictly update-only and no second GitHub
    read is made.
    """
    try:
        exact_number = delivery.github_pull_request_number
        if exact_number is not None:
            pull_request = find_current_task_pull_request_by_number(
                pool,
                workspace_id=route.workspace_id,
                repository_id=route.repository_id,
                github_pr_number=exact_number,
            )
            if pull_request is None:
                # No current canonical subject: an external/unrelated PR, or
                # the canonical record of an already-archived attempt (issue
                # #606). A typed expected decline — no GitHub read and no
                # workflow authority re-established for an archived attempt.
                return GitHubWebhookDispatchRouteStatus.DECLINED
            subjects: tuple[UUID, ...] = (pull_request.task_id,)
        else:
            subjects = tuple(
                record.task_id
                for record in list_current_task_pull_requests_for_repository(
                    pool, workspace_id=route.workspace_id, repository_id=route.repository_id
                )
            )
        for task_id in subjects:
            # Issue #606: re-prove currentness immediately before the
            # capability. A confirmed archived subject is a successful skip;
            # the exact-number shape reconciled nothing and has no further
            # subject, so it is the existing typed decline, while the fan-out
            # continues with the remaining current subjects.
            if not is_current_task(pool, workspace_id=route.workspace_id, task_id=task_id):
                if exact_number is not None:
                    return GitHubWebhookDispatchRouteStatus.DECLINED
                continue
            try:
                reconciliation = task_pull_request_reconciliation.reconcile_task_pull_request(
                    pool,
                    github,
                    workspace_id=route.workspace_id,
                    task_id=task_id,
                )
                if (
                    reconciliation.pull_request.state is TaskPullRequestState.CLOSED
                    and reconciliation.pull_request.merged_at is not None
                ):
                    # The narrow E10a workflow consequence for an observed merge
                    # (issue #227): the reconciliation above already persisted the
                    # authoritative merged facts update-only; the shared completion
                    # seam owns the durable completion/audit effects and is
                    # idempotent under duplicate delivery/sweep/Owner completion
                    # races. No second reconciliation and no Phase 2E decision is
                    # made here.
                    if not is_current_task(pool, workspace_id=route.workspace_id, task_id=task_id):
                        # Confirmed archival after the authoritative
                        # reconciliation (issue #606): a successful skip — the
                        # observed snapshot is retained history and a later merge
                        # of the old PR never rewrites the archived outcome.
                        continue
                    task_merge_lifecycle.complete_confirmed_task_merge(
                        pool,
                        workspace_id=route.workspace_id,
                        task_id=task_id,
                        terminal_finalization_submission=terminal_finalization_submission,
                    )
                elif (
                    reconciliation.pull_request.state is TaskPullRequestState.CLOSED
                    and reconciliation.pull_request.merged_at is None
                ):
                    # The narrow E10c workflow consequence for an observed
                    # closed-unmerged canonical PR (issue #229): the reconciliation
                    # above already persisted the authoritative closed-unmerged
                    # facts update-only; the trusted GitHub-observation
                    # cancellation entrypoint owns the durable terminal effects
                    # and is idempotent under duplicate delivery/sweep races. No
                    # second reconciliation and no Phase 2E decision is made
                    # here.
                    if not is_current_task(pool, workspace_id=route.workspace_id, task_id=task_id):
                        # Confirmed archival after the authoritative
                        # reconciliation (issue #606): a successful skip — the
                        # retained provider facts are immutable history, never
                        # this dispatch path's work.
                        continue
                    task_cancellation.cancel_task_for_confirmed_pr_closure(
                        pool,
                        workspace_id=route.workspace_id,
                        task_id=task_id,
                        terminal_finalization_submission=terminal_finalization_submission,
                    )
            except ArchivedSubjectError:
                # Issue #608: the subject's Task was positively observed
                # archived inside the capability (its archival committed while
                # the provider reads were in flight). The same per-subject
                # successful skip as the pre-capability re-proof — the
                # exact-number shape keeps its existing typed decline, the
                # fan-out continues with the remaining current subjects, and
                # the route-wide failure classification is never reached.
                if exact_number is not None:
                    return GitHubWebhookDispatchRouteStatus.DECLINED
                continue
    except NotFoundError:
        # The canonical subject disappeared between the lookup and the
        # reconciliation: nothing to reconcile.
        return GitHubWebhookDispatchRouteStatus.DECLINED
    except ApplicationError as error:
        return _classify_route_failure(route, error)
    except Exception as error:
        return _log_unexpected_route(route, error)
    return GitHubWebhookDispatchRouteStatus.RECONCILED


def _dispatch_checks(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    route: GitHubWebhookResolvedRoute,
) -> GitHubWebhookDispatchRouteStatus:
    """Route a check/status notification into the authoritative B7 projection.

    Issue #376: after the exact-head checks/status projection succeeds for a
    canonical record, the same notification also re-observes the canonical
    PR through the existing reconciliation, so the check-dependent
    mergeability observation (the documented ``mergeable``/``mergeable_state``
    pair) updates for the exact head the projection read. The projection is
    inherently current — it reads the durable reconciled head — so the
    head-bound observation pair is stamped for the record's current head and
    a check notification about an older head still re-observes current
    state. The reconciliation stays strictly update-only and writes nothing
    on an uncertain/failed read.

    Issue #606: the fan-out work set is the repository's canonical records
    of current Tasks only (``archived_at is null``), deterministically
    ordered, so the performed work is independent of the archived-attempt
    count and an archived-only repository is a ``reconciled`` no-op.
    Currentness is re-proven with the focused scoped read immediately before
    each capability invocation, so a subject that archives between the
    projection and its reconciliation — or after selection — is a successful
    skip while the remaining current subjects still process. Issue #608: the
    typed archival refusal a capability raises when its subject archives
    mid-call is handled at this per-subject boundary as the same successful
    skip — never through the route-wide handler, so the delivery is never
    marked failed and the remaining current subjects still process.
    Capability exceptions keep the existing route classification: a
    ``NotFoundError`` (for example an unconfigured installation route with a
    still-current subject) is never proof of archival and leaves the route
    unresolved and recoverable; only the positively typed archival refusal
    is a confirmed archival.
    """
    try:
        for record in list_current_task_pull_requests_for_repository(
            pool, workspace_id=route.workspace_id, repository_id=route.repository_id
        ):
            # Issue #606: re-prove currentness immediately before the
            # projection; a confirmed archived subject is a successful skip.
            if not is_current_task(pool, workspace_id=route.workspace_id, task_id=record.task_id):
                continue
            try:
                commit_checks_projection.project_commit_checks(
                    pool,
                    github,
                    workspace_id=route.workspace_id,
                    task_id=record.task_id,
                )
                # The #376 mergeability update path: the same check/status
                # notification re-observes the canonical PR (issue #376). Issue
                # #606: re-prove currentness again first — a subject that
                # archived between the projection and its reconciliation is a
                # successful skip.
                if not is_current_task(
                    pool, workspace_id=route.workspace_id, task_id=record.task_id
                ):
                    continue
                task_pull_request_reconciliation.reconcile_task_pull_request(
                    pool,
                    github,
                    workspace_id=route.workspace_id,
                    task_id=record.task_id,
                )
            except ArchivedSubjectError:
                # Issue #608: the subject's Task was positively observed
                # archived inside the capability. The same per-subject
                # successful skip as the pre-capability re-proof; the fan-out
                # continues with the remaining current subjects.
                continue
    except ApplicationError as error:
        return _classify_route_failure(route, error)
    except Exception as error:
        return _log_unexpected_route(route, error)
    return GitHubWebhookDispatchRouteStatus.RECONCILED


def intake_and_dispatch_github_webhook(
    pool: DatabasePool,
    settings: Settings,
    submission: WebhookDispatchSubmission,
    *,
    raw_body: bytes,
    signature_header: str | None,
    event_name: str,
    delivery_guid: str,
) -> GitHubWebhookIntakeAndDispatch:
    """Compose #61 intake with #120 dispatch submission behind one service boundary.

    The thin FastAPI webhook route calls exactly this operation: intake
    verifies, classifies, durably records, and idempotently acknowledges the
    delivery; submission then decides — from durable state only — whether the
    accepted delivery is enqueued for reconciliation. The router owns no
    duplicate/relevance/processing semantics and no enqueue decision. Typed
    intake errors propagate unchanged to the transport mapping.
    """
    if not isinstance(delivery_guid, str) or not delivery_guid.strip():
        raise InvalidCommandError("the GitHub delivery identity header is missing or malformed")
    with application_span(_SERVICE_TRACER_SCOPE, _FACADE_SPAN_NAME) as span:
        annotate_span(span, operation=_FACADE_SPAN_NAME)
        intake = intake_github_webhook(
            pool,
            settings,
            raw_body=raw_body,
            signature_header=signature_header,
            event_name=event_name,
            delivery_guid=delivery_guid,
        )
        if intake.duplicate or intake.delivery is None:
            # A duplicate re-delivery was acknowledged idempotently by the
            # intake boundary; the original delivery's dispatch already
            # happened (or is recoverable) — no second submission.
            return GitHubWebhookIntakeAndDispatch(intake=intake, submission=None)
        submission_result = submit_github_webhook_dispatch(
            pool, submission, delivery_guid=intake.delivery.delivery_guid
        )
        return GitHubWebhookIntakeAndDispatch(intake=intake, submission=submission_result)
