"""GitHub repository/issue authoritative-state reconciliation services
(issue #59).

The trusted, system-capable reconciliation primitive that turns fresh
authoritative GitHub observations into durable OpenOrc state:

- Authoritative reads only: every invocation obtains a fresh GitHub API
  observation — never a webhook payload, which is a notification that
  triggers this work, not canonical input. GitHub I/O occurs with no
  database transaction open.
- Stable identity: the Repository is reconciled by its stable GitHub
  repository ID and the issue projection by stable GitHub issue ID; mutable
  presentation metadata (owner/login/name/URL/visibility/default branch and
  the repository-local issue number) never becomes identity and never
  rebinds it. Issue-number reuse is a classified conflict, never a silent
  rebind.
- Currentness: the exact durable Repository/installation route used for the
  reads is revalidated under a row lock before any write, so an observation
  authorized through installation A is never committed after the route has
  moved to installation B. A moved route classifies the operation as stale
  and applies nothing.
- Race-safe serialization: the projection row lock plus the durable
  uniqueness constraints make concurrent reconciliations converge, and the
  returned facts describe the durable before→current transition this
  invocation actually established. An unchanged authoritative state is a
  true durable no-op.
- Separation from workflow consequences: this leaf detects and reports the
  requirements fingerprint before/current facts. It emits no WorkflowEvent
  and decides no Task-state transition — the canonical ``BLOCKED /
  GITHUB_SOURCE_CHANGED`` consequence belongs to the later Phase 2E
  workflow services.

Issue #610 boundaries:

- :func:`observe_repository_issue` is the read-only intake-verification
  primitive: the fresh authoritative reads with no durable write of any
  kind until admission.
- :func:`reconcile_current_task_issue` is the trusted system primitive for
  the webhook (#61) and recovery (#62) layers: it binds the fresh reads to
  the exact current Task and applies the guarded Task-owned evidence
  update — never a mirror write.
- The account-deletion Owner-mutation barrier (#97) is derived from the
  owning Workspace's owner Profile inside the write transaction, so
  system-triggered reconciliation serializes against an in-flight account
  deletion exactly as authenticated Owner mutations do.

Access loss / repository disappearance is the normalized integration
condition (typed ``AuthorizationError``) for later recovery; historical
OpenOrc state is never deleted or rebound on its account. Known provider
failures — including rate limits, deliberately not misread as lost
authorization — are ``ExternalOperationFailedError``; uncertain outcomes
are ``ExternalOperationUncertainError`` and are never replayed here.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from uuid import UUID

from openorc.adapters.github import (
    GitHubAppClient,
    GitHubAuthenticationRejectedError,
    GitHubAuthorizationRejectedError,
    GitHubIssueObservation,
    GitHubOutcomeUncertainError,
    GitHubRateLimitedError,
    GitHubRepositoryObservation,
    GitHubRequestRejectedError,
)
from openorc.domain.github_issues import (
    GitHubIssueObservedFacts,
    GitHubIssueState,
    github_issue_requirements_fingerprint,
)
from openorc.domain.ownership import Repository, RepositoryMetadata
from openorc.domain.task_issue_evidence import TaskIssueEvidenceState
from openorc.domain.tasks import Task
from openorc.observability import annotate_span, application_span
from openorc.persistence.ownership import (
    get_repository_for_update,
    get_workspace,
    update_repository_metadata,
)
from openorc.persistence.pool import DatabasePool
from openorc.persistence.task_issue_evidence import (
    lock_task_issue_evidence,
    update_task_issue_evidence,
)
from openorc.persistence.transactions import transaction
from openorc.services.errors import (
    ApplicationError,
    ArchivedSubjectError,
    AuthorizationError,
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.github_installation_route import (
    resolve_system_repository_installation_route,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "CurrentTaskIssueReconciliation",
    "FreshIssueObservation",
    "RepositoryObservationReconciliation",
    "observe_repository_issue",
    "reconcile_current_task_issue",
    "reconcile_repository_observation",
]

logger = logging.getLogger(__name__)

# Application-service span boundaries (issues #108/#109): one span per public
# use-case operation at the established service boundary. Only the safe
# vocabulary is attachable, so credential material and provider content have
# no supported path into telemetry.
_SERVICE_TRACER_SCOPE = "openorc.services.github_reconciliation"
_RECONCILE_SPAN_NAME = "github_reconciliation.reconcile_current_task_issue"
_OBSERVE_SPAN_NAME = "github_reconciliation.observe_repository_issue"
_OBSERVATION_SPAN_NAME = "github_reconciliation.reconcile_repository_observation"


@dataclass(frozen=True, slots=True)
class FreshIssueObservation:
    """The read-only fresh authoritative observation of one repository issue.

    Issue #610: intake verification observes WITHOUT writing — no mirror
    upsert, no evidence write, and no repository-metadata write happens
    until admission. The observation carries the exact route identity and
    fresh address its reads were authorized through, so a follow-on
    dependency consultation reuses the same authority instead of any second
    lookup.
    """

    installation_id: UUID
    external_github_installation_id: int
    fresh_owner_login: str
    fresh_repository_name: str
    repository_observation: GitHubRepositoryObservation
    issue_observation: GitHubIssueObservation
    facts: GitHubIssueObservedFacts


@dataclass(frozen=True, slots=True)
class CurrentTaskIssueReconciliation:
    """The guarded before/current facts of one current Task's issue observation.

    The authoritative read was bound to the exact current Task and its
    evidence write serialized under the Task row lock. ``archived`` reports
    a Task that positively archived while the reads were in flight — the
    in-flight result is then ignored as a Task mutation (issue #608) and
    nothing was written. ``issue_state_changed``/``requirements_changed``
    compare the locked evidence pre-image with the applied observation; a
    no-op observation writes nothing and reports false everywhere.
    """

    repository: Repository
    repository_metadata_changed: bool
    github_issue_id: int
    issue_number: int
    title: str
    state: GitHubIssueState
    requirements_fingerprint: str
    html_url: str | None
    previous_fingerprint: str | None
    previous_state: GitHubIssueState | None
    issue_state_changed: bool
    requirements_changed: bool
    issue_presentation_changed: bool
    installation_id: UUID
    external_github_installation_id: int
    fresh_owner_login: str
    fresh_repository_name: str
    archived: bool = False


def _require_uuid_command(value: object, name: str) -> None:
    """Reject a malformed UUID command argument before any state is touched."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_issue_number_command(value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0 or value > 2**63 - 1:
        raise InvalidCommandError(
            "issue_number must be a positive integer within the provider numeric domain"
        )


def _resolve_observation_route(
    pool: DatabasePool, *, workspace_id: UUID, repository_id: UUID
) -> tuple[Repository, UUID, int]:
    """Resolve the durable installation route fail-closed (one resolution)."""
    route = resolve_system_repository_installation_route(
        pool, workspace_id=workspace_id, repository_id=repository_id
    )
    return route.repository, route.installation_id, route.github_installation_id


def _fresh_issue_reads(
    github: GitHubAppClient,
    *,
    external_installation_id: int,
    repository: Repository,
    issue_number: int,
) -> tuple[GitHubRepositoryObservation, GitHubIssueObservation]:
    """Perform the authoritative GitHub reads with no database transaction open.

    The repository observation comes first: the documented stable-ID
    installation listing proves the access condition and observes the fresh
    repository address in one read, and the issue read is addressed through
    that fresh owner/name — never stored mutable metadata — so a rename or
    ownership transfer is observed instead of breaking the read. The SAME
    resolved route's installation authenticates both reads (issue #610):
    the proof and the request never use different installations.
    """
    repository_observation = github.get_installation_repository(
        github_installation_id=external_installation_id,
        github_repository_id=repository.identity.github_repository_id,
    )
    issue_observation = github.get_repository_issue(
        github_installation_id=external_installation_id,
        owner_login=repository_observation.owner_login,
        repository_name=repository_observation.name,
        issue_number=issue_number,
    )
    return repository_observation, issue_observation


def _translate_github_outcome(error: Exception) -> ApplicationError:
    """Translate the adapter's classified outcomes into the typed vocabulary.

    Authorization absence (lost repository access, capability shortfall,
    suspension, or the addressed resource's disappearance) is the safe
    classified ``AuthorizationError`` — the normalized integration/access
    condition for later recovery, never a trigger for a human-credential
    fallback. A rate limit is a known provider condition, deliberately NOT
    classified as lost authorization. Other definitive rejections are known
    failures; timeout/connection loss/uninterpretable answers remain
    explicitly uncertain and are never replayed here.
    """
    if isinstance(error, GitHubAuthorizationRejectedError):
        return AuthorizationError(
            "the routed GitHub installation does not currently grant access "
            "to the addressed repository or its issues"
        )
    if isinstance(error, GitHubRateLimitedError):
        return ExternalOperationFailedError(
            "the GitHub authoritative reconciliation read was rate limited"
        )
    if isinstance(error, GitHubAuthenticationRejectedError):
        return ExternalOperationFailedError("GitHub rejected the OpenOrc GitHub App authentication")
    if isinstance(error, GitHubRequestRejectedError):
        return ExternalOperationFailedError("GitHub rejected the authoritative reconciliation read")
    assert isinstance(error, GitHubOutcomeUncertainError)
    return ExternalOperationUncertainError(
        "the outcome of the authoritative GitHub reconciliation read is unknown"
    )


def _translated_fresh_reads(
    github: GitHubAppClient,
    *,
    external_installation_id: int,
    repository: Repository,
    issue_number: int,
) -> tuple[GitHubRepositoryObservation, GitHubIssueObservation]:
    """Run the fresh reads, translating the adapter's classified outcomes."""
    try:
        return _fresh_issue_reads(
            github,
            external_installation_id=external_installation_id,
            repository=repository,
            issue_number=issue_number,
        )
    except (
        GitHubAuthorizationRejectedError,
        GitHubRateLimitedError,
        GitHubAuthenticationRejectedError,
        GitHubRequestRejectedError,
        GitHubOutcomeUncertainError,
    ) as error:
        raise _translate_github_outcome(error) from error


def _observed_facts(
    issue_number: int, observation: GitHubIssueObservation
) -> GitHubIssueObservedFacts:
    """Build the coherent observed-facts snapshot of one issue observation.

    The fingerprint stays exactly title+body; the #375 presentation facts
    persist as presentation only.
    """
    state = GitHubIssueState(observation.state)
    return GitHubIssueObservedFacts(
        issue_number=issue_number,
        title=observation.title,
        body=observation.body,
        state=state,
        requirements_fingerprint=github_issue_requirements_fingerprint(
            observation.title, observation.body
        ),
        provider_updated_at=observation.provider_updated_at,
        state_reason=observation.state_reason,
        html_url=observation.html_url,
        provider_created_at=observation.provider_created_at,
        provider_closed_at=observation.provider_closed_at,
        user=observation.user,
        labels=observation.labels,
        assignees=observation.assignees,
        milestone=observation.milestone,
    )


def observe_repository_issue(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    issue_number: int,
) -> FreshIssueObservation:
    """Observe one Workspace Repository's issue from fresh authority, read-only.

    Issue #610: the trusted intake-verification primitive — the fresh
    authoritative reads with NO durable write of any kind (no mirror upsert,
    no evidence write, no metadata write). Admission owns every write: the
    creation transaction re-proves the exact route under lock and creates
    the Task-owned evidence from this same observation. One resolved route
    authenticates both fresh reads, so the address proof and the issue
    request never run under different installations.

    Raises ``NotFoundError`` uniformly for an absent or foreign-Workspace
    repository, an unconfigured route, or a missing/foreign installation
    record; ``ConflictError`` for a pull-request-shaped number;
    ``AuthorizationError``/``ExternalOperationFailedError``/
    ``ExternalOperationUncertainError`` for the classified GitHub outcomes.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    _require_issue_number_command(issue_number)
    with application_span(_SERVICE_TRACER_SCOPE, _OBSERVE_SPAN_NAME) as span:
        annotate_span(span, operation=_OBSERVE_SPAN_NAME, workspace_id=str(workspace_id))
        repository, installation_id, external_installation_id = _resolve_observation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        repository_observation, issue_observation = _translated_fresh_reads(
            github,
            external_installation_id=external_installation_id,
            repository=repository,
            issue_number=issue_number,
        )
        if issue_observation.is_pull_request:
            raise ConflictError("the addressed GitHub number is a pull request, not an issue")
        return FreshIssueObservation(
            installation_id=installation_id,
            external_github_installation_id=external_installation_id,
            fresh_owner_login=repository_observation.owner_login,
            fresh_repository_name=repository_observation.name,
            repository_observation=repository_observation,
            issue_observation=issue_observation,
            facts=_observed_facts(issue_number, issue_observation),
        )


def reconcile_current_task_issue(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    task: Task,
    issue_number: int,
) -> CurrentTaskIssueReconciliation:
    """Observe one exact current Task's issue and apply guarded evidence.

    Issue #610: the fresh authoritative reads are bound to the exact Task —
    the observation must carry the Task's stable issue identity (a mismatch
    is a typed fail-closed conflict that fabricates no drift) — and the
    write phase applies the guarded Task-owned evidence update inside one
    short transaction: the derived account-deletion barrier first, the
    Repository row re-loaded under lock with the exact route revalidated
    (an observation read through installation A can never commit after the
    route moved to B), the mutable repository metadata updated only on
    actual difference, the Task row re-proved current under its own lock
    (a Task that archived while the reads were in flight is the typed
    archived-subject outcome — the in-flight result is ignored as a Task
    mutation, issue #608), and the evidence row updated change-only under
    its lock keyed by the exact Task. Scope and stable identity are never
    rewritten; the observation instant is the database clock.
    """
    _require_uuid_command(task.workspace_id, "task.workspace_id")
    _require_uuid_command(task.repository_id, "task.repository_id")
    _require_issue_number_command(issue_number)
    with application_span(_SERVICE_TRACER_SCOPE, _RECONCILE_SPAN_NAME) as span:
        annotate_span(span, operation=_RECONCILE_SPAN_NAME, workspace_id=str(task.workspace_id))
        repository, installation_id, external_installation_id = _resolve_observation_route(
            pool, workspace_id=task.workspace_id, repository_id=task.repository_id
        )
        repository_observation, issue_observation = _translated_fresh_reads(
            github,
            external_installation_id=external_installation_id,
            repository=repository,
            issue_number=issue_number,
        )
        if issue_observation.is_pull_request:
            raise ConflictError("the addressed GitHub number is a pull request, not an issue")
        if issue_observation.github_issue_id != task.github_issue_id:
            raise ConflictError(
                "the addressed github issue number resolves to a different stable issue identity"
            )
        facts = _observed_facts(issue_number, issue_observation)
        with composed_transaction(pool) as tx_pool:
            workspace = get_workspace(tx_pool, task.workspace_id)
            if workspace is None:
                raise NotFoundError("the requested workspace is not available")
            # Account-wide Owner-mutation barrier (#97): the FIRST lock
            # acquisition of this write phase.
            require_account_operational(tx_pool, profile_id=workspace.owner_profile_id)
            reloaded = get_repository_for_update(tx_pool, task.repository_id)
            if reloaded is None or reloaded.workspace_id != task.workspace_id:
                raise NotFoundError("the requested repository is not available in this workspace")
            if reloaded.github_installation_id != installation_id:
                raise StaleOperationError(
                    "the repository's github installation route changed during reconciliation"
                )
            observed_metadata = RepositoryMetadata(
                owner_login=repository_observation.owner_login,
                name=repository_observation.name,
                html_url=repository_observation.html_url,
                is_private=repository_observation.is_private,
                default_branch=repository_observation.default_branch,
            )
            metadata_changed = reloaded.metadata != observed_metadata
            if metadata_changed:
                updated = update_repository_metadata(
                    tx_pool, reloaded.id, metadata=observed_metadata
                )
                if updated is None:  # pragma: no cover - the row lock excludes deletion
                    raise NotFoundError(
                        "the requested repository is not available in this workspace"
                    )
                current_repository = updated
            else:
                current_repository = reloaded
            # The guarded evidence write is conditional on the owning Task's
            # currentness (no second lock: the arbitration/FIFO ordering
            # invariants keep their documented first tasks-lock), so a Task
            # that archived while the reads were in flight is the typed
            # archived-subject outcome — nothing is written (issue #608).
            with transaction(tx_pool) as conn:
                locked_evidence = lock_task_issue_evidence(conn, task_id=task.id)
                if locked_evidence is None:
                    raise ConflictError(
                        "the task's owned issue evidence is not available under its exact identity"
                    )
                applied, archived_now = update_task_issue_evidence(
                    conn,
                    task_id=task.id,
                    workspace_id=locked_evidence.workspace_id,
                    repository_id=locked_evidence.repository_id,
                    github_issue_id=locked_evidence.github_issue_id,
                    title=facts.title,
                    state=TaskIssueEvidenceState(facts.state.value),
                    latest_requirements_fingerprint=facts.requirements_fingerprint,
                    html_url=facts.html_url,
                    provider_updated_at=facts.provider_updated_at,
                )
            if archived_now:
                raise ArchivedSubjectError(
                    "the task archived while its issue observation was in flight"
                )
            if not applied:
                # A true durable no-op: the observation matched the evidence.
                return CurrentTaskIssueReconciliation(
                    repository=current_repository,
                    repository_metadata_changed=metadata_changed,
                    github_issue_id=locked_evidence.github_issue_id,
                    issue_number=locked_evidence.issue_number,
                    title=locked_evidence.title,
                    state=GitHubIssueState(locked_evidence.state.value),
                    requirements_fingerprint=(
                        locked_evidence.latest_requirements_fingerprint or ""
                    ),
                    html_url=locked_evidence.html_url,
                    previous_fingerprint=locked_evidence.latest_requirements_fingerprint,
                    previous_state=GitHubIssueState(locked_evidence.state.value),
                    issue_state_changed=False,
                    requirements_changed=False,
                    issue_presentation_changed=False,
                    installation_id=installation_id,
                    external_github_installation_id=external_installation_id,
                    fresh_owner_login=repository_observation.owner_login,
                    fresh_repository_name=repository_observation.name,
                )
            previous_fingerprint = locked_evidence.latest_requirements_fingerprint
            previous_state = GitHubIssueState(locked_evidence.state.value)
            state_changed = previous_state is not facts.state
            requirements_changed = previous_fingerprint != facts.requirements_fingerprint
            return CurrentTaskIssueReconciliation(
                repository=current_repository,
                repository_metadata_changed=metadata_changed,
                github_issue_id=locked_evidence.github_issue_id,
                issue_number=locked_evidence.issue_number,
                title=facts.title,
                state=facts.state,
                requirements_fingerprint=facts.requirements_fingerprint,
                html_url=facts.html_url,
                previous_fingerprint=previous_fingerprint,
                previous_state=previous_state,
                issue_state_changed=state_changed,
                requirements_changed=requirements_changed,
                issue_presentation_changed=(not state_changed and not requirements_changed),
                installation_id=installation_id,
                external_github_installation_id=external_installation_id,
                fresh_owner_login=repository_observation.owner_login,
                fresh_repository_name=repository_observation.name,
            )


@dataclass(frozen=True, slots=True)
class RepositoryObservationReconciliation:
    """The durable before/current facts of one repository-observation reconciliation.

    ``repository`` is the post-write durable record; ``metadata_changed``
    says whether the authoritative observation actually advanced the mutable
    metadata (an unchanged observation is a true durable no-op). Failed or
    unobservable reads leave the prior repository metadata byte-identical —
    errors are never reinterpreted as authoritative state.
    """

    repository: Repository
    metadata_changed: bool


def reconcile_repository_observation(
    pool: DatabasePool,
    github: GitHubAppClient,
    *,
    workspace_id: UUID,
    repository_id: UUID,
) -> RepositoryObservationReconciliation:
    """Reconcile one Workspace Repository's mutable metadata from fresh authority.

    The trusted, system-capable repository-metadata unit for webhook dispatch
    (#120) — the repository half of :func:`reconcile_repository_issue`
    extracted as an invocable composition of the same existing primitives:
    resolve the configured installation route fail-closed, perform the
    authoritative repository observation with no database transaction open,
    revalidate the exact route under a row lock before writing, and apply the
    observed metadata only on actual difference.

    Raises ``NotFoundError`` uniformly for an absent or foreign-Workspace
    repository or an unconfigured route; ``AuthorizationError`` for the
    normalized access-loss condition (the prior mirror stays byte-identical);
    ``ExternalOperationFailedError`` for other known provider failures;
    ``ExternalOperationUncertainError`` for unknown outcomes; and
    ``StaleOperationError`` when the route moved during the read.
    """
    _require_uuid_command(workspace_id, "workspace_id")
    _require_uuid_command(repository_id, "repository_id")
    with application_span(_SERVICE_TRACER_SCOPE, _OBSERVATION_SPAN_NAME) as span:
        # Attach only after the caller-supplied identifiers proved valid: a
        # malformed command is classified without exporting its values.
        annotate_span(span, operation=_OBSERVATION_SPAN_NAME, workspace_id=str(workspace_id))
        route = resolve_system_repository_installation_route(
            pool, workspace_id=workspace_id, repository_id=repository_id
        )
        try:
            repository_observation = github.get_installation_repository(
                github_installation_id=route.github_installation_id,
                github_repository_id=route.repository.identity.github_repository_id,
            )
        except (
            GitHubAuthorizationRejectedError,
            GitHubRateLimitedError,
            GitHubAuthenticationRejectedError,
            GitHubRequestRejectedError,
            GitHubOutcomeUncertainError,
        ) as error:
            raise _translate_github_outcome(error) from error
        return _apply_repository_observation(
            pool,
            workspace_id=workspace_id,
            repository_id=repository_id,
            read_installation_id=route.installation_id,
            repository_observation=repository_observation,
        )


def _apply_repository_observation(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    repository_id: UUID,
    read_installation_id: UUID,
    repository_observation: GitHubRepositoryObservation,
) -> RepositoryObservationReconciliation:
    """Apply the observed repository metadata inside one short transaction.

    Same load-bearing order as the issue reconciliation's write phase: the
    derived account-deletion barrier is the first lock acquisition; the
    Repository row is then re-loaded under lock and the exact route
    revalidated (a moved or superseded route is stale and applies nothing);
    the mutable metadata is updated only on actual difference.
    """
    with composed_transaction(pool) as tx_pool:
        workspace = get_workspace(tx_pool, workspace_id)
        if workspace is None:
            raise NotFoundError("the requested workspace is not available")
        require_account_operational(tx_pool, profile_id=workspace.owner_profile_id)
        reloaded = get_repository_for_update(tx_pool, repository_id)
        if reloaded is None or reloaded.workspace_id != workspace_id:
            raise NotFoundError("the requested repository is not available in this workspace")
        if reloaded.github_installation_id != read_installation_id:
            raise StaleOperationError(
                "the repository's github installation route changed during reconciliation"
            )
        observed_metadata = RepositoryMetadata(
            owner_login=repository_observation.owner_login,
            name=repository_observation.name,
            html_url=repository_observation.html_url,
            is_private=repository_observation.is_private,
            default_branch=repository_observation.default_branch,
        )
        if reloaded.metadata == observed_metadata:
            return RepositoryObservationReconciliation(repository=reloaded, metadata_changed=False)
        updated = update_repository_metadata(tx_pool, reloaded.id, metadata=observed_metadata)
        if updated is None:  # pragma: no cover - the row lock excludes deletion
            raise NotFoundError("the requested repository is not available in this workspace")
        return RepositoryObservationReconciliation(repository=updated, metadata_changed=True)
