"""Race-safe canonical PR publication and immediate post-create reconciliation
(issue #64).

The external-operation primitive the workflow layer invokes after explicit
``PR_AUTHORIZATION``: it turns an already-authorized, fully scoped publication
command into exactly one canonical GitHub pull request and the Task's one
durable TaskPullRequest record — closing the race window GitHub's
branch-addressed create leaves open (no atomic "create only if head is still
SHA X") with exact preflight validation and immediate authoritative
post-create reconciliation.

Boundaries this primitive owns and does NOT own:

- It owns: command-shape validation, the replay/currentness guard, the
  exact-head preflight branch read, the single create attempt, the
  immediate authoritative PR re-read, the canonical-record persistence, the
  post-create durable currentness recheck, and the deterministic
  classification of every outcome.
- It does NOT own: requesting or validating the Producer's ``pr_result``,
  resolving the ``PR_AUTHORIZATION`` OwnerGate, any Task-state transition,
  any WorkflowEvent emission, or Reviewer dispatch — the later workflow
  layer consumes the returned classification.

The central invariant: exact authorized head before creation, exact
authoritative head after creation, the exact durable Task authority context
both before and after, and no pretending the network is atomic.

The accountable Profile (issue #143): the publication command carries the
exact ``profile_id`` whose GitHub App user-to-server authorization will
externally represent the created PR, and the service re-proves that
Profile's account-operational state and Workspace/Task ownership BEFORE
resolving the user credential or any external GitHub I/O. The preflight and
post-create reads remain installation-authenticated infrastructure reads;
only the create mutation carries the Profile-bound user credential — no
installation-token fallback exists.

Partial-success semantics are load-bearing:

- Once GitHub creation is known-successful, the created PR is an external
  fact that is never erased: never deleted/closed as a compensating action,
  never rolled back to "did not happen". Its stable identity and
  reconciled head are persisted as soon as known, even when the authorized
  head raced or the Task's authority context went stale in flight — those
  return distinct typed stale classifications, never clean success.
- A timeout/connection loss during the mutating create request is an
  ``ExternalOperationUncertainError``: never blindly replayed, never
  reclassified.
- A durable-persistence failure after known GitHub success propagates the
  typed persistence error as the recovery-required condition — authoritative
  reconciliation/recovery recovers through the canonical record or its
  documented absence; no automatic second create exists anywhere here.
- A GitHub 'already exists' answer while OpenOrc holds no canonical record
  is an explicit non-adoption conflict: v1 never adopts an externally
  created PR as the canonical TaskPullRequest.
- A typed failure raised at or after the create-attempt phase carries the
  minimal in-memory publication-phase effect evidence (issue #511): the
  creation outcome and the confirmed returned PR identity when known — the
  workflow layer's disposition vocabulary, never durable state.

All GitHub I/O occurs with no database transaction open; every durable
write is a short separate transaction that reloads and revalidates current
state under locks before applying. Telemetry annotations carry only the
sanctioned safe identifier vocabulary — never the PR title/body, issue
content, provider response bodies, tokens, or credentials.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, StrEnum
from typing import Final, Protocol, cast
from uuid import UUID

from openorc.adapters.github import (
    GitHubAppClient,
    GitHubAuthenticationRejectedError,
    GitHubAuthorizationRejectedError,
    GitHubOutcomeUncertainError,
    GitHubProfileUserAccessToken,
    GitHubPullRequestExistsError,
    GitHubPullRequestFacts,
    GitHubPullRequestObservation,
    GitHubRateLimitedError,
    GitHubRepositoryObservation,
    GitHubRequestRejectedError,
)
from openorc.domain.pull_requests import TaskPullRequest, TaskPullRequestState
from openorc.observability import (
    annotate_span,
    application_span,
)
from openorc.persistence.ownership import get_repository_for_update, get_workspace
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import (
    create_task_pull_request,
    get_task_pull_request_for_task,
    reconcile_task_pull_request_observed,
)
from openorc.persistence.tasks import get_task_for_update
from openorc.services.errors import (
    ApplicationError,
    AuthorizationError,
    ConflictError,
    ExternalOperationFailedError,
    ExternalOperationUncertainError,
    InvalidCommandError,
    NotFoundError,
    StaleOperationError,
)
from openorc.services.github_installation_route import (
    ResolvedRepositoryInstallationRoute,
    resolve_system_repository_installation_route,
)
from openorc.services.github_owner_write_authorization import (
    require_owner_write_authorization,
    resolve_owner_write_credential,
    resolve_owner_write_credential_after_rejection,
    translate_owner_write_failure,
)
from openorc.services.github_user_authorization import ProfileUserAccessTokenResolver
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction

__all__ = [
    "PUBLICATION_EFFECT_CONTEXT_KEY",
    "ExternalOperationReconciliationRequiredError",
    "ExternalOperationRecoveryRequiredError",
    "PublicationCommand",
    "PublicationCreationOutcome",
    "PublicationEffectEvidence",
    "TaskPullRequestPublication",
    "TaskPullRequestPublicationOutcome",
    "publication_effect_evidence",
    "publish_task_pull_request",
]

_SERVICE_TRACER_SCOPE = "openorc.services.pull_request_publication"
_PUBLISH_SPAN_NAME = "pull_request_publication.publish_task_pull_request"


class ExternalOperationRecoveryRequiredError(ExternalOperationFailedError):
    """Known external success whose durable persistence afterwards failed.

    The external side effect is no longer hypothetical — GitHub may already
    contain the created pull request — so the outcome is neither a clean
    success nor a known failure of the external operation: it is the typed
    recovery-required condition. It forces authoritative
    reconciliation/recovery through the canonical record (or its documented
    absence) and prohibits any automatic second create; it never erases or
    denies the known external creation.
    """


class ExternalOperationReconciliationRequiredError(ExternalOperationFailedError):
    """Known external creation whose mandatory reconciliation afterwards failed.

    Once the create request returned known success, a failure of the
    mandatory immediate authoritative re-read (a known provider condition)
    leaves the external PR un-reconciled: the same typed recovery-required
    posture as a persistence failure, with the identical prohibition on
    automatic second creates.
    """


class PublicationCreationOutcome(StrEnum):
    """The creation-effect phase of one failed publication invocation (issue #511).

    - ``NOT_ATTEMPTED`` — the failure happened strictly before this
      invocation's create call (durable preflight, credential resolution,
      the preflight read, or the provider's refusal of the create itself):
      this invocation positively created nothing.
    - ``UNCERTAIN`` — the create call was attempted and its outcome is
      unknown: an unresolved consequential external effect that is never
      resolved by a second create.
    - ``KNOWN`` — the create returned known success and a later phase (the
      authoritative re-read or the durable persistence) failed: the created
      PR is a confirmed external fact carried by the evidence.
    """

    NOT_ATTEMPTED = "not_attempted"
    UNCERTAIN = "uncertain"
    KNOWN = "known"


@dataclass(frozen=True, slots=True)
class PublicationEffectEvidence:
    """The minimal phase/effect evidence of one failed publication (issue #511).

    Attached in memory to the typed exception at the actual publication
    phase — never persisted, never a durable identity, and never a second
    workflow ledger — so the workflow layer can route the attributable
    failure through the existing Level 1/2/3 boundaries and distinguish the
    required outcomes: a known pre-create refusal, an uncertain create, a
    confirmed created identity whose reconciliation or persistence failed,
    and the provider's positive non-adoption refusal. ``github_pr_id`` and
    ``pull_number`` carry the confirmed returned PR identity exactly when
    creation is known — even when the subsequent read is uncertain or binds
    to an incompatible identity.
    """

    creation_outcome: PublicationCreationOutcome
    github_pr_id: int | None = None
    pull_number: int | None = None
    refused_as_existing: bool = False


class PublicationEffectEvidenceCarrier(Protocol):
    """The runtime evidence attribute carried by this boundary's failures."""

    effect_evidence: PublicationEffectEvidence


def _with_effect_evidence(
    error: ApplicationError, evidence: PublicationEffectEvidence
) -> ApplicationError:
    """Attach the phase evidence to the failing exception and return it (issue #511)."""
    cast(PublicationEffectEvidenceCarrier, error).effect_evidence = evidence
    return error


def publication_effect_evidence(error: ApplicationError) -> PublicationEffectEvidence | None:
    """The attached publication-phase effect evidence of one publication failure.

    ``None`` means the error carries no publication-attempt evidence: it is
    the boundary's own durable vocabulary (a moved-on subject, an
    already-satisfied replay) that a stale or duplicate delivery must never
    turn into a fresh disposition.
    """
    evidence = getattr(error, "effect_evidence", None)
    return evidence if isinstance(evidence, PublicationEffectEvidence) else None


# The recovery-context key under which the disposition layer records the
# creation outcome of an attributable publication failure (issue #511); the
# cancellation eligibility boundary reads the same exact evidence.
PUBLICATION_EFFECT_CONTEXT_KEY: Final[str] = "creation_outcome"

_PRE_CREATE_EFFECT_EVIDENCE = PublicationEffectEvidence(
    creation_outcome=PublicationCreationOutcome.NOT_ATTEMPTED
)
_CREATE_UNCERTAIN_EFFECT_EVIDENCE = PublicationEffectEvidence(
    creation_outcome=PublicationCreationOutcome.UNCERTAIN
)
_NON_ADOPTION_EFFECT_EVIDENCE = PublicationEffectEvidence(
    creation_outcome=PublicationCreationOutcome.NOT_ATTEMPTED, refused_as_existing=True
)


def _known_creation_effect_evidence(facts: GitHubPullRequestFacts) -> PublicationEffectEvidence:
    """The known-creation evidence preserving the confirmed returned identity."""
    return PublicationEffectEvidence(
        creation_outcome=PublicationCreationOutcome.KNOWN,
        github_pr_id=facts.github_pr_id,
        pull_number=facts.pull_number,
    )


_OBSERVED_STATES: dict[str, TaskPullRequestState] = {
    "open": TaskPullRequestState.OPEN,
    "closed": TaskPullRequestState.CLOSED,
}


class TaskPullRequestPublicationOutcome(Enum):
    """The distinct classification of one publication invocation.

    - ``PUBLISHED`` — preflight head and authority matched, the create
      returned known success, the immediate authoritative re-read reported
      the same authorized head, and the durable authority context was still
      current: the canonical record is persisted and the returned PR/head
      facts are exact. Only this outcome may be read as review-safe by the
      workflow layer.
    - ``PREFLIGHT_STALE`` — the preflight authoritative branch head differed
      from the authorized head: no PR was created by this invocation.
    - ``POST_CREATE_HEAD_MISMATCH`` — GitHub creation was known-successful
      but the immediate authoritative re-read of the created PR reports a
      head differing from the authorized head: the created PR is preserved
      and persisted with its authoritative facts; the result is stale —
      never review-safe.
    - ``POST_CREATE_AUTHORITY_STALE`` — GitHub creation was known-successful
      and the reconciled head still matches the authorized head, but the
      Task's exact authority context (state token) moved on during the
      external calls: the created PR is preserved and persisted, and the
      result is stale — never review-safe.
    """

    PUBLISHED = "published"
    PREFLIGHT_STALE = "preflight_stale"
    POST_CREATE_HEAD_MISMATCH = "post_create_head_mismatch"
    POST_CREATE_AUTHORITY_STALE = "post_create_authority_stale"


@dataclass(frozen=True, slots=True)
class TaskPullRequestPublication:
    """The outcome and durable facts of one publication invocation.

    ``pull_request`` is present only when GitHub creation was known
    successful: it is the durable canonical TaskPullRequest carrying the
    GitHub-observed identity/head — persisted even for the stale
    post-create classifications. A ``PREFLIGHT_STALE`` invocation created
    nothing, so it carries none.
    """

    outcome: TaskPullRequestPublicationOutcome
    pull_request: TaskPullRequest | None


@dataclass(frozen=True, slots=True)
class PublicationCommand:
    """One fully authorized, fully scoped publication command.

    Every field is supplied and validated by the higher workflow layer —
    this primitive never derives repository/branch/identity facts from
    Producer prose, and the title/body are validated presentation content
    only: they can never override the Repository, branch, base, Task, or
    PR identity. ``state_token`` is the exact expected current Task
    authority context the command was prepared against.
    """

    workspace_id: UUID
    task_id: UUID
    profile_id: UUID
    authorized_head_sha: str
    canonical_branch: str
    base_ref: str
    state_token: UUID
    title: str
    body: str | None


def _require_uuid(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")


def _require_nonblank(value: object, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise InvalidCommandError(f"{name} must be a non-empty string")


def _require_command_shape(command: PublicationCommand) -> None:
    """Validate the caller command shape before any boundary is touched."""
    if not isinstance(command, PublicationCommand):
        raise InvalidCommandError("the publication command must be a PublicationCommand")
    _require_uuid(command.workspace_id, "workspace_id")
    _require_uuid(command.task_id, "task_id")
    # The accountable Profile identity (issue #143): the exact Profile whose
    # GitHub App user-to-server authorization will externally represent the
    # created PR.
    _require_uuid(command.profile_id, "profile_id")
    _require_uuid(command.state_token, "state_token")
    _require_nonblank(command.authorized_head_sha, "authorized_head_sha")
    _require_nonblank(command.canonical_branch, "canonical_branch")
    _require_nonblank(command.base_ref, "base_ref")
    _require_nonblank(command.title, "title")
    if command.body is not None and not isinstance(command.body, str):
        raise InvalidCommandError("body must be None or a string")


def _translate_github_outcome(error: Exception) -> ApplicationError:
    """Translate the adapter's classified outcomes into the typed vocabulary.

    Authorization absence is the safe classified ``AuthorizationError``; a
    rate limit is a known provider condition, deliberately not an
    authorization absence; uncertain outcomes stay uncertain.
    """
    if isinstance(error, GitHubAuthorizationRejectedError):
        return AuthorizationError(
            "the addressed repository is not accessible through the routed github installation"
        )
    if isinstance(error, GitHubOutcomeUncertainError):
        return ExternalOperationUncertainError(
            "the outcome of the GitHub pull request publication operation is unknown"
        )
    assert isinstance(
        error,
        (
            GitHubAuthenticationRejectedError,
            GitHubPullRequestExistsError,
            GitHubRateLimitedError,
            GitHubRequestRejectedError,
        ),
    )
    return ExternalOperationFailedError(
        "the GitHub pull request publication operation failed as a known provider condition"
    )


_GITHUB_READ_ERRORS = (
    GitHubAuthorizationRejectedError,
    GitHubAuthenticationRejectedError,
    GitHubOutcomeUncertainError,
    GitHubRateLimitedError,
    GitHubRequestRejectedError,
)


def _translate_user_write_outcome(error: Exception) -> ApplicationError:
    """Translate the user-authenticated create's classified outcomes.

    Honest about the credential path (issue #143): the failure text never
    describes the user-authenticated write as a routed-installation
    credential failure; uncertain outcomes stay uncertain.
    """
    if isinstance(error, GitHubOutcomeUncertainError):
        return ExternalOperationUncertainError(
            "the outcome of the GitHub pull request publication operation is unknown"
        )
    assert isinstance(error, GitHubRequestRejectedError)
    return translate_owner_write_failure(error, operation="pull request creation")


def _create_pull_request_with_bounded_recovery(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    *,
    credential: GitHubProfileUserAccessToken,
    profile_id: UUID,
    route: ResolvedRepositoryInstallationRoute,
    owner_login: str,
    repository_name: str,
    head_ref: str,
    base_ref: str,
    title: str,
    body: str | None,
) -> GitHubPullRequestFacts:
    """Exactly one Owner-accountable create attempt with bounded 401 recovery.

    The create mutation carries the accountable Profile's user credential
    (issue #143). A DEFINITIVE 401-style authentication rejection — GitHub
    did not perform the create — performs the single bounded recovery the
    #142 lifecycle allows (evict the cached token, re-resolve through the
    durable refresh lifecycle, re-prove the user × installation ×
    repository intersection) and retries the create EXACTLY once; the
    retry's classification propagates unchanged, so a second rejection is
    the known failure. Uncertain outcomes are never refreshed, retried, or
    replayed.
    """
    try:
        return github.create_pull_request(
            credential=credential,
            github_installation_id=route.github_installation_id,
            owner_login=owner_login,
            repository_name=repository_name,
            head_ref=head_ref,
            base_ref=base_ref,
            title=title,
            body=body,
        )
    except GitHubAuthenticationRejectedError:
        recovered = resolve_owner_write_credential_after_rejection(
            pool, user_token_resolver, github, profile_id=profile_id, route=route
        )
        return github.create_pull_request(
            credential=recovered,
            github_installation_id=route.github_installation_id,
            owner_login=owner_login,
            repository_name=repository_name,
            head_ref=head_ref,
            base_ref=base_ref,
            title=title,
            body=body,
        )


def _observe_repository_and_branch(
    github: GitHubAppClient,
    *,
    github_installation_id: int,
    github_repository_id: int,
    branch_name: str,
) -> tuple[GitHubRepositoryObservation, str]:
    """The authoritative preflight branch-head read (no transaction open).

    The repository access observation proves the access condition through
    the exact routed installation and observes the fresh owner/name the
    branch read is addressed by — never stored mutable metadata.
    """
    repository_observation = github.get_installation_repository(
        github_installation_id=github_installation_id,
        github_repository_id=github_repository_id,
    )
    branch_observation = github.get_repository_branch(
        github_installation_id=github_installation_id,
        owner_login=repository_observation.owner_login,
        repository_name=repository_observation.name,
        branch_name=branch_name,
    )
    return repository_observation, branch_observation.head_sha


def _reobserve_created_pull_request(
    github: GitHubAppClient,
    *,
    github_installation_id: int,
    github_repository_id: int,
    pull_number: int,
) -> GitHubPullRequestObservation:
    """The authoritative post-create PR re-read (no transaction open)."""
    repository_observation = github.get_installation_repository(
        github_installation_id=github_installation_id,
        github_repository_id=github_repository_id,
    )
    return github.get_repository_pull_request(
        github_installation_id=github_installation_id,
        owner_login=repository_observation.owner_login,
        repository_name=repository_observation.name,
        pull_number=pull_number,
    )


@dataclass(frozen=True, slots=True)
class _WritePhaseResult:
    """The durable facts of one post-create write phase."""

    pull_request: TaskPullRequest
    authority_stale: bool


def _persist_created_pull_request(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    repository_id: UUID,
    read_installation_id: UUID,
    expected_state_token: UUID,
    observation: GitHubPullRequestObservation,
) -> _WritePhaseResult:
    """Persist the created canonical PR with its authoritative facts.

    One short database-only write transaction (the GitHub creation already
    happened and is never undone). Order is load-bearing:

    1. the derived account-deletion barrier is the first lock acquisition;
    2. the Task row is reloaded under an EXCLUSIVE row lock
       (``get_task_for_update``) and the exact ``state_token`` revalidated —
       the lock is held through the canonical-record persistence, so a
       concurrent token rotation/archival serializes on the row lock and can
       never slip between this recheck and the durable write; a moved token
       means the authority context went stale in flight, and the created PR
       is STILL persisted with its authoritative reconciled facts (the
       external fact is never erased) while the caller receives the stale
       classification;
    3. the Repository route is revalidated under lock exactly as the #63
       reconciliation composes it (a moved route is likewise stale in
       flight, with the same preservation rule);
    4. the canonical record is inserted with the reconciled head/base/state
       GitHub reported — or, when a concurrent/recovery write already
       persisted the record, the observed snapshot is reconciled into it,
       update-only: never a second create and never a rewrite.

    A persistence failure here (driver error, constraint violation) is
    translated into the typed recovery-required classification — the
    external creation is known and never denied; no automatic second create
    exists and recovery reconciles through the canonical record.
    """
    observed_state = _OBSERVED_STATES[observation.state]
    try:
        with composed_transaction(pool) as tx_pool:
            workspace = get_workspace(tx_pool, workspace_id)
            if workspace is None:
                raise NotFoundError("the requested workspace is not available")
            # Account-wide Owner-mutation barrier (#97), the FIRST lock
            # acquisition of this write phase.
            require_account_operational(tx_pool, profile_id=workspace.owner_profile_id)
            # The Task row under an EXCLUSIVE row lock, held through the
            # canonical-record persistence: the state-token classification
            # serializes against concurrent Task mutations instead of
            # racing past them.
            reloaded_task = get_task_for_update(tx_pool, task_id)
            if reloaded_task is None or reloaded_task.workspace_id != workspace_id:
                raise NotFoundError("the requested task is not available in this workspace")
            authority_stale = (
                reloaded_task.archived_at is not None
                or reloaded_task.state_token != expected_state_token
            )
            reloaded = get_repository_for_update(tx_pool, repository_id)
            if reloaded is None or reloaded.workspace_id != workspace_id:
                raise NotFoundError("the requested repository is not available in this workspace")
            if reloaded.github_installation_id != read_installation_id:
                authority_stale = True
            existing = get_task_pull_request_for_task(tx_pool, task_id=task_id)
            if existing is not None:
                # A concurrent publication (or a recovery replay after a
                # persistence failure) already persisted the canonical
                # record: never a second create and never a rewrite — the
                # observed snapshot is reconciled in place, update-only.
                # The POST-RECONCILIATION durable record is returned, so the
                # caller's publication facts are exactly the canonical facts
                # just persisted (never the stale pre-reconciliation image).
                reconcile_result = reconcile_task_pull_request_observed(
                    tx_pool,
                    task_pull_request_id=existing.id,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    head_ref=observation.head_ref,
                    base_ref=observation.base_ref,
                    head_sha=observation.head_sha,
                    state=observed_state,
                    merged_at=observation.merged_at,
                    # The #376 presentation facts ride the same authoritative
                    # observation (issue #376).
                    title=observation.title,
                    body=observation.body,
                    html_url=observation.html_url,
                    user_id=observation.user_id,
                    user_login=observation.user_login,
                    draft=observation.draft,
                    provider_created_at=observation.provider_created_at,
                    provider_updated_at=observation.provider_updated_at,
                    provider_closed_at=observation.provider_closed_at,
                    base_sha=observation.base_sha,
                    mergeable=observation.mergeable,
                    merge_state_status=observation.merge_state_status,
                )
                if reconcile_result.pull_request is None:
                    # The record's durable scope vanished inside the write
                    # transaction: the uniform not-found, never a stale
                    # pre-image returned as fact.
                    raise NotFoundError(
                        "the requested pull request record is not available for this task"
                    )
                return _WritePhaseResult(
                    pull_request=reconcile_result.pull_request,
                    authority_stale=authority_stale,
                )
            created = create_task_pull_request(
                tx_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                repository_id=repository_id,
                github_pr_id=observation.github_pr_id,
                github_pr_number=observation.pull_number,
                head_ref=observation.head_ref,
                base_ref=observation.base_ref,
                head_sha=observation.head_sha,
                # The #376 presentation facts of the same authoritative
                # observation persist with the canonical record's creation
                # (issue #376).
                title=observation.title,
                body=observation.body,
                html_url=observation.html_url,
                user_id=observation.user_id,
                user_login=observation.user_login,
                draft=observation.draft,
                provider_created_at=observation.provider_created_at,
                provider_updated_at=observation.provider_updated_at,
                provider_closed_at=observation.provider_closed_at,
                base_sha=observation.base_sha,
                mergeable=observation.mergeable,
                merge_state_status=observation.merge_state_status,
            )
    except ApplicationError:
        # Typed workflow classifications (not-found, stale, conflict)
        # propagate unchanged: they are the boundary's own vocabulary.
        raise
    except Exception as error:
        # A durable persistence failure AFTER GitHub known success is never
        # an infrastructure leak through the service boundary: it is the
        # typed recovery-required condition (the external creation is known,
        # never denied, and never blindly retried).
        raise ExternalOperationRecoveryRequiredError(
            "the canonical pull request could not be durably persisted after its "
            "known GitHub creation; authoritative reconciliation is required"
        ) from error
    return _WritePhaseResult(pull_request=created, authority_stale=authority_stale)


def publish_task_pull_request(
    pool: DatabasePool,
    github: GitHubAppClient,
    user_token_resolver: ProfileUserAccessTokenResolver,
    command: PublicationCommand,
) -> TaskPullRequestPublication:
    """Publish the Task's canonical pull request, race-safe.

    Phase 1 (short database reads): command-shape validation, then the
    accountable Profile's authorization re-established FIRST (issue #143:
    the account-operational barrier composes first, then the exact
    Profile's owner-gated Workspace/Task authorization), then the durable
    Task/authority/route facts — the Task must be current with exactly the
    command's ``state_token`` and carry exactly the command's canonical
    branch. A canonical record that already exists is the replay conflict —
    never a second create.

    Credential resolution (no transaction across external calls): the exact
    Profile's ``GitHubUserAuthorization`` is resolved only after the
    authorization and subject validation proved current, and the
    user × installation × repository intersection is proven for the exact
    routed identities before any write — missing/revoked authorization and
    intersection failures are typed conditions with no installation-token
    fallback.

    Phase 2 (no database transaction open): the preflight authoritative
    branch head through the exact routed installation (installation
    authentication). A head differing from the authorized SHA is
    ``PREFLIGHT_STALE`` — no create call was made and no PR exists because
    of this invocation.

    Phase 3 (external, no transaction): exactly one branch-addressed
    create with the validated presentation title/body under the
    Profile-bound user credential (issue #143), with the single bounded 401
    recovery the #142 lifecycle allows. GitHub's 'already exists' rejection
    is the explicit non-adoption conflict; an uncertain create raises
    ``ExternalOperationUncertainError`` with zero automatic resend.

    Phase 4 (no transaction): the immediate authoritative re-read of the
    created PR (installation authentication), bound to the created stable
    identity; its authoritative head is compared to the SAME authorized
    SHA.

    Phase 5 (one short write transaction): the durable write — the
    canonical record with the GitHub-observed facts, the exact authority
    currentness recheck inside it deciding clean success versus
    ``POST_CREATE_AUTHORITY_STALE``.
    """
    _require_command_shape(command)
    with application_span(_SERVICE_TRACER_SCOPE, _PUBLISH_SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_PUBLISH_SPAN_NAME,
            workspace_id=str(command.workspace_id),
            task_id=str(command.task_id),
        )
        # --- Phase 1: durable preflight state (short read; authoritative
        # locks are re-taken inside the later write transaction) ---
        # The accountable Profile's Owner authorization is re-established
        # FIRST (issue #143): the account-operational barrier composes
        # first, then the exact Profile's owner-gated Workspace/Task
        # authorization — before any credential resolution or external
        # GitHub I/O. A caller-supplied or stale profile_id is never
        # sufficient authority by itself.
        task = require_owner_write_authorization(
            pool,
            profile_id=command.profile_id,
            workspace_id=command.workspace_id,
            task_id=command.task_id,
        )
        if task.archived_at is not None or task.state_token != command.state_token:
            raise StaleOperationError(
                "the task state has moved on since this publication was authorized"
            )
        canonical_branch = task.canonical_feature_branch
        if canonical_branch is None or canonical_branch != command.canonical_branch:
            raise ConflictError(
                "the publication command does not address the task's bound canonical branch"
            )
        route = resolve_system_repository_installation_route(
            pool, workspace_id=command.workspace_id, repository_id=task.repository_id
        )
        existing = get_task_pull_request_for_task(pool, task_id=command.task_id)
        if existing is not None:
            # Replay of an already-satisfied publication: one Task has one
            # canonical PR for its whole v1 lifetime — never a second PR.
            raise ConflictError(
                "the task already has a canonical pull request; publication is already satisfied"
            )
        # --- Credential resolution (external where it must refresh; no
        # transaction open): the accountable Profile's GitHub user
        # authorization, resolved ONLY after authorization and subject
        # validation proved current (issue #143) — with the user ×
        # installation × repository intersection proven for the exact
        # routed identities. ---
        try:
            credential = resolve_owner_write_credential(
                pool, user_token_resolver, github, profile_id=command.profile_id, route=route
            )
        except ApplicationError as error:
            # A credential-resolution failure is a known pre-create refusal
            # of this publication attempt (issue #511): no create call was
            # made.
            _with_effect_evidence(error, _PRE_CREATE_EFFECT_EVIDENCE)
            raise
        # --- Phase 2: exact-head preflight (external, no transaction) ---
        try:
            preflight_repository, preflight_head_sha = _observe_repository_and_branch(
                github,
                github_installation_id=route.github_installation_id,
                github_repository_id=route.repository.identity.github_repository_id,
                branch_name=canonical_branch,
            )
        except _GITHUB_READ_ERRORS as error:
            raise _with_effect_evidence(
                _translate_github_outcome(error), _PRE_CREATE_EFFECT_EVIDENCE
            ) from error
        if preflight_head_sha != command.authorized_head_sha:
            annotate_span(
                span,
                operation=_PUBLISH_SPAN_NAME,
                workspace_id=str(command.workspace_id),
                task_id=str(command.task_id),
                github_head_sha=preflight_head_sha,
            )
            return TaskPullRequestPublication(
                outcome=TaskPullRequestPublicationOutcome.PREFLIGHT_STALE,
                pull_request=None,
            )
        annotate_span(
            span,
            operation=_PUBLISH_SPAN_NAME,
            workspace_id=str(command.workspace_id),
            task_id=str(command.task_id),
            github_installation_id=str(route.github_installation_id),
        )

        # --- Phase 3: exactly one create attempt (external, no transaction)
        # under the accountable Profile's user credential (issue #143) ---
        try:
            created_facts: GitHubPullRequestFacts = _create_pull_request_with_bounded_recovery(
                pool,
                github,
                user_token_resolver,
                credential=credential,
                profile_id=command.profile_id,
                route=route,
                owner_login=preflight_repository.owner_login,
                repository_name=preflight_repository.name,
                head_ref=canonical_branch,
                base_ref=command.base_ref,
                title=command.title,
                body=command.body,
            )
        except GitHubPullRequestExistsError as error:
            # GitHub reports an open PR already exists for the head/base
            # while OpenOrc holds no canonical record: v1 never adopts an
            # externally created PR — an explicit conflict, never a silent
            # adoption and never a retry. The refusal is this invocation's
            # positively attributed non-adoption evidence (issue #511).
            raise _with_effect_evidence(
                ConflictError(
                    "a pull request already exists for the canonical branch and base; "
                    "external pull requests are never adopted"
                ),
                _NON_ADOPTION_EFFECT_EVIDENCE,
            ) from error
        except _GITHUB_READ_ERRORS as error:
            # The user-authenticated create's own classification (issue
            # #143): honest about the accountable Profile's user credential,
            # never dressed up as a routed-installation credential failure.
            # The create call was attempted, so outcome uncertainty is the
            # create's own (issue #511).
            outcome = _translate_user_write_outcome(error)
            raise _with_effect_evidence(
                outcome,
                _CREATE_UNCERTAIN_EFFECT_EVIDENCE
                if isinstance(outcome, ExternalOperationUncertainError)
                else _PRE_CREATE_EFFECT_EVIDENCE,
            ) from error
        except ApplicationError as error:
            # A credential-recovery failure inside the create attempt is a
            # known pre-create refusal of this attempt (issue #511): the
            # provider did not perform the create.
            _with_effect_evidence(error, _PRE_CREATE_EFFECT_EVIDENCE)
            raise
        # --- Phase 4: immediate authoritative reconciliation of the created
        # PR (external, no transaction; compared to the same authorized
        # head). Once the create returned known success, a KNOWN failure of
        # this mandatory reconciliation is no longer an ordinary read
        # failure: the external side effect exists, so it is the typed
        # reconciliation-required condition — never an automatic second
        # create and never a denial of the known creation. ---
        try:
            observation = _reobserve_created_pull_request(
                github,
                github_installation_id=route.github_installation_id,
                github_repository_id=route.repository.identity.github_repository_id,
                pull_number=created_facts.pull_number,
            )
        except (
            GitHubAuthenticationRejectedError,
            GitHubAuthorizationRejectedError,
            GitHubRateLimitedError,
            GitHubRequestRejectedError,
        ) as error:
            raise _with_effect_evidence(
                ExternalOperationReconciliationRequiredError(
                    "the authoritative reconciliation of the created pull request failed as a "
                    "known provider condition; the created PR is un-reconciled and "
                    "authoritative reconciliation is required"
                ),
                _known_creation_effect_evidence(created_facts),
            ) from error
        except _GITHUB_READ_ERRORS as error:
            raise _with_effect_evidence(
                _translate_github_outcome(error),
                _known_creation_effect_evidence(created_facts),
            ) from error
        if observation.github_pr_id != created_facts.github_pr_id:
            # The re-read does not bind to the created PR's stable identity:
            # an uninterpretable reconciliation, never an accepted fact. The
            # confirmed returned identity is preserved on the evidence
            # (issue #511) — never discarded with the failed read.
            raise _with_effect_evidence(
                ExternalOperationUncertainError(
                    "the authoritative re-read of the created pull request does not bind "
                    "to the created identity"
                ),
                _known_creation_effect_evidence(created_facts),
            )
        # --- Phase 5: durable persistence + currentness recheck (one short
        # write transaction) ---
        try:
            write_result = _persist_created_pull_request(
                pool,
                workspace_id=command.workspace_id,
                task_id=command.task_id,
                repository_id=task.repository_id,
                read_installation_id=route.installation_id,
                expected_state_token=command.state_token,
                observation=observation,
            )
        except ExternalOperationRecoveryRequiredError as error:
            # The known creation's confirmed identity is preserved on the
            # typed recovery-required failure (issue #511).
            _with_effect_evidence(error, _known_creation_effect_evidence(created_facts))
            raise
        if write_result.authority_stale:
            # The authority context moved on during the external calls —
            # the created PR is preserved and persisted, but the result is
            # distinctly stale and can never be mistaken for review-safe
            # success. The workflow layer owns the recovery decision.
            return TaskPullRequestPublication(
                outcome=TaskPullRequestPublicationOutcome.POST_CREATE_AUTHORITY_STALE,
                pull_request=write_result.pull_request,
            )
        if observation.head_sha != command.authorized_head_sha:
            # The authorized head raced after preflight but before the
            # create took effect: the created PR is preserved and persisted
            # with its authoritative facts; the result is distinctly stale
            # and never review-safe.
            return TaskPullRequestPublication(
                outcome=TaskPullRequestPublicationOutcome.POST_CREATE_HEAD_MISMATCH,
                pull_request=write_result.pull_request,
            )
        return TaskPullRequestPublication(
            outcome=TaskPullRequestPublicationOutcome.PUBLISHED,
            pull_request=write_result.pull_request,
        )
