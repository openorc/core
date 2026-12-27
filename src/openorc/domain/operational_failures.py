"""Operational-failure disposition domain models (F4, issue #251).

The stable typed vocabulary and durable facts of the Level 2
operational-failure disposition: one failure episode per original durable
logical operation/attempt identity, at most three durably authorized
automatic additional attempts with persisted exponential-backoff due times,
and the episode's terminal escalation disposition referencing the exact
exceptional TaskBlock (#258) that blocked the Task.

- ``OperationalFailureCode`` is the stable machine-readable error-code
  vocabulary the triage service classifies on. Its members mirror the
  existing concrete error taxonomies as inputs to a small explicit
  classification — the normalized Agent Runtime adapter taxonomy (#67) and
  the external-operation application errors — plus the mandatory ``unknown``
  fallback. It is deliberately not an error catalogue: no member is inferred
  from exception-message text, queue status, raw provider HTTP errors, or a
  caller-supplied retryable assertion.
- ``FailureEffectEvidence`` is the classified outcome/effect evidence class
  of one failure report: a positively proven pre-effect non-application is
  the only evidence that can ever support a safe automatic retry, and only
  together with an operation whose concrete semantics prove repeat safety;
  uncertainty is neither success nor known failure.
- ``OriginalAttemptKind`` names the existing durable identity family a
  failure episode roots at (an F2 runtime-send claim, the E1b planning
  bootstrap claim token, the E3a reserved ReviewIteration, the E6/E9
  Execution row, an owner-control intent, or — F5d (issue #267) — the
  approved exact-head ``MERGE_DECISION`` OwnerGate, whose UUID is the
  original durable merge-operation identity). A Task state token, a mutable
  phase, or a bare PR number is never an episode root.
- Operation families reuse the F2 pending-interaction operation vocabulary
  (the closed set of the automated workflow's claimed consequential
  interactions) plus — from F5d (issue #267) — the one explicit exact-head
  GitHub merge family (:class:`GitHubMergeOperation`), — from F5f (issue
  #269) — the one explicit exact-head PR-authorization presentation family
  (:class:`PRAuthorizationPresentationOperation`), and — from issue #336 —
  the one explicit exact-plan implementation-authorization presentation
  family (:class:`ImplementationAuthorizationPresentationOperation`). A
  merge is never mislabeled as a pending agent-runtime interaction, and no
  further parallel vocabulary exists. The PR-authorization presentation
  family roots its episodes at the existing successful E6 ``Execution`` UUID
  (``OriginalAttemptKind.EXECUTION``) — never labelling that execution
  failed; the execution is the durable identity/currentness root and the
  family carries the presentation semantics. The implementation-authorization
  presentation family roots its episodes at the finalized ACCEPTED planning
  ``ReviewIteration`` the exact-plan gate presents from
  (``OriginalAttemptKind.REVIEW_ITERATION``) — the decision's committed
  acceptance is the durable identity/currentness root.
- ``OperationalFailureEpisode`` carries the episode's scope, family, original
  identity, canonical safe subject, and its terminal escalation disposition:
  ``escalated_task_block_id`` references the exact unresolved TaskBlock the
  F3 exceptional blocking service installed, is set exactly once, and is
  never cleared. A disposed episode is disposed history even after the
  block is later resolved.
- ``OperationalFailureAttempt`` is one durably authorized automatic
  additional attempt: its own UUID, the 1..3 ordinal within its episode,
  the exact failed attempt it succeeds, the classified error code, and the
  persisted UTC ``not_before`` instant. ``consumed_at`` (F5d) is the set-once
  consumption stamp an execution seam writes atomically before an outbound
  effect that is not an Execution — only the failure of a consumed attempt
  may be reported to its episode. Attempts are forward-only history for
  replay prevention and later consumption; they are never rewritten.

This module carries transport-independent validation only. It performs no
disposition decisions, no retry policy, and no Task state transitions.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Final
from uuid import UUID

from openorc.domain.intents import canonical_intent_outcome
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation

__all__ = [
    "FailureEffectEvidence",
    "GitHubMergeOperation",
    "OperationalFailureAttempt",
    "OperationalFailureAttemptKind",
    "OperationalFailureCode",
    "OperationalFailureDomainError",
    "OperationalFailureEpisode",
    "OperationalFailureFamily",
    "OperationalFailureSourceKind",
    "OriginalAttemptKind",
    "OutstandingAuthorizedRetryAttempt",
    "ImplementationAuthorizationPresentationOperation",
    "PRAuthorizationPresentationOperation",
    "canonical_bounded_failure_context",
    "canonical_failure_subject",
    "operational_failure_attempt_field_names",
    "operational_failure_episode_field_names",
    "operational_failure_family_from_value",
]


class OperationalFailureDomainError(Exception):
    """Raised when an operational-failure domain invariant is violated."""


class OperationalFailureCode(StrEnum):
    """The stable machine-readable failure-code vocabulary.

    Exactly the concrete taxonomy classes the Level 1 paths produce, plus
    the stable fallback. Every member escalates unless the triage service's
    explicit eligibility matrix says otherwise; the vocabulary itself decides
    nothing.
    """

    RUNTIME_UNAVAILABLE = "runtime_unavailable"
    RUNTIME_TIMEOUT = "runtime_timeout"
    RUNTIME_DELIVERY_UNCERTAIN = "runtime_delivery_uncertain"
    RUNTIME_TRANSPORT = "runtime_transport"
    RUNTIME_PROTOCOL = "runtime_protocol"
    AGENT_SESSION_LOST = "agent_session_lost"
    RUNTIME_CONFIGURATION_REJECTED = "runtime_configuration_rejected"
    EXTERNAL_OPERATION_FAILED = "external_operation_failed"
    EXTERNAL_OPERATION_UNCERTAIN = "external_operation_uncertain"
    EXTERNAL_OPERATION_REJECTED = "external_operation_rejected"
    # F5d (issue #267): the classified transient network/transport failure of
    # an external mutation — derived type-only from the concrete adapter
    # taxonomy's recognized transient transport subtype, never from provider
    # prose, HTTP status guessing, or a caller-supplied retryable flag. It is
    # the one retry-eligible code of the exact-head merge family; every other
    # code escalates unless a family's explicit eligibility admits it.
    EXTERNAL_TRANSPORT_UNAVAILABLE = "external_transport_unavailable"
    UNKNOWN = "unknown"


class FailureEffectEvidence(StrEnum):
    """The classified outcome/effect evidence class of one failure report.

    ``PRE_EFFECT_NOT_APPLIED`` is positive proof the operation failed before
    any effect; it is the only evidence that can support a safe automatic
    retry, and only for an operation whose concrete semantics independently
    prove repeat safety. ``EFFECT_UNCLASSIFIED`` is uncertainty. A known
    non-success without positive pre-effect proof is ``KNOWN_FAILED`` —
    never a safe-retry classification by itself.
    """

    PRE_EFFECT_NOT_APPLIED = "pre_effect_not_applied"
    EFFECT_UNCLASSIFIED = "effect_unclassified"
    KNOWN_FAILED = "known_failed"


class OperationalFailureSourceKind(StrEnum):
    """Which attempt a failure report is about.

    ``ORIGINAL`` reports the episode's root logical attempt;
    ``PRIOR_AUTHORIZED`` reports one of the episode's durably authorized
    additional attempts after it was actually executed;
    ``RESPONSE_CORRECTION`` (issue #580) reports the outcome of the
    episode's durably authorized one-shot corrective response run — its
    address is the corrective attempt row's own identity, and its durable
    proof is that consumed attempt together with the state of its bound
    corrective detached-turn receipt (settled failure, refused,
    claimed-uncertain, or provably receipt-less), never a fabricated
    settlement.
    """

    ORIGINAL = "original"
    PRIOR_AUTHORIZED = "prior_authorized"
    RESPONSE_CORRECTION = "response_correction"


# The corrective attempt's closed terminal-resolution vocabulary (issue
# #580): safe classified labels only, never exception text or provider
# material.
_CORRECTION_RESOLUTION_REFUSED: Final[str] = "refused"
_CORRECTION_RESOLUTION_STALE: Final[str] = "stale_subject"
_CORRECTION_RESOLUTION_UNCERTAIN: Final[str] = "uncertain_delivery"
_CORRECTION_RESOLUTION_FAILED: Final[str] = "failed"
_CORRECTION_RESOLUTION_KINDS: Final[frozenset[str]] = frozenset(
    {
        _CORRECTION_RESOLUTION_REFUSED,
        _CORRECTION_RESOLUTION_STALE,
        _CORRECTION_RESOLUTION_UNCERTAIN,
        _CORRECTION_RESOLUTION_FAILED,
    }
)


class OperationalFailureAttemptKind(StrEnum):
    """The closed vocabulary of durably authorized additional attempts.

    ``RETRY`` is the established bounded safe retry of the same operation
    prompt; ``RESPONSE_CORRECTION`` (issue #580) is the one-shot corrective
    response run Level 2 authorizes for an attributable invalid formal
    response on a planning or review family. The discriminator keeps the
    two authorization flavors distinct in the shared attempts store: a
    correction is never a retry candidate, never consumes the retry
    budget, and is authorized at most once per episode.
    """

    RETRY = "retry"
    RESPONSE_CORRECTION = "response_correction"


class OriginalAttemptKind(StrEnum):
    """The closed vocabulary of durable identities a failure episode roots at.

    Every member is an existing durable claim/attempt identity with its own
    uniqueness; ``owner_control_intent`` is retained for the E10 intent
    identities although no v1 operation family pairs with it yet.
    """

    RUNTIME_SEND_CLAIM = "runtime_send_claim"
    PLANNING_BOOTSTRAP_CLAIM = "planning_bootstrap_claim"
    REVIEW_ITERATION = "review_iteration"
    EXECUTION = "execution"
    OWNER_CONTROL_INTENT = "owner_control_intent"
    # F5d (issue #267): the existing approved exact-head MERGE_DECISION
    # OwnerGate — its UUID is the original durable merge-operation identity
    # one merge episode roots at. The gate is resolved history at merge time;
    # the episode never re-approves, mutates, or replaces it.
    MERGE_DECISION_GATE = "merge_decision_gate"
    # Detached Owner ↔ Reviewer discussion (issue #339): the gate-bound
    # discussion identity. The receipt's ``original_attempt_id`` is the exact
    # pending current OwnerGate UUID the conversation is admitted at — the
    # gate is the durable discussion subject, never an approved decision and
    # never a claim the discussion invents. The gate-bound kind deliberately
    # roots at no Execution, no interrupt intent, and no one-shot automated
    # attempt.
    OWNER_GATE_DISCUSSION = "owner_gate_discussion"
    # Detached terminal cleanup (issue #344): the existing Task-scoped
    # terminal cleanup one-shot fact. The receipt's ``original_attempt_id``
    # is the exact terminalized Task UUID, with the claim's committed
    # timestamp and the Task's terminal commitment re-proven at correlation
    # time — cleanup invents no Execution, bootstrap claim, or control
    # intent, and no parallel effect ledger exists beside the Task row's
    # ``cleanup_send_claimed_at``/``cleanup_send_settled_at`` evidence pair.
    TERMINAL_CLEANUP_CLAIM = "terminal_cleanup_claim"


class GitHubMergeOperation(StrEnum):
    """The closed vocabulary of exact-head GitHub merge operation families (F5d).

    A deliberate, single-member extension of the Level 2 operation families:
    the Owner-authorized exact-head merge request over one canonical
    TaskPullRequest. It is deliberately NOT a member of the F2
    pending-interaction runtime vocabulary — a merge is an Owner-accountable
    GitHub mutation, not an outstanding runtime interaction — and it carries
    its own original durable identity kind (the approved ``MERGE_DECISION``
    gate UUID). The Level 2 repeat-safety proof is structural: the merge
    request is guarded by GitHub's documented expected-head parameter and the
    canonical PR's single merged state, so a reconciled open/unmerged
    same-head observation plus a classified transient transport failure is
    the one retry-eligible classification this family admits.
    """

    EXACT_HEAD_MERGE = "exact_head_merge"


class ImplementationAuthorizationPresentationOperation(StrEnum):
    """The closed vocabulary of exact-plan implementation-authorization
    presentation operation families (issue #336).

    A deliberate, single-member extension of the Level 2 operation families:
    the OpenOrc-authorized presentation of the exact-plan
    ``IMPLEMENTATION_AUTHORIZATION`` OwnerGate after a durably finalized
    ACCEPTED planning review. It is deliberately NOT a member of the F2
    pending-interaction runtime vocabulary — the presentation performs no
    agent-runtime interaction — and it carries its own durable identity root:
    the episode roots at the finalized ACCEPTED planning ``ReviewIteration``
    the gate presents from under ``OriginalAttemptKind.REVIEW_ITERATION`` —
    the decision's committed acceptance is the identity/currentness root,
    and the pre-gate Task state is the repeat-safety proof (the
    presentation's single durable effect installs the gate and rotates the
    token, so a still-``planning`` no-current-gate Task proves the effect
    never applied).
    """

    EXACT_PLAN_IMPLEMENTATION_AUTHORIZATION_PRESENTATION = (
        "exact_plan_implementation_authorization_presentation"
    )


class PRAuthorizationPresentationOperation(StrEnum):
    """The closed vocabulary of exact-head PR-authorization presentation
    operation families (F5f, issue #269).

    A deliberate, single-member extension of the Level 2 operation families:
    the OpenOrc-authorized presentation of the exact-head
    ``PR_AUTHORIZATION`` OwnerGate after a durably finalized successful
    implementation (E7). It is deliberately NOT a member of the F2
    pending-interaction runtime vocabulary — the presentation performs no
    agent-runtime interaction — and it carries its own durable identity root:
    the episode roots at the existing successful E6 ``Execution`` UUID under
    ``OriginalAttemptKind.EXECUTION``, never labelling that execution failed
    (the execution-status disjointness — E6-family episodes root only at
    FAILED executions, this family only at SUCCEEDED ones — keeps the
    episode uniqueness collision-free). The Level 2 repeat-safety proof is
    structural: the presentation commits exactly one durable effect (the
    guarded final composed transaction whose Task-token rotation is
    observable), so a still-current recorded token proves the effect never
    applied, and the guarded re-presentation can never duplicate a branch
    bind or a gate.
    """

    EXACT_HEAD_PR_AUTHORIZATION_PRESENTATION = "exact_head_pr_authorization_presentation"


OperationalFailureFamily = (
    PendingTaskRuntimeInteractionOperation
    | GitHubMergeOperation
    | PRAuthorizationPresentationOperation
    | ImplementationAuthorizationPresentationOperation
)
"""The closed union of Level 2 operation-family vocabularies (F5f, issue #269)."""


def operational_failure_family_from_value(
    value: str,
) -> (
    PendingTaskRuntimeInteractionOperation
    | GitHubMergeOperation
    | PRAuthorizationPresentationOperation
    | ImplementationAuthorizationPresentationOperation
):
    """Resolve one stored operation-family value to its closed-vocabulary member."""
    try:
        return PendingTaskRuntimeInteractionOperation(value)
    except ValueError:
        pass
    try:
        return GitHubMergeOperation(value)
    except ValueError:
        pass
    try:
        return PRAuthorizationPresentationOperation(value)
    except ValueError:
        pass
    try:
        return ImplementationAuthorizationPresentationOperation(value)
    except ValueError as error:
        raise OperationalFailureDomainError(
            "the operation family value is not a member of the closed vocabulary"
        ) from error


# The bounded diagnostic context: a canonical JSON object (string keys at
# every level, JSON-representable values only) with explicit size bounds so
# no caller can smuggle unbounded or raw provider content into a TaskBlock
# context or telemetry.
_MAX_CONTEXT_KEYS = 16
_MAX_CONTEXT_DEPTH = 3
_MAX_CONTEXT_JSON_CHARS = 4096


def _canonical_bounded_value(value: object, depth: int) -> object:
    if isinstance(value, Mapping):
        if depth > _MAX_CONTEXT_DEPTH:
            raise OperationalFailureDomainError(
                "operational-failure context exceeds the maximum nesting depth"
            )
        if len(value) > _MAX_CONTEXT_KEYS:
            raise OperationalFailureDomainError(
                "operational-failure context exceeds the maximum mapping size"
            )
        canonical: dict[str, object] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise OperationalFailureDomainError(
                    "operational-failure context keys must be strings at every level"
                )
            canonical[key] = _canonical_bounded_value(item, depth + 1)
        return canonical
    if isinstance(value, (list, tuple)):
        if len(value) > _MAX_CONTEXT_KEYS:
            raise OperationalFailureDomainError(
                "operational-failure context exceeds the maximum sequence size"
            )
        return [_canonical_bounded_value(item, depth + 1) for item in value]
    if isinstance(value, (str, bool, int, float)) or value is None:
        if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
            raise OperationalFailureDomainError(
                "operational-failure context must be canonical JSON; NaN and Infinity are not JSON"
            )
        return value
    raise OperationalFailureDomainError(
        "operational-failure context values must be JSON-representable "
        f"(mapping, sequence, string, number, boolean, or null); got {type(value).__name__}"
    )


def _plain(value: object) -> object:
    """Return the plain (non-proxy) form for JSON size measurement."""
    if isinstance(value, MappingProxyType):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return value


def canonical_bounded_failure_context(value: object) -> Mapping[str, object]:
    """Canonicalize one bounded, sanitized diagnostic context object.

    The canonical JSON-object discipline of every durable context, plus
    explicit bounds on nesting depth, per-mapping/sequence size, and total
    serialized size. Raw provider messages, exception text, secrets, and
    prompt or transcript bodies have no place here; the bounds keep even
    well-intentioned diagnostic facts bounded.
    """
    if not isinstance(value, Mapping):
        raise OperationalFailureDomainError("operational-failure context must be a mapping")
    canonical = _canonical_bounded_value(value, 0)
    serialized = json.dumps(_plain(canonical), allow_nan=False, separators=(",", ":"))
    if len(serialized) > _MAX_CONTEXT_JSON_CHARS:
        raise OperationalFailureDomainError(
            "operational-failure context exceeds the maximum serialized size"
        )
    return MappingProxyType(canonical)  # type: ignore[arg-type]


def canonical_failure_subject(value: object) -> Mapping[str, object]:
    """Canonicalize one failure episode's safe subject mapping.

    The same canonical JSON-object semantics as the other domain JSON
    containers: string keys at every level, JSON-representable values only,
    sequences normalized to lists. The subject carries stable identifiers
    only — never prompts, plan or review content, outcomes, credentials, or
    raw diagnostic payloads.
    """
    try:
        return canonical_intent_outcome(value)
    except ValueError as error:
        raise OperationalFailureDomainError(str(error)) from error


def _require_uuid(value: object, name: str, *, nullable: bool = False) -> None:
    if value is None and nullable:
        return
    if not isinstance(value, UUID):
        raise OperationalFailureDomainError(f"operational-failure {name} must be a UUID")


def _require_instant(value: object, name: str, *, nullable: bool = False) -> None:
    if value is None and nullable:
        return
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise OperationalFailureDomainError(
            f"operational-failure {name} must be a timezone-aware datetime"
        )


@dataclass(frozen=True, slots=True)
class OperationalFailureEpisode:
    """One failure episode rooted at one original durable attempt identity.

    ``subject`` is the canonical safe-identifier mapping of the exact
    workflow subject the operation addresses. ``escalated_task_block_id`` is
    the terminal disposition: NULL while the episode has outstanding
    authorized attempts or awaits its first disposition, and the exact
    TaskBlock id once the episode escalated through the exceptional blocking
    service — set exactly once, never cleared.
    """

    id: UUID
    workspace_id: UUID
    task_id: UUID
    operation_family: (
        PendingTaskRuntimeInteractionOperation
        | GitHubMergeOperation
        | PRAuthorizationPresentationOperation
        | ImplementationAuthorizationPresentationOperation
    )
    original_attempt_kind: OriginalAttemptKind
    original_attempt_id: UUID
    subject: Mapping[str, object]
    escalated_task_block_id: UUID | None
    created_at: datetime

    def __post_init__(self) -> None:
        for name in ("id", "workspace_id", "task_id", "original_attempt_id"):
            _require_uuid(getattr(self, name), name)
        _require_uuid(self.escalated_task_block_id, "escalated_task_block_id", nullable=True)
        if not isinstance(
            self.operation_family,
            (
                PendingTaskRuntimeInteractionOperation,
                GitHubMergeOperation,
                PRAuthorizationPresentationOperation,
                ImplementationAuthorizationPresentationOperation,
            ),
        ):
            raise OperationalFailureDomainError(
                "OperationalFailureEpisode.operation_family must be a "
                "PendingTaskRuntimeInteractionOperation, a GitHubMergeOperation, "
                "a PRAuthorizationPresentationOperation, or an "
                "ImplementationAuthorizationPresentationOperation"
            )
        if not isinstance(self.original_attempt_kind, OriginalAttemptKind):
            raise OperationalFailureDomainError(
                "OperationalFailureEpisode.original_attempt_kind must be an OriginalAttemptKind"
            )
        if not isinstance(self.subject, Mapping):
            raise OperationalFailureDomainError(
                "OperationalFailureEpisode.subject must be a mapping"
            )
        object.__setattr__(self, "subject", canonical_failure_subject(self.subject))
        _require_instant(self.created_at, "created_at")


@dataclass(frozen=True, slots=True)
class OperationalFailureAttempt:
    """One durably authorized automatic additional attempt.

    ``ordinal`` is the 1..3 position within the episode's three-attempt
    budget; ``not_before`` is the persisted exponential-backoff due instant
    computed at authorization. The ``source`` pair names the exact failed
    attempt this row succeeds — the episode's original identity for the
    first additional attempt, or a prior authorized attempt row afterwards.
    ``consumed_at`` (F5d) is the set-once instant an execution seam stamped
    atomically before the outbound effect it ran; ``NULL`` means the
    authorization has not been executed.
    """

    id: UUID
    workspace_id: UUID
    task_id: UUID
    episode_id: UUID
    ordinal: int
    source_kind: OperationalFailureSourceKind
    source_attempt_id: UUID
    error_code: OperationalFailureCode
    not_before: datetime
    resulting_execution_id: UUID | None
    consumed_at: datetime | None
    created_at: datetime
    # The authorization flavor (issue #580): defaults to the established
    # retry flavor so pre-#580 rows and every retry construction are
    # unchanged; the corrective flavor is set explicitly at authorization.
    attempt_kind: OperationalFailureAttemptKind = OperationalFailureAttemptKind.RETRY
    # The corrective attempt's set-once terminal outcome stamps (issue
    # #580), written together: refused, stale_subject, uncertain_delivery,
    # or failed. Retry-flavored attempts never carry them; the uncertain
    # and failed forms require the consumption stamp the executing seam
    # wrote before the send.
    resolved_kind: str | None = None
    resolved_at: datetime | None = None

    def __post_init__(self) -> None:
        for name in ("id", "workspace_id", "task_id", "episode_id", "source_attempt_id"):
            _require_uuid(getattr(self, name), name)
        _require_uuid(self.resulting_execution_id, "resulting_execution_id", nullable=True)
        _require_instant(self.consumed_at, "consumed_at", nullable=True)
        if (
            isinstance(self.ordinal, bool)
            or not isinstance(self.ordinal, int)
            or not (1 <= self.ordinal <= 3)
        ):
            raise OperationalFailureDomainError(
                "OperationalFailureAttempt.ordinal must be an integer between 1 and 3"
            )
        if not isinstance(self.source_kind, OperationalFailureSourceKind):
            raise OperationalFailureDomainError(
                "OperationalFailureAttempt.source_kind must be an OperationalFailureSourceKind"
            )
        if not isinstance(self.attempt_kind, OperationalFailureAttemptKind):
            raise OperationalFailureDomainError(
                "OperationalFailureAttempt.attempt_kind must be an OperationalFailureAttemptKind"
            )
        if not isinstance(self.error_code, OperationalFailureCode):
            raise OperationalFailureDomainError(
                "OperationalFailureAttempt.error_code must be an OperationalFailureCode"
            )
        _require_instant(self.not_before, "not_before")
        _require_instant(self.created_at, "created_at")
        if self.attempt_kind is OperationalFailureAttemptKind.RETRY:
            if self.resolved_kind is not None or self.resolved_at is not None:
                raise OperationalFailureDomainError(
                    "a retry-flavored attempt carries no corrective resolution"
                )
        else:
            if (self.resolved_kind is None) != (self.resolved_at is None):
                raise OperationalFailureDomainError(
                    "a corrective attempt's resolution kind and instant are written together"
                )
            if self.resolved_kind is not None:
                if self.resolved_kind not in _CORRECTION_RESOLUTION_KINDS:
                    raise OperationalFailureDomainError(
                        "OperationalFailureAttempt.resolved_kind must be a corrective "
                        "resolution vocabulary member"
                    )
                if (
                    self.resolved_kind
                    in (
                        _CORRECTION_RESOLUTION_UNCERTAIN,
                        _CORRECTION_RESOLUTION_FAILED,
                    )
                    and self.consumed_at is None
                ):
                    raise OperationalFailureDomainError(
                        "a delivery-consequential corrective resolution requires its "
                        "consumption stamp"
                    )
        _require_instant(self.resolved_at, "resolved_at", nullable=True)


def operational_failure_episode_field_names() -> frozenset[str]:
    """Return the exact field set an OperationalFailureEpisode exposes."""
    return frozenset(field.name for field in fields(OperationalFailureEpisode))


def operational_failure_attempt_field_names() -> frozenset[str]:
    """Return the exact field set an OperationalFailureAttempt exposes."""
    return frozenset(field.name for field in fields(OperationalFailureAttempt))


@dataclass(frozen=True, slots=True)
class OutstandingAuthorizedRetryAttempt:
    """One still-outstanding authorized retry attempt candidate (F12, #316).

    The narrow startup-recovery read model: the latest authorized attempt of
    one non-escalated episode in a supported retry family, together with the
    family that selects its executing operation kind. It carries no workflow
    authority and no subject copy of its own — the executing service re-derives
    every subject and re-proves due time, currentness, and effect safety from
    committed state. Enumeration is an invitation to revalidate, never an
    authorization to replay.
    """

    attempt_id: UUID
    workspace_id: UUID
    task_id: UUID
    episode_id: UUID
    ordinal: int
    operation_family: OperationalFailureFamily
    not_before: datetime

    def __post_init__(self) -> None:
        for name in ("attempt_id", "workspace_id", "task_id", "episode_id"):
            _require_uuid(getattr(self, name), name)
        if (
            isinstance(self.ordinal, bool)
            or not isinstance(self.ordinal, int)
            or not (1 <= self.ordinal <= 3)
        ):
            raise OperationalFailureDomainError(
                "OutstandingAuthorizedRetryAttempt.ordinal must be an integer between 1 and 3"
            )
        if not isinstance(
            self.operation_family,
            (
                PendingTaskRuntimeInteractionOperation,
                GitHubMergeOperation,
                PRAuthorizationPresentationOperation,
                ImplementationAuthorizationPresentationOperation,
            ),
        ):
            raise OperationalFailureDomainError(
                "OutstandingAuthorizedRetryAttempt.operation_family must be a "
                "PendingTaskRuntimeInteractionOperation, a GitHubMergeOperation, "
                "a PRAuthorizationPresentationOperation, or an "
                "ImplementationAuthorizationPresentationOperation"
            )
        _require_instant(self.not_before, "not_before")
