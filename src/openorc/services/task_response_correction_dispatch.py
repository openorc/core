"""The Level 2 one-shot corrective-response dispatch execution (issue #580).

The executing F1 seam of a committed ``CORRECTION_AUTHORIZED`` Level 2
disposition: exactly one new asynchronous run of the same authorized Task,
native session, exact subject, and logical operation whose planning/review
turn's formal response failed the shared formal contract. The run is not an
interrupted-turn Resume, replay, replacement session, or new semantic
attempt: it sends the exact canonical ``revise_response`` control asset to
the still-bound role session and its valid formal result settles the
ORIGINAL logical attempt through the existing detached settlement routing.

The execution re-proves everything under the Task row lock before any effect
and consumes the authorization one-shot (set-once ``consumed_at`` CAS): the
Task must be current and unblocked, carry no current Owner gate, hold no
unsettled stop intent, and the original attempt must still be outstanding,
not superseded, and addressing the exact current subject. A stale reproof
resolves the attempt ``stale_subject`` — no send, no block, no claim write:
newer authority owns the Task. A current conclusive reproof failure (a
durably lost role binding) resolves the attempt ``refused``, records the
original claim's truthful terminal ``known_failed`` accounting (the original
run ended invalid and no correction can still run — never a
``known_nondelivery`` write, which would falsify the original turn's effect
evidence), and reports the receipt-less Level 2 form, which escalates.

Every boundary after the committed receipt is evidence-truthful: a proven
pre-effect refusal refuses the receipt, resolves the attempt ``refused``,
records the original claim's terminal accounting, and reports the refused
form; an uncertain admission leaves the receipt conservatively claimed,
resolves the attempt ``uncertain_delivery``, and reports the
``RUNTIME_DELIVERY_UNCERTAIN`` form — the turn may be running, so the
original claim stays claimed and nothing is ever resent. The claimed receipt
serially attributes the run's eventual terminal observation, whose
settlement follows the ordinary currentness rules.

No database transaction is ever held across an external call, and no prompt,
response, transcript, or exception text is ever persisted: the reports carry
only safe classified identifiers and tokens.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final, cast
from uuid import UUID

from openorc.adapters.agent_runtime.detached import AgentTurnAdmission
from openorc.adapters.agent_runtime.errors import (
    AgentRuntimeError,
    AgentRuntimeUncertainOutcomeError,
)
from openorc.domain.connections import WorkflowRole
from openorc.domain.detached_turns import TaskDetachedTurnReceipt
from openorc.domain.operational_failures import (
    FailureEffectEvidence,
    OperationalFailureAttempt,
    OperationalFailureAttemptKind,
    OperationalFailureCode,
    OperationalFailureSourceKind,
    OriginalAttemptKind,
    canonical_failure_subject,
)
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.send_claims import TaskRuntimeSendClaimStatus
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.domain.tasks import TaskStatus
from openorc.observability import annotate_span, application_span
from openorc.persistence import intents as intent_records
from openorc.persistence import operational_failures as failure_records
from openorc.persistence import reviews as review_iteration_records
from openorc.persistence import send_claims as send_claim_records
from openorc.persistence import sessions as session_records
from openorc.persistence import tasks as task_records
from openorc.persistence.pool import DatabasePool
from openorc.persistence.pull_requests import get_task_pull_request_for_task
from openorc.protocol.controls_assets import (
    REVISE_RESPONSE_CONTROL_ASSET,
    control_asset_text,
)
from openorc.protocol.models import PLAN_RESULT_FAMILY, REVIEW_RESULT_FAMILY
from openorc.services import event_coordination
from openorc.services.errors import NotFoundError
from openorc.services.task_detached_turn_correlation import (
    attach_acknowledged_turn,
    record_task_detached_turn_receipt,
)
from openorc.services.task_operational_failure_triage import (
    OperationalFailureOperation,
    OperationalFailureReport,
    triage_operational_failure,
)
from openorc.services.transaction_composition import composed_transaction

logger = logging.getLogger(__name__)

__all__ = ["execute_response_correction"]

_TRACER_SCOPE: Final[str] = "openorc.services.task_response_correction_dispatch"
_SPAN_NAME: Final[str] = "task_response_correction_dispatch.execute"

_OPENORC_ACTOR: Final[event_coordination.WorkflowActorContext] = (
    event_coordination.WorkflowActorContext(event_coordination.WorkflowEventActor.OPENORC, None)
)

# The safe classified resolution kinds of the corrective attempt's set-once
# terminal outcome (the migration's CHECK vocabulary).
_RESOLUTION_REFUSED: Final[str] = "refused"
_RESOLUTION_STALE: Final[str] = "stale_subject"
_RESOLUTION_UNCERTAIN: Final[str] = "uncertain_delivery"

# The canonical corrective message: the exact packaged control asset text,
# sent verbatim — never the original operation prompt or schema, never
# error-specific diagnostic prose.
_CORRECTION_MESSAGE: Final[str] = control_asset_text(REVISE_RESPONSE_CONTROL_ASSET)

# The runtime attachment factory shape the dispatch services use: one
# context-manager-per-call lease of the role runtime adapter.
RuntimeAttachmentFactory = Callable[[], AbstractContextManager]

# The in-scope families of the one-shot corrective disposition (issue #580)
# and the corrective attempt kind these seams operate on.
_CORRECTION_FAMILIES: Final[frozenset[PendingTaskRuntimeInteractionOperation]] = frozenset(
    {
        PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
        PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH,
        PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
    }
)
_ATTEMPT_CORRECTION_KIND = OperationalFailureAttemptKind.RESPONSE_CORRECTION


# --- the reproof/consumption composition ---------------------------------------


class _ConsumeOutcome(StrEnum):
    """The reproof's typed outcome."""

    CONSUMED = "consumed"
    CONSUMED_RACED = "consumed_raced"
    STALE_SUBJECT = "stale_subject"
    CURRENT_FAILURE = "current_failure"


@dataclass(frozen=True, slots=True)
class _CorrectionFacts:
    """The reproof's captured facts for the fallible boundary below."""

    outcome: _ConsumeOutcome
    attempt: OperationalFailureAttempt | None = None
    family: PendingTaskRuntimeInteractionOperation | None = None
    session_id: UUID | None = None
    connection_id: UUID | None = None
    external_session_id: str | None = None
    original_attempt_id: UUID | None = None
    original_attempt_kind: OriginalAttemptKind | None = None
    error_code: OperationalFailureCode | None = None


def _expected_review_status(plan_revision_id: UUID | None) -> TaskStatus:
    """The reviewer family's expected Task status for its iteration flavor."""
    return TaskStatus.PLANNING if plan_revision_id is not None else TaskStatus.REVIEWING


def _require_uuid(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise ValueError(f"the corrective dispatch requires a UUID {name}")


def _stale_resolution(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    correction_attempt_id: UUID,
) -> _CorrectionFacts:
    """Resolve a stale reproof set-once and send nothing (issue #580)."""
    failure_records.resolve_response_correction_attempt_outcome(
        transaction_pool,
        attempt_id=correction_attempt_id,
        task_id=task_id,
        workspace_id=workspace_id,
        resolved_kind=_RESOLUTION_STALE,
        resolved_at=datetime.now(UTC),
    )
    return _CorrectionFacts(_ConsumeOutcome.STALE_SUBJECT)


def _consume_and_reprove(
    transaction_pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    correction_attempt_id: UUID,
    expected_state_token: UUID,
    now: datetime,
) -> _CorrectionFacts:
    """Re-prove every durable fact under the Task lock and consume one-shot.

    The stale checks resolve the attempt ``stale_subject`` and send nothing:
    a moved-on state token, status, Owner gate, stop intent, or superseded
    subject means newer authority owns the Task — the old correction must
    neither send nor install a competing block. A current conclusive reproof
    failure (a durably lost role binding) resolves the attempt ``refused``
    and lets the caller account the original claim truthfully. A raced or
    already-terminal attempt is never re-executed.
    """
    # Deferred import: the shared exact-subject authority guards live in the
    # cancellation module, which transitively re-imports this seam's
    # dependencies — the established deferred-import pattern keeps the
    # graph acyclic.
    from openorc.services.task_cancellation import (  # noqa: PLC0415
        _review_iteration_addresses_current_subject,
        _send_claim_subject_superseded,
    )

    locked = task_records.get_task_for_update(transaction_pool, task_id=task_id)
    if locked is None or locked.workspace_id != workspace_id:
        raise NotFoundError("the requested corrective authorization is not available")
    task = locked
    if task.archived_at is not None or task.terminalization_outcome is not None:
        return _stale_resolution(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            correction_attempt_id=correction_attempt_id,
        )
    attempt = failure_records.get_operational_failure_attempt_for_update(
        transaction_pool, attempt_id=correction_attempt_id
    )
    if (
        attempt is None
        or attempt.workspace_id != workspace_id
        or attempt.task_id != task_id
        or attempt.attempt_kind is not _ATTEMPT_CORRECTION_KIND
        or attempt.consumed_at is not None
        or attempt.resolved_at is not None
    ):
        # Missing, out of scope, or already consumed/resolved: another
        # execution owns it — never a second send.
        return _CorrectionFacts(_ConsumeOutcome.CONSUMED_RACED)
    episode = failure_records.get_operational_failure_episode(
        transaction_pool, episode_id=attempt.episode_id
    )
    if (
        episode is None
        or episode.escalated_task_block_id is not None
        or episode.workspace_id != workspace_id
        or episode.task_id != task_id
        or episode.original_attempt_id != attempt.source_attempt_id
    ):
        return _CorrectionFacts(_ConsumeOutcome.CONSUMED_RACED)
    family = episode.operation_family
    if not isinstance(family, PendingTaskRuntimeInteractionOperation) or (
        family not in _CORRECTION_FAMILIES
    ):
        return _CorrectionFacts(_ConsumeOutcome.CONSUMED_RACED)

    def stale() -> _CorrectionFacts:
        return _stale_resolution(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            correction_attempt_id=correction_attempt_id,
        )

    # The Task currentness reproof: the family's expected coarse status, no
    # current Owner gate, and no unsettled stop intent — a moved-on fact is
    # stale, never a block against newer work.
    if (
        family is not PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
        and task.status is not TaskStatus.PLANNING
    ):
        return stale()
    if task.current_owner_gate_id is not None:
        return stale()
    if intent_records.list_unsettled_task_interrupt_intents(transaction_pool, task_id=task_id):
        return stale()

    if family is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW:
        iteration = review_iteration_records.get_review_iteration(
            transaction_pool, review_iteration_id=attempt.source_attempt_id
        )
        if (
            iteration is None
            or iteration.workspace_id != workspace_id
            or iteration.task_id != task_id
            or iteration.outcome is not None
        ):
            return stale()
        loop = review_iteration_records.get_review_loop(
            transaction_pool, review_loop_id=iteration.review_loop_id
        )
        pull_request = get_task_pull_request_for_task(transaction_pool, task_id=task_id)
        if loop is None or not _review_iteration_addresses_current_subject(
            task, loop=loop, iteration=iteration, pull_request=pull_request
        ):
            return stale()
        if task.status is not _expected_review_status(iteration.plan_revision_id):
            return stale()
        role = WorkflowRole.REVIEWER
        original_attempt_kind = OriginalAttemptKind.REVIEW_ITERATION
    else:
        claim = send_claim_records.get_task_runtime_send_claim_for_update(
            transaction_pool, claim_id=attempt.source_attempt_id
        )
        if (
            claim is None
            or claim.workspace_id != workspace_id
            or claim.task_id != task_id
            or claim.status is not TaskRuntimeSendClaimStatus.CLAIMED
            or claim.kind.value != family.value
            or _send_claim_subject_superseded(
                transaction_pool,
                task=task,
                claim=claim,
                pull_request=get_task_pull_request_for_task(transaction_pool, task_id=task_id),
            )
        ):
            return stale()
        role = WorkflowRole.PRODUCER
        original_attempt_kind = OriginalAttemptKind.RUNTIME_SEND_CLAIM

    binding = session_records.get_task_agent_session_for_update(
        transaction_pool, task_id=task_id, role=role
    )
    if binding is None:
        return stale()
    if binding.lifecycle_status in (
        TaskSessionLifecycleStatus.LOST,
        TaskSessionLifecycleStatus.ENDED,
    ):
        # A current, conclusively pre-effect failure: the durably terminal
        # binding can never serve the corrective run. The attempt resolves
        # ``refused`` here; the caller accounts the original claim and
        # reports the receipt-less Level 2 form.
        failure_records.resolve_response_correction_attempt_outcome(
            transaction_pool,
            attempt_id=attempt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            resolved_kind=_RESOLUTION_REFUSED,
            resolved_at=now,
        )
        return _CorrectionFacts(
            _ConsumeOutcome.CURRENT_FAILURE,
            attempt=attempt,
            family=family,
            original_attempt_id=attempt.source_attempt_id,
            original_attempt_kind=original_attempt_kind,
            error_code=OperationalFailureCode.AGENT_SESSION_LOST,
        )
    if binding.lifecycle_status is not TaskSessionLifecycleStatus.READY:
        return stale()
    consumed = failure_records.consume_operational_failure_attempt(
        transaction_pool,
        attempt_id=attempt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        consumed_at=now,
    )
    if consumed is None:  # pragma: no cover - locked unconsumed attempt consumes
        return _CorrectionFacts(_ConsumeOutcome.CONSUMED_RACED)
    return _CorrectionFacts(
        _ConsumeOutcome.CONSUMED,
        attempt=consumed,
        family=family,
        session_id=binding.id,
        connection_id=binding.connection_id,
        external_session_id=binding.external_session_id,
        original_attempt_id=attempt.source_attempt_id,
        original_attempt_kind=original_attempt_kind,
    )


# --- the fallible dispatch boundary --------------------------------------------


def _dispatch_corrective_turn(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    attempt: OperationalFailureAttempt,
    family: PendingTaskRuntimeInteractionOperation,
    session_id: UUID,
    connection_id: UUID,
    external_session_id: str | None,
    original_attempt_id: UUID,
    original_attempt_kind: OriginalAttemptKind,
    producer_runtime_factory: RuntimeAttachmentFactory,
    reviewer_runtime_factory: RuntimeAttachmentFactory,
    observation_registrar,
) -> None:
    """Admit one corrective detached turn with corrective-correct accounting.

    The committed receipt companion binds the run to its exact authorizing
    attempt (``response_correction_attempt_id``); the admission carries the
    exact canonical ``revise_response`` asset content verbatim. Every edge
    accounts truthfully: a proven pre-effect refusal refuses the receipt and
    records the original claim's terminal accounting; an uncertain admission
    leaves the receipt conservatively claimed and never resends; a successful
    admission attaches its acknowledgement and returns — the observed
    completion owns the settlement through the ordinary routing. An attach
    failure after a known admission propagates: the receipt stays claimed as
    the honest unresolved state and the durable state owns recovery — never
    a resend, never a fabricated failure.
    """
    is_review = family is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW
    expected_family = REVIEW_RESULT_FAMILY if is_review else PLAN_RESULT_FAMILY
    runtime_factory = reviewer_runtime_factory if is_review else producer_runtime_factory
    if external_session_id is None or not external_session_id.strip():
        _account_pre_effect_refusal(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            attempt=attempt,
            family=family,
            original_attempt_id=original_attempt_id,
            original_attempt_kind=original_attempt_kind,
            error_code=OperationalFailureCode.AGENT_SESSION_LOST,
            receipt=None,
        )
        return
    with composed_transaction(pool) as transaction_pool:
        receipt = record_task_detached_turn_receipt(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            operation=family,
            original_attempt_kind=original_attempt_kind,
            original_attempt_id=original_attempt_id,
            expected_formal_family=expected_family,
            response_correction_attempt_id=attempt.id,
        )

    def refuse_after_receipt(error_code: OperationalFailureCode) -> None:
        _account_pre_effect_refusal(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            attempt=attempt,
            family=family,
            original_attempt_id=original_attempt_id,
            original_attempt_kind=original_attempt_kind,
            error_code=error_code,
            receipt=receipt,
        )

    with runtime_factory() as runtime:
        admit = getattr(runtime, "admit_detached_turn", None)
        register = getattr(observation_registrar, "register_session", None)
        if not callable(admit) or not callable(register):
            refuse_after_receipt(OperationalFailureCode.RUNTIME_UNAVAILABLE)
            return
        try:
            register(
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=session_id,
                connection_id=connection_id,
                external_session_id=external_session_id,
            )
        except Exception:  # noqa: BLE001 - a refusal is a proven pre-effect failure
            refuse_after_receipt(OperationalFailureCode.RUNTIME_UNAVAILABLE)
            return
        try:
            admission = cast(AgentTurnAdmission, admit(external_session_id, _CORRECTION_MESSAGE))
        except AgentRuntimeUncertainOutcomeError:
            _account_uncertain_admission(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                receipt=receipt,
                attempt=attempt,
                family=family,
                original_attempt_id=original_attempt_id,
                original_attempt_kind=original_attempt_kind,
            )
            return
        except AgentRuntimeError:
            # A positively identified refusal: proven pre-effect.
            refuse_after_receipt(OperationalFailureCode.EXTERNAL_OPERATION_REJECTED)
            return
    # The lease is released; the acknowledgement attach is strictly
    # post-admission and never holds the runtime lease.
    attach_acknowledged_turn(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        receipt_id=receipt.id,
        admitted_turn_reference=admission.turn_reference,
    )


# --- truthful accounting and the Level 2 corrective report ---------------------


def _refuse_receipt_quietly(pool, receipt: TaskDetachedTurnReceipt) -> None:
    """Best-effort refusal of a claimed corrective receipt (containment only)."""
    from openorc.persistence.detached_turns import refuse_task_detached_turn_receipt  # noqa: PLC0415

    try:
        refused = refuse_task_detached_turn_receipt(
            pool,
            receipt_id=receipt.id,
            task_id=receipt.task_id,
            workspace_id=receipt.workspace_id,
            refusal_kind="response_correction_refused",
        )
    except Exception as error:  # noqa: BLE001 - containment, never masking
        logger.warning(
            "the refused corrective receipt could not be durably marked (%s); "
            "the claimed receipt stays the honest unresolved state",
            type(error).__name__,
        )
        return
    if refused is None:  # pragma: no cover - a claimed receipt refuses once
        logger.warning(
            "the corrective receipt was no longer claimable when its refusal was recorded"
        )


def _account_original_claim_failure(
    pool: DatabasePool,
    *,
    task_id: UUID,
    workspace_id: UUID,
    original_attempt_id: UUID,
    original_attempt_kind: OriginalAttemptKind,
    failure_kind: str,
) -> None:
    """Record the original plan claim's truthful terminal accounting.

    Exactly when the correction is conclusively unavailable (a proven
    pre-effect refusal or a current conclusive reproof failure with no
    receipt), the original run's invalid response becomes the claim's
    terminal ``known_failed`` outcome: the outstanding-work Cancel veto must
    not persist over a Task the escalation is about to block. Never a
    ``known_nondelivery`` write — the original turn did run. The review
    family has no claim row: its reserved iteration stays unfinalized and
    the existing review settlement/Cancel machinery owns its accounting.
    """
    if original_attempt_kind is not OriginalAttemptKind.RUNTIME_SEND_CLAIM:
        return
    recorded = send_claim_records.record_task_runtime_send_claim_known_failure(
        pool,
        claim_id=original_attempt_id,
        task_id=task_id,
        workspace_id=workspace_id,
        failure_kind=failure_kind,
    )
    if recorded is None:  # pragma: no cover - a claimed claim accounts once
        logger.warning(
            "the original send claim was no longer claimable when its conclusive "
            "correction-unavailability accounting was recorded"
        )


def _report_correction_failure(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    attempt: OperationalFailureAttempt,
    family: PendingTaskRuntimeInteractionOperation,
    original_attempt_id: UUID,
    original_attempt_kind: OriginalAttemptKind,
    error_code: OperationalFailureCode,
    effect_evidence: FailureEffectEvidence,
    receipt_id: UUID | None,
    failure_kind: str,
) -> None:
    """Report one corrective-run failure through the Level 2 corrective form.

    The report's source is ``RESPONSE_CORRECTION`` addressing the corrective
    attempt's own identity — never the ORIGINAL report key the duplicate
    backstop keyed the first report at — so the report advances the same
    episode and escalates. The per-case durable proof is the consumed
    attempt together with the bound receipt's state (the receipt id in
    ``effect_attempt_id``; ``None`` for the receipt-less pre-receipt form).
    """
    with composed_transaction(pool) as transaction_pool:
        current = task_records.get_task(transaction_pool, task_id=task_id)
        if current is None or current.workspace_id != workspace_id:
            raise NotFoundError("the requested task is not available in this workspace")
        if family is PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW:
            iteration = review_iteration_records.get_review_iteration(
                transaction_pool, review_iteration_id=original_attempt_id
            )
            expected_status = (
                _expected_review_status(iteration.plan_revision_id) if iteration else None
            )
        else:
            expected_status = TaskStatus.PLANNING
        if expected_status is None:  # pragma: no cover - defensive
            expected_status = TaskStatus.PLANNING
        operation = OperationalFailureOperation(
            family=family,
            original_attempt_kind=original_attempt_kind,
            original_attempt_id=original_attempt_id,
            subject=canonical_failure_subject(
                {
                    "claim_id": str(original_attempt_id),
                    "correction_attempt_id": str(attempt.id),
                }
            ),
        )
        report = OperationalFailureReport(
            reporting_attempt_kind=OperationalFailureSourceKind.RESPONSE_CORRECTION,
            reporting_attempt_id=attempt.id,
            error_code=error_code,
            effect_evidence=effect_evidence,
            effect_attempt_id=receipt_id,
            diagnostic_context={
                "observation": "response_correction_failure",
                "failure_kind": failure_kind,
            },
        )
        triage_operational_failure(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            expected_state_token=current.state_token,
            expected_status=expected_status,
            expected_current_owner_gate_id=None,
            actor=_OPENORC_ACTOR,
            operation=operation,
            report=report,
        )


def _account_pre_effect_refusal(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    attempt: OperationalFailureAttempt,
    family: PendingTaskRuntimeInteractionOperation,
    original_attempt_id: UUID,
    original_attempt_kind: OriginalAttemptKind,
    error_code: OperationalFailureCode,
    receipt: TaskDetachedTurnReceipt | None = None,
) -> None:
    """Account a proven pre-effect refusal: no turn was ever submitted.

    When the corrective receipt was already composed it is refused first —
    a never-dispatched turn must not hold the session's single-outstanding
    slot — and the report's proof is the refused receipt. Before the receipt
    exists the report is the receipt-less form whose proof is the provable
    absence of any bound receipt. Either way the original claim records its
    truthful terminal accounting: the correction is conclusively unavailable.
    """
    if receipt is not None:
        _refuse_receipt_quietly(pool, receipt)
    _account_original_claim_failure(
        pool,
        task_id=task_id,
        workspace_id=workspace_id,
        original_attempt_id=original_attempt_id,
        original_attempt_kind=original_attempt_kind,
        failure_kind="invalid_formal_response",
    )
    _report_correction_failure(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        attempt=attempt,
        family=family,
        original_attempt_id=original_attempt_id,
        original_attempt_kind=original_attempt_kind,
        error_code=error_code,
        effect_evidence=FailureEffectEvidence.PRE_EFFECT_NOT_APPLIED,
        receipt_id=None if receipt is None else receipt.id,
        failure_kind="correction_refused",
    )


def _account_uncertain_admission(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    receipt: TaskDetachedTurnReceipt,
    attempt: OperationalFailureAttempt,
    family: PendingTaskRuntimeInteractionOperation,
    original_attempt_id: UUID,
    original_attempt_kind: OriginalAttemptKind,
) -> None:
    """Account an uncertain corrective admission: the turn may be running.

    The receipt stays conservatively claimed — never settled, never
    reclassified, never resent — the attempt resolves
    ``uncertain_delivery`` set-once, and the ``RUNTIME_DELIVERY_UNCERTAIN``
    Level 2 form escalates to the guarded block whose context carries the
    unresolved receipt as the uncertainty evidence. The original claim stays
    claimed: the truthful Cancel veto persists while the turn may be running.
    """
    failure_records.resolve_response_correction_attempt_outcome(
        pool,
        attempt_id=attempt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        resolved_kind=_RESOLUTION_UNCERTAIN,
        resolved_at=datetime.now(UTC),
    )
    _report_correction_failure(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        attempt=attempt,
        family=family,
        original_attempt_id=original_attempt_id,
        original_attempt_kind=original_attempt_kind,
        error_code=OperationalFailureCode.RUNTIME_DELIVERY_UNCERTAIN,
        effect_evidence=FailureEffectEvidence.EFFECT_UNCLASSIFIED,
        receipt_id=receipt.id,
        failure_kind="correction_delivery_uncertain",
    )


def _account_conclusive_pre_receipt_failure(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    attempt: OperationalFailureAttempt,
    family: PendingTaskRuntimeInteractionOperation,
    original_attempt_id: UUID,
    error_code: OperationalFailureCode,
) -> None:
    """Account a current conclusive reproof failure with no receipt."""
    _account_original_claim_failure(
        pool,
        task_id=task_id,
        workspace_id=workspace_id,
        original_attempt_id=original_attempt_id,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        failure_kind="invalid_formal_response",
    )
    _report_correction_failure(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        attempt=attempt,
        family=family,
        original_attempt_id=original_attempt_id,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        error_code=error_code,
        effect_evidence=FailureEffectEvidence.KNOWN_FAILED,
        receipt_id=None,
        failure_kind="correction_reproof_failed",
    )


# --- the F1 entry point ---------------------------------------------------------


def execute_response_correction(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
    correction_attempt_id: UUID,
    expected_state_token: UUID,
    producer_runtime_factory: RuntimeAttachmentFactory,
    reviewer_runtime_factory: RuntimeAttachmentFactory,
    observation_registrar,
) -> None:
    """Execute one committed one-shot corrective response authorization.

    The wake is an invitation to revalidate, never authority: the exact
    attempt identity, Task currentness, exact current subject, and effect
    safety are re-proved under the Task row lock before any effect, and the
    one-shot consumption admits the exact attempt once. Every failure flavor
    accounts truthfully and reports through the Level 2 corrective form; a
    stale reproof sends nothing and blocks nothing; an uncertain admission
    leaves potentially delivered work unaccounted and never resends it.
    """
    _require_uuid(workspace_id, "workspace_id")
    _require_uuid(task_id, "task_id")
    _require_uuid(correction_attempt_id, "correction_attempt_id")
    _require_uuid(expected_state_token, "expected_state_token")
    with application_span(_TRACER_SCOPE, _SPAN_NAME) as span:
        annotate_span(
            span,
            operation=_SPAN_NAME,
            workspace_id=str(workspace_id),
            task_id=str(task_id),
        )
        now = datetime.now(UTC)
        # --- The one short reproof/consumption composition: every durable
        # fact re-proven under the Task row lock, the authorization consumed
        # one-shot, and the exact subject/session facts captured for the
        # fallible boundary below. ---
        with composed_transaction(pool) as transaction_pool:
            resolved = _consume_and_reprove(
                transaction_pool,
                workspace_id=workspace_id,
                task_id=task_id,
                correction_attempt_id=correction_attempt_id,
                expected_state_token=expected_state_token,
                now=now,
            )
        if resolved.outcome is _ConsumeOutcome.CONSUMED_RACED:
            # Another execution owns this authorization (or it already
            # reached a terminal outcome): never a second send.
            return
        # The consumed and current-failure outcomes always carry their facts.
        assert resolved.attempt is not None
        assert resolved.family is not None
        assert resolved.original_attempt_id is not None
        if resolved.outcome is _ConsumeOutcome.STALE_SUBJECT:
            # Newer authority owns the Task: no send, no block, no claim
            # write, no report — the typed stale no-op owns this outcome.
            return
        if resolved.outcome is _ConsumeOutcome.CURRENT_FAILURE:
            # A current, conclusively pre-effect failure with no receipt: the
            # original claim records its truthful terminal accounting (the
            # original run ended invalid and no correction can still run) and
            # the receipt-less Level 2 form escalates.
            assert resolved.error_code is not None
            assert resolved.original_attempt_kind is not None
            _account_conclusive_pre_receipt_failure(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                attempt=resolved.attempt,
                family=resolved.family,
                original_attempt_id=resolved.original_attempt_id,
                error_code=resolved.error_code,
            )
            return
        # --- The fallible boundary: the committed receipt companion first,
        # then the runtime attachment, registration, admission, and the
        # acknowledgement attach — with the corrective-correct accounting at
        # every edge. ---
        assert resolved.session_id is not None
        assert resolved.connection_id is not None
        assert resolved.external_session_id is not None
        assert resolved.original_attempt_kind is not None
        _dispatch_corrective_turn(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            attempt=resolved.attempt,
            family=resolved.family,
            session_id=resolved.session_id,
            connection_id=resolved.connection_id,
            external_session_id=resolved.external_session_id,
            original_attempt_id=resolved.original_attempt_id,
            original_attempt_kind=resolved.original_attempt_kind,
            producer_runtime_factory=producer_runtime_factory,
            reviewer_runtime_factory=reviewer_runtime_factory,
            observation_registrar=observation_registrar,
        )
