"""The post-commit one-shot corrective-response F1 submission seam (issue #580).

One shared vocabulary for the typed F1 invocation every committed
``CORRECTION_AUTHORIZED`` Level 2 disposition arranges strictly post-commit:
the single one-shot corrective response run the Level 2 triage (issue #580)
alone can authorize for an attributable invalid formal response on a planning
or review family, in exactly its three supported families — the initial plan
dispatch, the planning revise dispatch, and the reviewer review.

The wake is an invitation to revalidate durable facts, never authority: the
executing service re-proves the exact attempt identity, Task currentness, the
exact current subject, and effect safety before any effect, and one-shot
consumption admits the exact attempt once. A duplicate, refused, uncertain,
or lost arrangement is always harmless — the committed authorization row
stays outstanding for the bounded startup recovery, and nothing is replayed,
consumed, undone, or blindly resubmitted here.

Services own the seam Protocol and its containment helper only; the worker
layer implements the seam over the executing process's F1
:class:`~openorc.workers.invocation.OperationSubmitter` (the bounded local
executor in regular execution mode, the canonical queue submission in queue
mode). The seam owns no durable state, makes no Task-state, currentness, or
authorization decision, and never delays, blocks, or reverses the committing
caller: an unwired seam arranges nothing and the committed state stands.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from enum import StrEnum
from typing import Protocol
from uuid import UUID

from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.tasks import TaskStatus

logger = logging.getLogger(__name__)

__all__ = [
    "CORRECTION_ARRANGEMENT_STATUSES",
    "CorrectionSubmission",
    "CorrectionSubmissionOutcome",
    "arrange_response_correction",
]


class CorrectionSubmissionOutcome(StrEnum):
    """The bounded submission outcome of one correction arrangement.

    Mirrors the F1 submission vocabulary: acceptance only means the
    invocation was accepted for delivery — never that any attempt ran, was
    admitted, or completed. A known refusal is an observed delivery failure,
    and an uncertain submission is handled conservatively: nothing is
    resubmitted, nothing is polled, and the committed authorization row owns
    recovery.
    """

    ACCEPTED_FOR_DELIVERY = "accepted_for_delivery"
    KNOWN_REFUSED = "known_refused"
    UNCERTAIN = "uncertain"


# The coarse Task status each in-scope correction family's executing service
# re-proves at admission: the two plan dispatch families address the
# still-``planning`` Task; the reviewer family covers both iteration flavors
# its reserved attempts address (a plan-subject iteration runs on a
# ``planning`` Task, a canonical-pull-request/head iteration on a
# ``reviewing`` Task). The arrangement pre-check uses the same expectations
# to skip candidates whose durable facts moved on; the executing service
# re-proves the exact subject itself.
CORRECTION_ARRANGEMENT_STATUSES: Mapping[
    PendingTaskRuntimeInteractionOperation, frozenset[TaskStatus]
] = {
    PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH: frozenset({TaskStatus.PLANNING}),
    PendingTaskRuntimeInteractionOperation.PLANNING_REVISE_DISPATCH: frozenset(
        {TaskStatus.PLANNING}
    ),
    PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW: frozenset(
        {TaskStatus.PLANNING, TaskStatus.REVIEWING}
    ),
}


class CorrectionSubmission(Protocol):
    """The transport-facing one-shot corrective-response submission seam.

    Implemented by the worker layer over a supplied process-local F1
    :class:`~openorc.workers.invocation.OperationSubmitter`. The seam owns no
    durable state and makes no Task-state or authorization decision.
    """

    def submit(
        self,
        *,
        workspace_id: UUID,
        task_id: UUID,
        profile_id: UUID,
        correction_attempt_id: UUID,
        expected_state_token: UUID,
        family: PendingTaskRuntimeInteractionOperation,
    ) -> CorrectionSubmissionOutcome: ...


def arrange_response_correction(
    submission: CorrectionSubmission | None,
    *,
    origin: str,
    workspace_id: UUID,
    task_id: UUID,
    profile_id: UUID,
    correction_attempt_id: UUID,
    expected_state_token: UUID,
    family: PendingTaskRuntimeInteractionOperation,
) -> CorrectionSubmissionOutcome | None:
    """Arrange the committed correction's post-commit F1 invocation.

    Containment mirrors the authorized-retry arrangement: an unwired seam
    (``None``) arranges nothing; a refused or uncertain submission is
    returned as transport information only, never a failure of the already
    committed work; an exception inside the submission is contained and
    reported as uncertainty, never propagated. The committed authorization
    row owns recovery either way.
    """
    if submission is None:
        return None
    try:
        return submission.submit(
            workspace_id=workspace_id,
            task_id=task_id,
            profile_id=profile_id,
            correction_attempt_id=correction_attempt_id,
            expected_state_token=expected_state_token,
            family=family,
        )
    except Exception as error:  # noqa: BLE001 - contained post-commit arrangement
        logger.warning(
            "the %s correction arrangement did not complete (error type %s); "
            "the committed authorization row owns recovery",
            origin,
            type(error).__name__,
        )
        return CorrectionSubmissionOutcome.UNCERTAIN
