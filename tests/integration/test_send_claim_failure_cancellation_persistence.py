"""Integration-marked composition regression for issue #502.

The real-Postgres composition the #502 defect correction owns: a detached
initial-plan dispatch whose admitted turn ends in a positively attributed
terminal failure settles the receipt truthfully, accounts the exact original
``task_runtime_send_claims`` row as terminal ``known_failed`` atomically,
and reports through the existing Level 2 machinery — whose escalation
installs the expected BLOCKED Task with its exceptional gate — after which
the authoritative Owner Cancel action is durably offered and succeeds when
all other eligibility conditions hold.

Proven against real Postgres:

- the failure path records the exact claim's truthful terminal
  ``known_failed`` outcome (with its settlement stamp) in the same
  composition as the receipt settlement and the Level 2 report;
- the committed ``known_failed`` claim is not the ``settled`` contradiction,
  so the triage still recognizes the original send-claim operation and
  escalates to the BLOCKED Task with its pending ``BLOCK_RESOLUTION`` gate
  bound to the escalated block;
- the accounted claim no longer vetoes the accounted-runtime Cancel
  predicate, so ``cancellation_durably_offered`` returns True and the
  unified ``cancel_task`` command archives the Task terminal ``CANCELLED``.

They are excluded from the ordinary deterministic baseline by the repository
pytest configuration. Run explicitly when a target has been made available
(Owner-reserved provisioning):

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \\
      .venv/bin/python -m pytest -m integration \\
      tests/integration/test_send_claim_failure_cancellation_persistence.py

The suite consumes the database it is given and never provisions one. No
live GitHub, runtime, or Supabase Auth access: the fixture Task carries no
canonical pull request, so the cancellation never invokes the recorded fake
client.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any, cast

import pytest
from psycopg import Connection

from openorc.domain.detached_turns import (
    SETTLEMENT_OBSERVED_FAILURE,
    SETTLEMENT_OUTCOME_LABEL_KEY,
    DetachedTurnObservationKind,
    NativeTurnEvidence,
    ObservedTurnEvidence,
    TurnAttribution,
    TurnEvidenceFamily,
    TurnFreshness,
    TurnStatusEvidenceVerdict,
    TurnTerminalClassification,
    TurnTerminalOutcome,
)
from openorc.domain.gates import OwnerGateStatus, OwnerGateType
from openorc.domain.operational_failures import OriginalAttemptKind
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.domain.send_claims import TaskRuntimeSendClaimKind, TaskRuntimeSendClaimStatus
from openorc.domain.tasks import TaskStatus
from openorc.persistence import send_claims as send_claim_repositories
from openorc.persistence import tasks as task_repositories
from openorc.persistence.blocks import list_task_blocks
from openorc.persistence.detached_turns import (
    attach_task_detached_turn_acknowledgement,
    create_task_detached_turn_receipt,
    get_task_detached_turn_receipt,
)
from openorc.persistence.gates import get_owner_gate
from openorc.persistence.pool import DatabasePool
from openorc.services.task_cancellation import cancel_task, cancellation_durably_offered
from openorc.services.task_detached_turn_correlation import settle_observed_turn_completion
from tests.integration.persistence_fixtures import (
    _insert_connection,
    _insert_ready_session,
)
from tests.integration.test_exceptional_block_gate_persistence import _task_fixture

pytestmark = pytest.mark.integration

_TURN_REFERENCE = "fake-run-502"
_EXTERNAL_SESSION = "ext-session-502"
_ORDERING_MARKER = 41


class _FailedTurnEvidence(NativeTurnEvidence):
    """The minimal opaque native-evidence carrier the scripted classifier
    classifies: the integration proves the composition, not the classifier."""

    __slots__ = ()


class _FailedTerminalClassifier:
    """A scripted neutral classifier positively attributing one fresh,
    terminal run failure to the outstanding acknowledged turn."""

    def classify_turn_start(
        self, evidence: NativeTurnEvidence, *, outstanding_turn_reference: str
    ) -> TurnAttribution:
        return TurnAttribution.UNATTRIBUTABLE

    def classify_turn_terminal(
        self,
        evidence: NativeTurnEvidence,
        *,
        consumed_ordering_markers: Sequence[int],
    ) -> TurnTerminalClassification:
        return TurnTerminalClassification(
            freshness=TurnFreshness.FRESH,
            outcome=TurnTerminalOutcome(
                kind=DetachedTurnObservationKind.FAILED,
                result_candidate=None,
                interrupted=False,
            ),
            ordering_marker=_ORDERING_MARKER,
        )

    def classify_turn_statuses(
        self, evidence: NativeTurnEvidence, *, outstanding_turn_reference: str
    ) -> TurnStatusEvidenceVerdict:
        return TurnStatusEvidenceVerdict.UNRESOLVED_EVIDENCE


class _NoGithub:
    """A recording fake proving the PR-less cancellation calls GitHub never."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        def _record(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)

        return _record


def _planning_dispatch_fixture(conn: Connection[Any]) -> dict[str, Any]:
    """One planning Task with a claimed initial-plan dispatch and its
    admitted detached receipt."""
    facts = _task_fixture(conn, status=TaskStatus.PLANNING)
    pool = cast(DatabasePool, facts["pool"])
    connection_id = _insert_connection(conn, workspace_id=facts["workspace_id"])
    session_id = _insert_ready_session(
        conn,
        workspace_id=facts["workspace_id"],
        task_id=facts["task_id"],
        connection_id=connection_id,
        role="producer",
        external_session_id=_EXTERNAL_SESSION,
    )
    claim = send_claim_repositories.create_task_runtime_send_claim(
        pool,
        workspace_id=facts["workspace_id"],
        task_id=facts["task_id"],
        kind=TaskRuntimeSendClaimKind.INITIAL_PLAN_DISPATCH,
        task_agent_session_id=session_id,
        dispatch_repository_base_sha="d" * 40,
    )
    receipt = create_task_detached_turn_receipt(
        pool,
        workspace_id=facts["workspace_id"],
        task_id=facts["task_id"],
        task_agent_session_id=session_id,
        operation=PendingTaskRuntimeInteractionOperation.INITIAL_PLAN_DISPATCH,
        original_attempt_kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        original_attempt_id=claim.id,
        expected_formal_family="plan_result",
    )
    attached = attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=receipt.id,
        task_id=facts["task_id"],
        workspace_id=facts["workspace_id"],
        admitted_turn_reference=_TURN_REFERENCE,
    )
    assert attached is not None
    facts.update(
        connection_id=connection_id,
        session_id=session_id,
        claim=claim,
        receipt=receipt,
    )
    return facts


def test_a_failed_plan_dispatch_accounts_the_claim_blocks_the_task_and_permits_cancel(
    conn: Connection[Any],
) -> None:
    facts = _planning_dispatch_fixture(conn)
    pool = cast(DatabasePool, facts["pool"])
    task_id = cast(uuid.UUID, facts["task_id"])
    workspace_id = cast(uuid.UUID, facts["workspace_id"])
    claim_id = cast(uuid.UUID, facts["claim"].id)

    outcome = settle_observed_turn_completion(
        pool,
        workspace_id=workspace_id,
        connection_id=cast(uuid.UUID, facts["connection_id"]),
        classifier=_FailedTerminalClassifier(),
        evidence=ObservedTurnEvidence(
            external_session_id=_EXTERNAL_SESSION,
            family=TurnEvidenceFamily.TURN_TERMINAL,
            native_evidence=_FailedTurnEvidence(),
        ),
    )

    # The receipt settled truthfully with the observed-failure label.
    assert outcome.kind.value == "settled_observed_failure"
    settled_receipt = get_task_detached_turn_receipt(pool, receipt_id=facts["receipt"].id)
    assert settled_receipt is not None
    assert settled_receipt.status.value == "settled"
    assert settled_receipt.outcome[SETTLEMENT_OUTCOME_LABEL_KEY] == SETTLEMENT_OBSERVED_FAILURE

    # The exact original claim is truthfully accounted terminal failed —
    # not the pre-effect non-delivery form — with its settlement stamp.
    accounted = send_claim_repositories.get_task_runtime_send_claim(pool, claim_id=claim_id)
    assert accounted is not None
    assert accounted.status is TaskRuntimeSendClaimStatus.KNOWN_FAILED
    assert accounted.outcome == {"failure_kind": "observed_run_failure"}
    assert accounted.settled_at is not None

    # The Level 2 escalation installed the expected blocking composition.
    task = task_repositories.get_task(pool, task_id)
    assert task is not None
    assert task.status is TaskStatus.BLOCKED
    assert task.current_owner_gate_id is not None
    gate = get_owner_gate(pool, owner_gate_id=task.current_owner_gate_id)
    assert gate is not None
    assert gate.gate_type is OwnerGateType.BLOCK_RESOLUTION
    assert gate.status is OwnerGateStatus.PENDING
    blocks = list_task_blocks(pool, task_id=task_id)
    assert len(blocks) == 1
    assert gate.task_block_id == blocks[0].id

    # The accounted claim no longer vetoes the authoritative Cancel offer.
    assert cancellation_durably_offered(pool, task=task) is True

    # The unified Owner Cancel command succeeds and archives the Task.
    github: Any = _NoGithub()
    cancellation = cancel_task(
        pool,
        github,
        cast(Any, object()),
        profile_id=cast(uuid.UUID, facts["profile_id"]),
        workspace_id=workspace_id,
        task_id=task_id,
        expected_state_token=task.state_token,
    )
    assert cancellation.kind.value == "cancelled"
    assert github.calls == []
    archived = task_repositories.get_task(pool, task_id)
    assert archived is not None
    assert archived.status is TaskStatus.CANCELLED
    assert archived.archived_at is not None
