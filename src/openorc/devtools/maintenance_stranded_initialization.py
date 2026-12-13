"""The controlled stranded-initialization maintenance command (issue #496).

An offline, deployment-operator-invoked maintenance operation for a
single-Owner deployment: under the operator-established exclusive maintenance
window (every Core execution, admission, and observation process stopped and
prevented from restarting), the command accounts for one exact Task's
stranded session initialization — outstanding ``admitted``
``session_initialization`` receipts whose terminal runtime outcome was never
durably observed — so the existing guarded Owner Cancel path can then resolve
the Task normally.

Design boundaries (issue #496):

- The command accepts only the exact internal Workspace/Task identity. Every
  other fact — the bootstrap claim, role bindings, receipts, provisional
  external identities, and acknowledged run references — is re-derived from
  durable state in that scope. Arbitrary native IDs are never authority.
- The narrow eligibility shape is enforced fail closed: a current Task whose
  claimed bootstrap is still at the pristine stage (``None`` — a durably
  dispatched PREPARE control is a different outstanding effect and refuses),
  with no published plan revision, both role bindings CONNECTING, and
  outstanding admitted initialization receipts carrying provisional
  identities and acknowledged turn references.
- Status-only evidence is consulted through the existing secure Connection
  resolution and the public adapter's bounded status-only consultation; the
  settlement routes through the correlation seam's maintenance entrypoint,
  which re-proves the receipt under the exclusive row lock and preserves
  staged completions and contradiction markers.
- The command never cancels, never marks a binding READY, never fabricates a
  result or interrupt acknowledgement, never replaces a session, and never
  releases capacity. It reports each candidate's outcome truthfully and
  exits nonzero when anything remains unresolved.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from openorc.adapters.cline import (
    ClineBridgeProcessBackend,
    resolve_connection_control_endpoint,
)
from openorc.adapters.cline.hub_observation import ClineHubTurnObservationSource
from openorc.config import Settings
from openorc.domain.connections import AdapterType, WorkflowRole
from openorc.domain.detached_turns import DetachedTurnObservationSourceError
from openorc.domain.sessions import TaskSessionLifecycleStatus
from openorc.domain.tasks import TaskStatus
from openorc.persistence import sessions as session_records
from openorc.persistence import tasks as task_records
from openorc.persistence.detached_turns import (
    InitializationRecoveryCandidate,
    list_stranded_initialization_recovery_candidates,
)
from openorc.persistence.pool import DatabasePool, get_database_pool
from openorc.services.connection_credentials import resolve_connection_runtime_credential
from openorc.services.errors import ConflictError, NotFoundError
from openorc.services.task_cancellation import cancellation_durably_offered
from openorc.services.task_detached_turn_correlation import (
    TurnStatusClassification,
    TurnStatusClassificationKind,
    settle_status_confirmed_initialization_outcome,
)
from openorc.services.task_detached_turn_observation import ObservationAttachmentInputs
from openorc.services.task_operational_failure_triage import OperationalFailureDisposition

__all__ = [
    "MaintenanceCandidateOutcome",
    "MaintenanceOutcomeKind",
    "MaintenanceRefusal",
    "MaintenanceRefusalReason",
    "StrandedInitializationMaintenanceReport",
    "format_maintenance_report",
    "main",
    "run_stranded_initialization_maintenance",
]


class MaintenanceOutcomeKind(StrEnum):
    """The truthful per-candidate outcome vocabulary of one maintenance run."""

    SETTLED_FAILURE = "settled_failure"
    SETTLED_RESULT_NOT_APPLIED = "settled_result_not_applied"
    UNRESOLVED = "unresolved"
    NOT_CLASSIFIABLE = "not_classifiable"
    ATTACHMENT_REFUSED = "attachment_refused"

    @property
    def accounted(self) -> bool:
        """Whether the outcome positively accounts the candidate's effect."""
        return self in (
            MaintenanceOutcomeKind.SETTLED_FAILURE,
            MaintenanceOutcomeKind.SETTLED_RESULT_NOT_APPLIED,
        )


class MaintenanceRefusalReason(StrEnum):
    """The fail-closed shape-gate refusal vocabulary of one maintenance run."""

    TASK_NOT_FOUND = "task_not_found"
    TASK_NOT_CURRENT = "task_not_current"
    BOOTSTRAP_NOT_CLAIMED = "bootstrap_not_claimed"
    BOOTSTRAP_STAGE_MOVED_ON = "bootstrap_stage_moved_on"
    PLAN_PUBLISHED = "plan_published"
    BINDING_MISSING = "binding_missing"
    BINDING_NOT_CONNECTING = "binding_not_connecting"
    NOTHING_STRANDED = "nothing_stranded"


class MaintenanceRefusal(Exception):
    """One fail-closed shape-gate refusal of the maintenance derivation."""

    def __init__(self, reason: MaintenanceRefusalReason, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True, slots=True)
class MaintenanceCandidateOutcome:
    """One candidate's truthful maintenance outcome."""

    receipt_id: UUID
    task_agent_session_id: UUID
    kind: MaintenanceOutcomeKind
    disposition: str | None
    detail: str


@dataclass(frozen=True, slots=True)
class StrandedInitializationMaintenanceReport:
    """One maintenance run's truthful report.

    ``cancel_durably_offered`` is the existing durable Cancel eligibility
    predicate (issue #376's authoritative read surface) freshly evaluated
    over the Task's post-run durable state: successful receipt settlement
    alone never establishes eligibility, and receipts the candidate query
    excludes may still keep the veto.
    """

    workspace_id: UUID
    task_id: UUID
    refusal_reason: str | None
    refusal_detail: str | None
    outcomes: tuple[MaintenanceCandidateOutcome, ...]
    cancel_durably_offered: bool

    def exit_code(self) -> int:
        """0 only when every enumerated candidate is accounted and the
        existing durable Cancel eligibility predicate freshly holds."""
        if self.refusal_reason is not None and self.refusal_reason != (
            MaintenanceRefusalReason.NOTHING_STRANDED.value
        ):
            return 1
        if not all(outcome.kind.accounted for outcome in self.outcomes):
            return 1
        return 0 if self.cancel_durably_offered else 1


def _cancel_durably_offered(pool: DatabasePool, *, workspace_id: UUID, task_id: UUID) -> bool:
    """Freshly evaluate the existing durable Cancel eligibility predicate.

    The authoritative Cancel eligibility composition (the status rule and
    the accounted-runtime veto, issue #376's offered surface) over the
    Task's current durable state — never a second policy engine.
    """
    fresh_task = task_records.get_task(pool, task_id=task_id)
    if fresh_task is None or fresh_task.workspace_id != workspace_id:
        return False
    return cancellation_durably_offered(pool, task=fresh_task)


def _derive_maintenance_scope(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID,
) -> list[InitializationRecoveryCandidate]:
    """Re-derive the exact Task's stranded-initialization facts, fail closed.

    Every gate is the narrow issue-#496 shape: the exact current Task; the
    claimed bootstrap still at the pristine stage (``None`` — a durably
    dispatched PREPARE control is a different outstanding effect and
    refuses); no published plan revision; both role bindings CONNECTING; and
    the outstanding admitted initialization candidates read from durable
    state. Any unexpected shape refuses with its typed reason and applies
    nothing.
    """
    task = task_records.get_task(pool, task_id=task_id)
    if task is None or task.workspace_id != workspace_id:
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.TASK_NOT_FOUND,
            "no Task with the addressed identity exists in the addressed Workspace",
        )
    if task.archived_at is not None or task.status in (
        TaskStatus.CANCELLED,
        TaskStatus.COMPLETED,
    ):
        archived = ", archived" if task.archived_at is not None else ""
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.TASK_NOT_CURRENT,
            f"the addressed Task is not current (status {task.status.value}{archived}); "
            "the stranded shape does not apply",
        )
    evidence = task_records.get_task_planning_bootstrap_evidence(pool, task_id=task_id)
    if evidence is None:
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.BOOTSTRAP_NOT_CLAIMED,
            "the Task carries no planning-bootstrap claim; the stranded shape does not apply",
        )
    if evidence.stage is not None:
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.BOOTSTRAP_STAGE_MOVED_ON,
            "the bootstrap stage has moved past the stranded-initialization shape "
            f"(stage {evidence.stage.value}); the maintenance does not apply",
        )
    if task.current_plan_revision_id is not None:
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.PLAN_PUBLISHED,
            "the Task already carries a published plan revision; the stranded shape does not apply",
        )
    for role in (WorkflowRole.PRODUCER, WorkflowRole.REVIEWER):
        binding = session_records.get_task_agent_session(pool, task_id=task_id, role=role)
        if binding is None:
            raise MaintenanceRefusal(
                MaintenanceRefusalReason.BINDING_MISSING,
                f"the {role.value} role binding is missing; the stranded shape does not apply",
            )
        if binding.lifecycle_status is not TaskSessionLifecycleStatus.CONNECTING:
            raise MaintenanceRefusal(
                MaintenanceRefusalReason.BINDING_NOT_CONNECTING,
                f"the {role.value} role binding is not CONNECTING "
                f"(status {binding.lifecycle_status.value}); the stranded shape "
                "does not apply",
            )
    candidates = list_stranded_initialization_recovery_candidates(
        pool, workspace_id=workspace_id, task_id=task_id
    )
    if not candidates:
        raise MaintenanceRefusal(
            MaintenanceRefusalReason.NOTHING_STRANDED,
            "no outstanding admitted initialization receipt exists in scope; "
            "there is nothing to settle (the existing Cancel guard remains "
            "the authority for any remaining shape)",
        )
    return candidates


def _attachment_inputs_for_connection(
    pool: DatabasePool, *, workspace_id: UUID, connection_id: UUID
) -> ObservationAttachmentInputs:
    """Resolve one connection's trusted attachment inputs (the host's read).

    The same secure resolution the observation composition uses: the trusted
    runtime-credential read under the durable Workspace scope, the
    adapter-type invariant, and the configured control endpoint. The secret
    stays wrapped in the redacted in-memory boundary and never enters a
    report, log, or representation.
    """
    connection, secret = resolve_connection_runtime_credential(
        pool, workspace_id=workspace_id, connection_id=connection_id
    )
    if connection.adapter is not AdapterType.CLINE:
        # The same defensive durable-state invariant the composition root
        # enforces: a non-Cline connection has nothing to consult.
        raise ConflictError(
            "the connection routed for this task/role is not an enabled Cline connection"
        )
    endpoint = resolve_connection_control_endpoint(dict(connection.safe_config))
    if endpoint is None:
        raise ConflictError(
            "the connection has no configured control endpoint; it is stored but "
            "not attachable until the Owner configures one"
        )
    return ObservationAttachmentInputs(endpoint=endpoint, auth_token=secret.secret_value())


def _classify_outcome(
    candidate: InitializationRecoveryCandidate,
    classification: TurnStatusClassification,
) -> MaintenanceCandidateOutcome:
    """Project one settlement classification onto the truthful outcome."""
    kind = TurnStatusClassificationKind
    if classification.kind is kind.CLASSIFIED_FAILURE:
        disposition = (
            classification.disposition.kind.value
            if isinstance(classification.disposition, OperationalFailureDisposition)
            else None
        )
        return MaintenanceCandidateOutcome(
            receipt_id=candidate.receipt_id,
            task_agent_session_id=candidate.task_agent_session_id,
            kind=MaintenanceOutcomeKind.SETTLED_FAILURE,
            disposition=disposition,
            detail="settled as a positively classified initialization failure",
        )
    if classification.kind is kind.RESULT_NOT_APPLIED:
        return MaintenanceCandidateOutcome(
            receipt_id=candidate.receipt_id,
            task_agent_session_id=candidate.task_agent_session_id,
            kind=MaintenanceOutcomeKind.SETTLED_RESULT_NOT_APPLIED,
            disposition=None,
            detail="settled as result-not-applied; the receipt's subject moved on",
        )
    if classification.kind is kind.NOT_CLASSIFIABLE:
        return MaintenanceCandidateOutcome(
            receipt_id=candidate.receipt_id,
            task_agent_session_id=candidate.task_agent_session_id,
            kind=MaintenanceOutcomeKind.NOT_CLASSIFIABLE,
            disposition=None,
            detail="the receipt was not classifiable in scope; nothing applied",
        )
    return MaintenanceCandidateOutcome(
        receipt_id=candidate.receipt_id,
        task_agent_session_id=candidate.task_agent_session_id,
        kind=MaintenanceOutcomeKind.UNRESOLVED,
        disposition=None,
        detail=(
            "the status-only evidence did not positively classify; "
            "the receipt stays honestly unresolved"
        ),
    )


def _settle_candidate(
    pool: DatabasePool,
    source: ClineHubTurnObservationSource,
    candidate: InitializationRecoveryCandidate,
) -> MaintenanceCandidateOutcome:
    """Consult and settle one candidate; every failure is contained.

    The SDK I/O happens with no database transaction open; the settlement
    opens its own short transaction inside the correlation seam.
    """
    try:
        status_evidence = source.consult_status_evidence(
            connection_id=candidate.connection_id,
            external_session_id=candidate.provisional_external_session_id,
        )
    except DetachedTurnObservationSourceError as error:
        return MaintenanceCandidateOutcome(
            receipt_id=candidate.receipt_id,
            task_agent_session_id=candidate.task_agent_session_id,
            kind=MaintenanceOutcomeKind.UNRESOLVED,
            disposition=None,
            detail=f"the status consultation failed ({error.reason}); nothing applied",
        )
    try:
        classification = settle_status_confirmed_initialization_outcome(
            pool,
            classifier=source,
            workspace_id=candidate.workspace_id,
            task_id=candidate.task_id,
            receipt_id=candidate.receipt_id,
            status_evidence=status_evidence,
        )
    except Exception as error:  # noqa: BLE001 - per-candidate containment
        return MaintenanceCandidateOutcome(
            receipt_id=candidate.receipt_id,
            task_agent_session_id=candidate.task_agent_session_id,
            kind=MaintenanceOutcomeKind.UNRESOLVED,
            disposition=None,
            detail=f"the settlement failed ({type(error).__name__}); nothing applied",
        )
    return _classify_outcome(candidate, classification)


def run_stranded_initialization_maintenance(
    pool: DatabasePool,
    source: ClineHubTurnObservationSource,
    *,
    workspace_id: UUID,
    task_id: UUID,
) -> StrandedInitializationMaintenanceReport:
    """Run one bounded maintenance pass over the exact Task's stranded shape.

    The derivation re-proves the fail-closed scope first; the consultation
    then resolves and attaches each candidate's connection through the
    existing secure resolvers, consults the status-only evidence, and
    settles through the correlation seam's maintenance entrypoint. Each
    connection is dropped after its candidates; the source is always
    disposed. Nothing is ever re-dispatched, cancelled, fabricated, or
    released.
    """
    try:
        candidates = _derive_maintenance_scope(pool, workspace_id=workspace_id, task_id=task_id)
    except MaintenanceRefusal as refusal:
        source.dispose()
        # Nothing-stranded is the honest no-work outcome: the existing
        # durable Cancel eligibility predicate still decides the exit
        # status truthfully.
        return StrandedInitializationMaintenanceReport(
            workspace_id=workspace_id,
            task_id=task_id,
            refusal_reason=refusal.reason.value,
            refusal_detail=refusal.detail,
            outcomes=(),
            cancel_durably_offered=(
                _cancel_durably_offered(pool, workspace_id=workspace_id, task_id=task_id)
                if refusal.reason is MaintenanceRefusalReason.NOTHING_STRANDED
                else False
            ),
        )
    outcomes: list[MaintenanceCandidateOutcome] = []
    seen_connections: set[UUID] = set()
    try:
        for candidate in candidates:
            if candidate.connection_id in seen_connections:
                outcomes.append(_settle_candidate(pool, source, candidate))
                continue
            seen_connections.add(candidate.connection_id)
            try:
                inputs = _attachment_inputs_for_connection(
                    pool,
                    workspace_id=candidate.workspace_id,
                    connection_id=candidate.connection_id,
                )
                source.attach_connection(connection_id=candidate.connection_id, inputs=inputs)
            except (
                NotFoundError,
                ConflictError,
                DetachedTurnObservationSourceError,
            ) as error:
                reason = (
                    error.reason
                    if isinstance(error, DetachedTurnObservationSourceError)
                    else type(error).__name__
                )
                for unreachable in (
                    c for c in candidates if c.connection_id == candidate.connection_id
                ):
                    outcomes.append(
                        MaintenanceCandidateOutcome(
                            receipt_id=unreachable.receipt_id,
                            task_agent_session_id=unreachable.task_agent_session_id,
                            kind=MaintenanceOutcomeKind.ATTACHMENT_REFUSED,
                            disposition=None,
                            detail=(
                                f"the connection attachment was refused ({reason}); nothing applied"
                            ),
                        )
                    )
                continue
            outcomes.append(_settle_candidate(pool, source, candidate))
    finally:
        for connection_id in seen_connections:
            with suppress(Exception):
                source.drop_connection(connection_id=connection_id)
        source.dispose()
    return StrandedInitializationMaintenanceReport(
        workspace_id=workspace_id,
        task_id=task_id,
        refusal_reason=None,
        refusal_detail=None,
        outcomes=tuple(outcomes),
        cancel_durably_offered=_cancel_durably_offered(
            pool, workspace_id=workspace_id, task_id=task_id
        ),
    )


def format_maintenance_report(report: StrandedInitializationMaintenanceReport) -> list[str]:
    """Render the truthful operator-facing report lines."""
    lines = [
        "stranded-initialization maintenance report",
        f"  workspace: {report.workspace_id}",
        f"  task:      {report.task_id}",
    ]
    if report.refusal_reason is not None:
        lines.append(f"  REFUSED ({report.refusal_reason}): {report.refusal_detail}")
        if report.refusal_reason == MaintenanceRefusalReason.NOTHING_STRANDED.value:
            lines.append(_cancel_offer_line(report))
        return lines
    for outcome in report.outcomes:
        disposition = f" (disposition {outcome.disposition})" if outcome.disposition else ""
        lines.append(
            f"  receipt {outcome.receipt_id}: {outcome.kind.value}{disposition} — {outcome.detail}"
        )
    lines.append(_cancel_offer_line(report))
    return lines


def _cancel_offer_line(report: StrandedInitializationMaintenanceReport) -> str:
    """The truthful final eligibility line: the existing Cancel guard's verdict."""
    if report.cancel_durably_offered:
        return "  cancel durably offered: yes"
    return (
        "  cancel durably offered: NO — the initialization accounting is "
        "incomplete; the existing Cancel guard still refuses and the "
        "evidence stays unresolved"
    )


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    """Parse the deployment-operator command line."""
    parser = argparse.ArgumentParser(
        prog="recover-stranded-initialization",
        description=(
            "Controlled stranded-initialization maintenance (issue #496). Run ONLY under "
            "the documented exclusive maintenance window: stop and drain every Core "
            "execution, admission, and observation process that can act on this "
            "deployment, and prevent restart, before invoking. The command settles one "
            "exact Task's stranded session-initialization receipts from positively "
            "classified status-only evidence so the existing guarded Owner Cancel can "
            "then resolve the Task. It never cancels, never marks a binding READY, "
            "never fabricates a result, and never releases capacity."
        ),
    )
    parser.add_argument(
        "--workspace-id",
        required=True,
        type=UUID,
        help="the exact internal Workspace UUID",
    )
    parser.add_argument(
        "--task-id",
        required=True,
        type=UUID,
        help="the exact internal Task UUID",
    )
    return parser.parse_args(argv)


def main(
    argv: list[str] | None = None,
    *,
    source_factory: Callable[[], ClineHubTurnObservationSource] | None = None,
) -> int:
    """Run the maintenance command; return the process exit code."""
    args = _parse_args(argv)
    settings = Settings.from_env()
    pool = get_database_pool(settings)
    build_source: Callable[[], ClineHubTurnObservationSource] = (
        source_factory
        if source_factory is not None
        else lambda: ClineHubTurnObservationSource(backend_factory=ClineBridgeProcessBackend)
    )
    source = build_source()
    report = run_stranded_initialization_maintenance(
        pool,
        source,
        workspace_id=args.workspace_id,
        task_id=args.task_id,
    )
    for line in format_maintenance_report(report):
        print(line)
    return report.exit_code()


if __name__ == "__main__":  # pragma: no cover - thin executable entrypoint
    sys.exit(main())
