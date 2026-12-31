"""Integration-marked persistence tests for the detached-turn
correlation/settlement seam (issues #322/#348).

These tests apply the committed Supabase migrations within the explicitly
supplied non-production Supabase branch database and prove the durable
invariants directly against real Postgres:

- the partial unique index enforces the single-outstanding-run invariant per
  authoritative session binding (one unsettled ``claimed``/``admitted``
  receipt), while a settled prior receipt frees the slot for the next run;
- the acknowledged opaque turn reference binds at most once per session binding;
- the per-status coherence and outcome-label CHECK constraints reject
  incoherent rows;
- the acknowledgement attach, settlement, and refusal are one-shot
  forward-only conditional transitions (a raced or duplicated transition is
  a rejected no-op);
- the staged early completion is unique per receipt and consumed exactly
  once;
- the composite subject foreign keys reject cross-Task and cross-Workspace
  subjects.

They are excluded from the ordinary deterministic baseline by the repository
pytest configuration. Run explicitly when a target has been made available
(Owner-reserved provisioning):

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \\
      .venv/bin/python -m pytest -m integration \\
      tests/integration/test_task_detached_turn_persistence.py

The suite consumes the database it is given and never provisions one.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from psycopg import Connection
from psycopg.errors import CheckViolation, ForeignKeyViolation, UniqueViolation
from psycopg.types.json import Jsonb

from openorc.domain.detached_turns import DetachedTurnObservationKind
from openorc.domain.operational_failures import OriginalAttemptKind
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.persistence.detached_turns import (
    attach_task_detached_turn_acknowledgement,
    consume_task_detached_turn_early_completion,
    create_task_detached_turn_receipt,
    get_outstanding_task_detached_turn_receipt,
    get_task_detached_turn_early_completion_for_update,
    list_outstanding_turn_observation_candidates,
    list_stranded_initialization_recovery_candidates,
    list_task_detached_turn_receipts_for_original_attempt,
    mark_task_detached_turn_admission_attempted,
    mark_task_detached_turn_receipt_contradicted,
    refuse_task_detached_turn_receipt,
    settle_task_detached_turn_receipt,
    stage_task_detached_turn_early_completion,
)

pytestmark = pytest.mark.integration


class _SingleConnectionPool:
    """Minimal DatabasePool adapter sharing the test connection and
    transaction (the same SAVEPOINT semantics as the other persistence
    suites)."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> Any:
        @contextmanager
        def managed() -> Any:
            with self._connection.transaction():
                yield self._connection

        return managed()

    def close(self) -> None:
        raise AssertionError("the test fixture owns the connection lifetime")


def _insert_task_chain(conn: Connection[Any]) -> tuple[Any, ...]:
    """Insert the Profile/Workspace/Project/Repository/Task chain and return
    (task_id, workspace_id)."""
    profile_id = uuid.uuid4()
    conn.execute("insert into auth.users (id) values (%s)", (profile_id,))
    conn.execute("insert into openorc.profiles (id) values (%s)", (profile_id,))
    workspace_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.workspaces (id, owner_profile_id, name) values (%s, %s, %s)",
        (workspace_id, profile_id, "workspace"),
    )
    project_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.projects (id, workspace_id, name) values (%s, %s, %s)",
        (project_id, workspace_id, "project"),
    )
    repository_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.repositories "
        "(id, project_id, workspace_id, github_repository_id, owner_login, name, "
        "html_url, is_private) values (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            repository_id,
            project_id,
            workspace_id,
            5_000_000,
            "octocat",
            "hello-world",
            "https://github.com/octocat/hello-world",
            False,
        ),
    )
    task_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks "
        "(id, workspace_id, repository_id, github_issue_id, github_issue_number, "
        "status, source_requirements_fingerprint, state_token) "
        "values (%s, %s, %s, 9001, 42, 'planning', %s, %s)",
        (task_id, workspace_id, repository_id, "a" * 64, uuid.uuid4()),
    )
    return task_id, workspace_id


def _insert_producer_session(conn: Connection[Any], workspace_id: Any, task_id: Any) -> Any:
    """Insert one READY Producer binding and return its id."""
    connection_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.connections (id, workspace_id, adapter_type, name) "
        "values (%s, %s, 'cline', 'staged-hub')",
        (connection_id, workspace_id),
    )
    session_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.task_agent_sessions "
        "(id, workspace_id, task_id, role, connection_id, external_session_id, "
        "lifecycle_status, effective_config_snapshot, initialized_at) "
        "values (%s, %s, %s, 'producer', %s, %s, 'ready', %s, now())",
        (
            session_id,
            workspace_id,
            task_id,
            connection_id,
            "ext-" + str(session_id)[:8],
            Jsonb({"adapter": "cline"}),
        ),
    )
    return session_id


def _create_receipt(pool: Any, workspace_id: Any, task_id: Any, session_id: Any) -> Any:
    return create_task_detached_turn_receipt(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        task_agent_session_id=session_id,
        operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        original_attempt_kind=OriginalAttemptKind.EXECUTION,
        original_attempt_id=uuid.uuid4(),
        expected_formal_family="implementation_result",
    )


def _create_discussion_receipt(
    pool: Any,
    workspace_id: Any,
    task_id: Any,
    session_id: Any,
    *,
    gate_id: Any | None = None,
    family: str | None = None,
    kind: OriginalAttemptKind | None = None,
) -> Any:
    return create_task_detached_turn_receipt(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        task_agent_session_id=session_id,
        operation=PendingTaskRuntimeInteractionOperation.OWNER_REVIEWER_DISCUSSION,
        original_attempt_kind=(
            kind if kind is not None else OriginalAttemptKind.OWNER_GATE_DISCUSSION
        ),
        original_attempt_id=gate_id if gate_id is not None else uuid.uuid4(),
        expected_formal_family=(family if family is not None else "owner_reviewer_discussion"),
    )


def test_the_single_outstanding_run_invariant_is_durable_per_session(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)

    first = _create_receipt(pool, workspace_id, task_id, session_id)
    assert first.status.value == "claimed"
    assert (
        get_outstanding_task_detached_turn_receipt(pool, task_agent_session_id=session_id)
        is not None
    )

    # A concurrent second dispatch for the same session binding is rejected
    # by the partial unique index while the first run is outstanding.
    with pytest.raises(UniqueViolation):
        _create_receipt(pool, workspace_id, task_id, session_id)

    # Admitting does not free the slot; settling does.
    attached = attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=first.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-1",
    )
    assert attached is not None and attached.status.value == "admitted"
    with pytest.raises(UniqueViolation):
        _create_receipt(pool, workspace_id, task_id, session_id)

    settled = settle_task_detached_turn_receipt(
        pool,
        receipt_id=first.id,
        task_id=task_id,
        workspace_id=workspace_id,
        outcome={"settlement": "validated_result", "consumed_sequence": 7},
    )
    assert settled is not None and settled.status.value == "settled"
    assert (
        get_outstanding_task_detached_turn_receipt(pool, task_agent_session_id=session_id) is None
    )
    second = _create_receipt(pool, workspace_id, task_id, session_id)
    assert second.id != first.id


def test_the_acknowledged_runid_binds_once_per_session(conn: Connection[Any]) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)

    first = _create_receipt(pool, workspace_id, task_id, session_id)
    attached = attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=first.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-1",
    )
    assert attached is not None
    settle_task_detached_turn_receipt(
        pool,
        receipt_id=first.id,
        task_id=task_id,
        workspace_id=workspace_id,
        outcome={"settlement": "validated_result"},
    )
    second = _create_receipt(pool, workspace_id, task_id, session_id)
    # The same native run identity can never bind twice within one session.
    with pytest.raises(UniqueViolation):
        attach_task_detached_turn_acknowledgement(
            pool,
            receipt_id=second.id,
            task_id=task_id,
            workspace_id=workspace_id,
            admitted_turn_reference="run-1",
        )
    rebound = attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=second.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-2",
    )
    assert rebound is not None and rebound.admitted_turn_reference == "run-2"


def test_the_forward_only_transitions_are_one_shot_no_ops_when_raced(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)

    receipt = _create_receipt(pool, workspace_id, task_id, session_id)
    assert (
        attach_task_detached_turn_acknowledgement(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            admitted_turn_reference="run-1",
        )
        is not None
    )
    # A replayed attach is a rejected no-op that rewrites nothing.
    assert (
        attach_task_detached_turn_acknowledgement(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            admitted_turn_reference="run-2",
        )
        is None
    )
    assert (
        settle_task_detached_turn_receipt(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            outcome={"settlement": "validated_result"},
        )
        is not None
    )
    assert (
        settle_task_detached_turn_receipt(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            outcome={"settlement": "validated_result"},
        )
        is None
    )

    refused = _create_receipt(pool, workspace_id, task_id, session_id)
    settled_slot = attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=refused.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-3",
    )
    assert settled_slot is not None
    # A refusal applies only to a claimed receipt.
    assert (
        refuse_task_detached_turn_receipt(
            pool,
            receipt_id=refused.id,
            task_id=task_id,
            workspace_id=workspace_id,
            refusal_kind="hub_refused",
        )
        is None
    )


def test_the_staged_completion_is_unique_per_receipt_and_consumed_once(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)
    receipt = _create_receipt(pool, workspace_id, task_id, session_id)

    staged = stage_task_detached_turn_early_completion(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        kind=DetachedTurnObservationKind.COMPLETED,
        ordering_marker=41,
        result_candidate='{"type": "implementation_result"}',
        interrupted=False,
    )
    assert staged.ordering_marker == 41
    assert staged.interrupted is False
    # A second terminal delivery for the same single outstanding run is a
    # duplicate, never a second staged row.
    with pytest.raises(UniqueViolation):
        stage_task_detached_turn_early_completion(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            kind=DetachedTurnObservationKind.FAILED,
            ordering_marker=42,
            result_candidate=None,
            interrupted=True,
        )
    locked = get_task_detached_turn_early_completion_for_update(pool, receipt_id=receipt.id)
    assert locked is not None and locked.id == staged.id
    assert consume_task_detached_turn_early_completion(
        pool, completion_id=staged.id, receipt_id=receipt.id
    )
    # The exactly-once consumption: a second delete is a rejected no-op.
    assert not consume_task_detached_turn_early_completion(
        pool, completion_id=staged.id, receipt_id=receipt.id
    )
    assert get_task_detached_turn_early_completion_for_update(pool, receipt_id=receipt.id) is None


def test_the_subject_foreign_keys_reject_cross_task_subjects(conn: Connection[Any]) -> None:
    first_task, first_workspace = _insert_task_chain(conn)
    second_task, second_workspace = _insert_task_chain(conn)
    second_session = _insert_producer_session(conn, second_workspace, second_task)
    pool = _SingleConnectionPool(conn)
    # A receipt referencing another Task's session identity is impossible.
    with pytest.raises(ForeignKeyViolation):
        create_task_detached_turn_receipt(
            pool,
            workspace_id=first_workspace,
            task_id=first_task,
            task_agent_session_id=second_session,
            operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
            original_attempt_kind=OriginalAttemptKind.EXECUTION,
            original_attempt_id=uuid.uuid4(),
            expected_formal_family="implementation_result",
        )


def test_the_contradiction_marker_blocks_settlement(conn: Connection[Any]) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)
    receipt = _create_receipt(pool, workspace_id, task_id, session_id)
    attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-1",
    )
    marked = mark_task_detached_turn_receipt_contradicted(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
    )
    assert marked is not None and marked.contradicted_at is not None
    # A repeated contradiction is a rejected no-op; the marker is set once.
    assert (
        mark_task_detached_turn_receipt_contradicted(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
        )
        is None
    )
    # A contradicted correlation can never settle: the settlement CAS refuses
    # it, so the outstanding run stays honestly unresolved.
    assert (
        settle_task_detached_turn_receipt(
            pool,
            receipt_id=receipt.id,
            task_id=task_id,
            workspace_id=workspace_id,
            outcome={"settlement": "validated_result"},
        )
        is None
    )


def test_the_coherence_and_outcome_label_checks_reject_incoherent_rows(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)
    receipt = _create_receipt(pool, workspace_id, task_id, session_id)
    # An admitted status without a run identity violates the per-status
    # coherence CHECK (the savepoint keeps the shared test transaction usable).
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            "update openorc.task_hub_run_receipts set status = 'admitted' where id = %s",
            (receipt.id,),
        )
    attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="run-1",
    )
    # A settled receipt must carry its settlement label.
    with pytest.raises(CheckViolation), conn.transaction():
        conn.execute(
            "update openorc.task_hub_run_receipts set status = 'settled', "
            "settled_at = now() where id = %s",
            (receipt.id,),
        )
    settled = settle_task_detached_turn_receipt(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        outcome={"settlement": "validated_result"},
    )
    assert settled is not None and settled.outcome["settlement"] == "validated_result"


def test_the_discussion_receipt_identity_coherence_check_rejects_wrong_identities(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)
    gate_id = uuid.uuid4()

    receipt = _create_discussion_receipt(pool, workspace_id, task_id, session_id, gate_id=gate_id)
    assert receipt.expected_formal_family == "owner_reviewer_discussion"
    assert receipt.original_attempt_kind.value == "owner_gate_discussion"
    assert str(receipt.original_attempt_id) == str(gate_id)

    # A discussion receipt must carry the gate-bound attempt kind and the
    # dedicated non-formal family; any other pairing is a CHECK violation.
    with pytest.raises(CheckViolation), conn.transaction():
        _create_discussion_receipt(
            pool,
            workspace_id,
            task_id,
            session_id,
            gate_id=uuid.uuid4(),
            kind=OriginalAttemptKind.RUNTIME_SEND_CLAIM,
        )
    with pytest.raises(CheckViolation), conn.transaction():
        _create_discussion_receipt(
            pool,
            workspace_id,
            task_id,
            session_id,
            gate_id=uuid.uuid4(),
            family="review_result",
        )
    # A non-discussion receipt can never carry the discussion family.
    with pytest.raises(CheckViolation), conn.transaction():
        create_task_detached_turn_receipt(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            operation=PendingTaskRuntimeInteractionOperation.REVIEWER_REVIEW,
            original_attempt_kind=OriginalAttemptKind.REVIEW_ITERATION,
            original_attempt_id=uuid.uuid4(),
            expected_formal_family="owner_reviewer_discussion",
        )
    # The gate-bound receipts are queryable by their exact original attempt.
    listed = list_task_detached_turn_receipts_for_original_attempt(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        original_attempt_kind=OriginalAttemptKind.OWNER_GATE_DISCUSSION,
        original_attempt_id=gate_id,
    )
    assert [row.id for row in listed] == [receipt.id]


def test_the_admission_attempt_stamp_is_set_once_and_the_refusal_releases_the_slot(
    conn: Connection[Any],
) -> None:
    task_id, workspace_id = _insert_task_chain(conn)
    session_id = _insert_producer_session(conn, workspace_id, task_id)
    pool = _SingleConnectionPool(conn)
    receipt = _create_discussion_receipt(
        pool, workspace_id, task_id, session_id, gate_id=uuid.uuid4()
    )

    # The one-shot admission stamp: set exactly once on the claimed receipt.
    assert (
        mark_task_detached_turn_admission_attempted(
            pool, receipt_id=receipt.id, task_id=task_id, workspace_id=workspace_id
        )
        is True
    )
    stamped = get_outstanding_task_detached_turn_receipt(pool, task_agent_session_id=session_id)
    assert stamped is not None and stamped.admission_attempted_at is not None
    # A duplicate or re-delivered admission execution is a rejected no-op.
    assert (
        mark_task_detached_turn_admission_attempted(
            pool, receipt_id=receipt.id, task_id=task_id, workspace_id=workspace_id
        )
        is False
    )

    # The positively proven submission refusal releases the Reviewer
    # session's slot: the refused receipt is terminal, and the stamp stays.
    refused = refuse_task_detached_turn_receipt(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        refusal_kind="admission_submission_refused",
    )
    assert refused is not None and refused.status.value == "refused"
    assert refused.admission_attempted_at is not None
    assert (
        get_outstanding_task_detached_turn_receipt(pool, task_agent_session_id=session_id) is None
    )
    # A stamped-and-terminal receipt can never be stamped again.
    assert (
        mark_task_detached_turn_admission_attempted(
            pool, receipt_id=receipt.id, task_id=task_id, workspace_id=workspace_id
        )
        is False
    )


def test_the_stranded_initialization_maintenance_enumeration_is_scoped_and_current(
    conn: Connection[Any],
) -> None:
    """Issue #496: the exact-Task maintenance enumeration projects exactly the
    outstanding admitted initialization receipts of the addressed current
    Task — claimed, settled, and terminal-Task receipts never surface, a
    foreign Task's receipts stay out of the addressed scope, and each
    candidate carries the exact facts the maintenance consultation consumes."""
    pool = _SingleConnectionPool(conn)
    task_id, workspace_id = _insert_task_chain(conn)

    connection_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.connections (id, workspace_id, adapter_type, name) "
        "values (%s, %s, 'cline', 'staged-hub')",
        (connection_id, workspace_id),
    )

    def _connecting_session(task: Any, role: str) -> Any:
        # A CONNECTING binding deliberately carries all four initialization
        # facts NULL (the table's initialization-coherence CHECK enforces
        # it); the provisional identity lives on the receipt alone.
        session_id = uuid.uuid4()
        conn.execute(
            "insert into openorc.task_agent_sessions "
            "(id, workspace_id, task_id, role, connection_id, lifecycle_status) "
            "values (%s, %s, %s, %s, %s, 'connecting')",
            (session_id, workspace_id, task, role, connection_id),
        )
        return session_id

    def _initialization_receipt(
        task: Any, session_id: Any, provisional_id: str, *, status: str
    ) -> Any:
        receipt = create_task_detached_turn_receipt(
            pool,
            workspace_id=workspace_id,
            task_id=task,
            task_agent_session_id=session_id,
            operation=PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION,
            original_attempt_kind=OriginalAttemptKind.PLANNING_BOOTSTRAP_CLAIM,
            original_attempt_id=uuid.uuid4(),
            expected_formal_family="session_ready",
            created_external_session_id=provisional_id,
            effective_config_snapshot={"adapter": "cline", "configuration": {}},
        )
        if status in ("admitted", "settled"):
            attached = attach_task_detached_turn_acknowledgement(
                pool,
                receipt_id=receipt.id,
                task_id=task,
                workspace_id=workspace_id,
                admitted_turn_reference="run-" + provisional_id,
            )
            assert attached is not None
        if status == "settled":
            settled = settle_task_detached_turn_receipt(
                pool,
                receipt_id=receipt.id,
                task_id=task,
                workspace_id=workspace_id,
                outcome={"settlement": "observed_failure"},
            )
            assert settled is not None
        return receipt

    # The stranded Producer — a CONNECTING binding whose initialization
    # receipt was admitted — and the Reviewer whose initialization receipt is
    # still only claimed (the acknowledgement never landed).
    producer_session_id = _connecting_session(task_id, "producer")
    stranded = _initialization_receipt(
        task_id, producer_session_id, "ext-init-stranded", status="admitted"
    )
    reviewer_session_id = _connecting_session(task_id, "reviewer")
    _initialization_receipt(task_id, reviewer_session_id, "ext-init-claimed", status="claimed")

    # A second Task in the same Workspace whose initialization receipt is
    # already settled terminal history.
    second_task_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks "
        "(id, workspace_id, repository_id, github_issue_id, github_issue_number, "
        "status, source_requirements_fingerprint, state_token) "
        "select %s, workspace_id, repository_id, 9002, 43, 'planning', "
        "source_requirements_fingerprint, %s from openorc.tasks where id = %s",
        (second_task_id, uuid.uuid4(), task_id),
    )
    settled_session_id = _connecting_session(second_task_id, "producer")
    _initialization_receipt(
        second_task_id, settled_session_id, "ext-init-settled", status="settled"
    )

    candidates = list_stranded_initialization_recovery_candidates(
        pool, workspace_id=workspace_id, task_id=task_id
    )

    # Only the addressed Task's admitted receipt is a candidate, with the
    # exact facts the consultation consumes.
    assert [
        (
            candidate.receipt_id,
            candidate.task_id,
            candidate.task_agent_session_id,
            candidate.connection_id,
            candidate.provisional_external_session_id,
            candidate.admitted_turn_reference,
        )
        for candidate in candidates
    ] == [
        (
            stranded.id,
            task_id,
            producer_session_id,
            connection_id,
            "ext-init-stranded",
            "run-ext-init-stranded",
        )
    ]

    # The addressed scope is exact: the other Task's settled history never
    # surfaces.
    assert (
        list_stranded_initialization_recovery_candidates(
            pool, workspace_id=workspace_id, task_id=second_task_id
        )
        == []
    )

    # A terminal Task's receipts never surface, whatever their status. The
    # settled lifecycle invariant requires archived history for a terminal
    # status, so the archival instant is set together with the status.
    conn.execute(
        "update openorc.tasks set status = 'cancelled', archived_at = now() where id = %s",
        (task_id,),
    )
    assert (
        list_stranded_initialization_recovery_candidates(
            pool, workspace_id=workspace_id, task_id=task_id
        )
        == []
    )


def test_the_restart_candidate_selection_excludes_archived_subjects_before_the_limit(
    conn: Connection[Any],
) -> None:
    """Issue #608: the owning Task's archival predicate is applied in the same
    selection that bounds the restart-reconciliation candidates, so a
    deliberately retained abandoned claimed receipt (issue #575) of an
    archived Task can never consume the host's bounded startup budget while
    a current Task's eligible receipt is still recovered."""
    archived_task_id, archived_workspace_id = _insert_task_chain(conn)
    current_task_id, current_workspace_id = _insert_task_chain(conn)
    archived_session = _insert_producer_session(conn, archived_workspace_id, archived_task_id)
    current_session = _insert_producer_session(conn, current_workspace_id, current_task_id)
    pool = _SingleConnectionPool(conn)
    archived_receipt = _create_receipt(
        pool, archived_workspace_id, archived_task_id, archived_session
    )
    current_receipt = _create_receipt(pool, current_workspace_id, current_task_id, current_session)
    # Deterministic claimed_at ordering: the archived attempt's retained
    # receipt is deliberately the OLDER candidate.
    conn.execute(
        "update openorc.task_hub_run_receipts set claimed_at = %s where id = %s",
        (datetime.now(UTC) - timedelta(minutes=10), archived_receipt.id),
    )
    conn.execute(
        "update openorc.task_hub_run_receipts set claimed_at = %s where id = %s",
        (datetime.now(UTC), current_receipt.id),
    )
    conn.execute(
        "update openorc.tasks set status = 'cancelled', archived_at = now() where id = %s",
        (archived_task_id,),
    )

    # One bounded slot selects the exact eligible current receipt; the older
    # archived attempt's receipt is excluded by the selection itself and can
    # never occupy (or starve) the budget.
    candidates = list_outstanding_turn_observation_candidates(pool, limit=1)
    assert [candidate.receipt_id for candidate in candidates] == [current_receipt.id]
    assert candidates[0].task_id == current_task_id
    assert candidates[0].task_agent_session_id == current_session

    # The archival test is archived_at only: unarchive the Task (restoring a
    # current nonterminal state) and both receipts are candidates again,
    # oldest first.
    conn.execute(
        "update openorc.tasks set status = 'planning', archived_at = null where id = %s",
        (archived_task_id,),
    )
    both = list_outstanding_turn_observation_candidates(pool, limit=10)
    assert [candidate.receipt_id for candidate in both] == [
        archived_receipt.id,
        current_receipt.id,
    ]
