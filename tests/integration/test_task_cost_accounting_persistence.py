"""Durable cost-accounting facts and the atomic cost-limit block (issue #240).

The targeted real-Postgres checks the Pre-F cost-accounting seam owns:

- the additive migrations carry their durable constraints: the
  nullable-positive Workspace default and Task authorized budgets, the
  coherent nonnegative session cost checkpoint pair, and the additive
  ``cost_limit`` TaskBlock reason;
- the exact-scope high-water session checkpoint advances only on a
  strictly greater amount for the exact binding tuple, classifies a valid
  matched-but-not-advanced observation (equal or lower) apart from a
  stale/foreign one that matches no row (issue #444), and never reduces
  the retained amount;
- the retained-cost aggregate is role-agnostic and sums every
  TaskAgentSession matching the Task by ownership only;
- the Owner-authorized ``COST_LIMIT`` block composes atomically through
  the shared E10b machinery; a forced failure rolls the whole decision
  back; an already-blocked Task never receives a duplicate block, duplicate
  intent, or new interrupt.

No live GitHub, runtime, or Supabase access; the suite consumes the
explicitly supplied non-production branch database per
``tests/integration/conftest.py``.
"""

from __future__ import annotations

import uuid
from decimal import Decimal
from typing import Any, LiteralString, cast

import pytest
from psycopg import Connection

from openorc.domain.blocks import TaskBlockReason
from openorc.domain.detached_turns import TaskDetachedTurnReceiptStatus
from openorc.domain.operational_failures import OriginalAttemptKind
from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.persistence import (
    detached_turns as receipt_repositories,
)
from openorc.persistence import (
    sessions as session_repositories,
)
from openorc.persistence.pool import DatabasePool
from openorc.services import event_coordination
from openorc.services.task_abort import (
    CostLimitBlockOutcomeKind,
    apply_owner_authorized_cost_limit_block,
)
from openorc.services.task_cost_accounting import (
    SessionCostObservationKind,
    observe_session_usage,
)
from openorc.services.transaction_composition import composed_transaction
from tests.integration.persistence_fixtures import (
    _insert_connection,
    _insert_installation,
    _insert_profile,
    _insert_ready_session,
    _insert_repository,
    _insert_task,
    _insert_workspace,
    _SingleConnectionPool,
)

pytestmark = pytest.mark.integration

_BUDGET = Decimal("25.00")


def _budget_task(conn: Connection[Any], *, task_id: uuid.UUID, budget: Decimal | None) -> None:
    conn.execute(
        "update openorc.tasks set authorized_task_budget_usd = %s where id = %s",
        (budget, task_id),
    )


def _insert_extra_task(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int,
) -> uuid.UUID:
    """One additional Task on the same repository with its own stable issue identity."""
    task_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.tasks "
        "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
        "source_requirements_fingerprint) "
        "values (%s, %s, %s, %s, %s, 'planning', %s)",
        (task_id, workspace_id, repository_id, github_issue_id, github_issue_id % 1000, "a" * 64),
    )
    return task_id


def _insert_open_execution(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    task_id: uuid.UUID,
    producer_session_id: uuid.UUID,
) -> uuid.UUID:
    execution_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.executions "
        "(id, workspace_id, task_id, producer_session_id, execution_number, status) "
        "values (%s, %s, %s, %s, 1, 'running')",
        (execution_id, workspace_id, task_id, producer_session_id),
    )
    return execution_id


def _scalar(conn: Connection[Any], sql: LiteralString, params: tuple[Any, ...]) -> Any:
    """One scalar durable read with an asserted row, for state assertions.

    ``sql`` is repository/test-controlled literal SQL (the driver's
    ``LiteralString`` injection-safe query contract), never external input.
    """
    row = conn.execute(sql, params).fetchone()
    assert row is not None
    return row[0]


def _seed_budgeted_task(
    conn: Connection[Any],
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    """One Workspace, one budgeted ``planning`` Task, one ready Producer session."""
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, profile_id)
    connection_id = _insert_connection(conn, workspace_id=workspace_id)
    installation_id = _insert_installation(conn, workspace_id=workspace_id)
    repository_id = _insert_repository(
        conn, workspace_id=workspace_id, github_installation_id=installation_id
    )
    task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
    _budget_task(conn, task_id=task_id, budget=_BUDGET)
    producer_session_id = _insert_ready_session(
        conn,
        workspace_id=workspace_id,
        task_id=task_id,
        connection_id=connection_id,
        role="producer",
        external_session_id="external-producer-session",
    )
    return workspace_id, task_id, connection_id, producer_session_id


def _admitted_receipt(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    task_id: uuid.UUID,
    session_id: uuid.UUID,
) -> uuid.UUID:
    """Seed one durable admitted detached-turn receipt for the exact session."""
    pool = cast(DatabasePool, _SingleConnectionPool(conn))
    receipt = receipt_repositories.create_task_detached_turn_receipt(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        task_agent_session_id=session_id,
        operation=PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION,
        original_attempt_kind=OriginalAttemptKind.EXECUTION,
        original_attempt_id=uuid.uuid4(),
        expected_formal_family="implementation_result",
    )
    attached = receipt_repositories.attach_task_detached_turn_acknowledgement(
        pool,
        receipt_id=receipt.id,
        task_id=task_id,
        workspace_id=workspace_id,
        admitted_turn_reference="hub-run-cost-1",
    )
    assert attached is not None
    assert attached.status is TaskDetachedTurnReceiptStatus.ADMITTED
    return receipt.id


def _observe_crossing(
    pool: DatabasePool,
    *,
    workspace_id: uuid.UUID,
    task_id: uuid.UUID,
    session_id: uuid.UUID,
    connection_id: uuid.UUID,
    receipt_id: uuid.UUID | None,
) -> Any:
    """One live crossing observation of the effective threshold."""
    return observe_session_usage(
        pool,
        workspace_id=workspace_id,
        task_id=task_id,
        task_agent_session_id=session_id,
        connection_id=connection_id,
        aggregate_total_cost=Decimal("26.00"),
        eligible_operation_receipt_id=receipt_id,
    )


def _apply_cost_block(
    pool: DatabasePool,
    *,
    workspace_id: uuid.UUID,
    task_id: uuid.UUID,
    receipt_id: uuid.UUID,
) -> Any:
    """The trusted internal blocking admission inside one composed transaction."""
    with composed_transaction(pool) as transaction_pool:
        return apply_owner_authorized_cost_limit_block(
            transaction_pool,
            workspace_id=workspace_id,
            task_id=task_id,
            observing_task_agent_session_id=uuid.uuid4(),
            eligible_operation_receipt_id=receipt_id,
        )


class TestMigrationConstraints:
    def test_the_workspace_default_budget_is_nullable_and_strictly_positive(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        conn.execute(
            "update openorc.workspaces set default_task_budget_usd = %s where id = %s",
            (_BUDGET, workspace_id),
        )
        row = conn.execute(
            "select default_task_budget_usd from openorc.workspaces where id = %s",
            (workspace_id,),
        ).fetchone()
        assert row is not None and row[0] == _BUDGET
        # Zero and negative values are configuration errors, not "unlimited".
        for bad in (Decimal("0.00"), Decimal("-1.00")):
            with pytest.raises(Exception):  # noqa: B017, PT011 - durable CHECK rejection
                conn.execute(
                    "update openorc.workspaces set default_task_budget_usd = %s where id = %s",
                    (bad, workspace_id),
                )

    def test_the_task_authorized_budget_rejects_a_never_started_value(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        conn.execute("update openorc.tasks set status = 'ready_to_plan' where id = %s", (task_id,))
        # A ready_to_plan row cannot carry an authorization: the capture
        # commits only together with the guarded start transition.
        with pytest.raises(Exception):  # noqa: B017, PT011 - durable CHECK rejection
            conn.execute(
                "update openorc.tasks set authorized_task_budget_usd = %s where id = %s",
                (_BUDGET, task_id),
            )

    def test_the_session_cost_checkpoint_is_a_coherent_nonnegative_pair(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        connection_id = _insert_connection(conn, workspace_id=workspace_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        session_id = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="producer",
            external_session_id="external-producer-session",
        )
        # Both NULL is the ordinary unobserved state; a zero reading is a
        # legitimate reported value, and a negative one is not.
        conn.execute(
            "update openorc.task_agent_sessions "
            "set retained_cost_usd = %s, cost_observed_at = now() where id = %s",
            (Decimal("0.00"), session_id),
        )
        with pytest.raises(Exception):  # noqa: B017, PT011 - durable CHECK rejection
            conn.execute(
                "update openorc.task_agent_sessions "
                "set retained_cost_usd = %s, cost_observed_at = now() where id = %s",
                (Decimal("-0.01"), session_id),
            )

    def test_cost_limit_is_a_durable_block_reason(self, conn: Connection[Any]) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        conn.execute(
            "insert into openorc.task_blocks (workspace_id, task_id, reason, context) "
            "values (%s, %s, 'cost_limit', '{}'::jsonb)",
            (workspace_id, task_id),
        )
        with pytest.raises(Exception):  # noqa: B017, PT011 - durable CHECK rejection
            conn.execute(
                "insert into openorc.task_blocks (workspace_id, task_id, reason, context) "
                "values (%s, %s, 'review_iteration_limit', '{}'::jsonb)",
                (workspace_id, task_id),
            )


class TestSessionCostCheckpoint:
    def test_the_high_water_checkpoint_rejects_lower_equal_and_foreign_observations(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        connection_id = _insert_connection(conn, workspace_id=workspace_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        session_id = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="producer",
            external_session_id="external-producer-session",
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))

        first = session_repositories.checkpoint_task_agent_session_cost(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            connection_id=connection_id,
            retained_cost_usd=Decimal("1.50"),
        )
        assert first.matched and first.updated
        assert first.session is not None
        assert first.session.retained_cost_usd == Decimal("1.50")
        assert first.session.cost_observed_at is not None

        # A lower (Hub-reset) or equal reading is still a valid observation
        # of the exact row, but it never rewrites the high water and never
        # restamps the observation instant (issue #444).
        for not_higher in (Decimal("1.50"), Decimal("0.50")):
            outcome = session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=session_id,
                connection_id=connection_id,
                retained_cost_usd=not_higher,
            )
            assert outcome.matched and not outcome.updated
        reloaded = conn.execute(
            "select retained_cost_usd, cost_observed_at from openorc.task_agent_sessions "
            "where id = %s",
            (session_id,),
        ).fetchone()
        assert reloaded is not None
        assert reloaded[0] == Decimal("1.50")
        assert reloaded[1] is not None

        # A strictly greater reading advances the high water.
        higher = session_repositories.checkpoint_task_agent_session_cost(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            connection_id=connection_id,
            retained_cost_usd=Decimal("2.00"),
        )
        assert higher.matched and higher.updated
        assert higher.session is not None
        assert higher.session.retained_cost_usd == Decimal("2.00")

        # Foreign observations (cross-Task) match no row and write nothing.
        other_task = _insert_extra_task(
            conn, workspace_id=workspace_id, repository_id=repository_id, github_issue_id=7703
        )
        foreign = session_repositories.checkpoint_task_agent_session_cost(
            pool,
            workspace_id=workspace_id,
            task_id=other_task,
            task_agent_session_id=session_id,
            connection_id=connection_id,
            retained_cost_usd=Decimal("99.00"),
        )
        assert not foreign.matched
        assert foreign.session is None
        assert not foreign.updated


class TestRoleAgnosticAggregation:
    def test_the_aggregate_sums_every_task_session_by_ownership_only(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        connection_id = _insert_connection(conn, workspace_id=workspace_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        producer_session_id = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="producer",
            external_session_id="external-producer-session",
        )
        reviewer_session_id = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="reviewer",
            external_session_id="external-reviewer-session",
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        for session_id, amount in (
            (producer_session_id, Decimal("10.25")),
            (reviewer_session_id, Decimal("5.10")),
        ):
            assert (
                session_repositories.checkpoint_task_agent_session_cost(
                    pool,
                    workspace_id=workspace_id,
                    task_id=task_id,
                    task_agent_session_id=session_id,
                    connection_id=connection_id,
                    retained_cost_usd=amount,
                ).matched
                is True
            )
        # A third binding row on a foreign Task is never added: ownership is
        # the Task, not a role list. (The v1 durable schema admits exactly
        # one binding per (task, role), so cross-role coverage here is the
        # role-agnosticism proof; the aggregation statement itself carries
        # no role predicate anywhere.)
        other_task = _insert_extra_task(
            conn, workspace_id=workspace_id, repository_id=repository_id, github_issue_id=7704
        )
        foreign_session = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=other_task,
            connection_id=connection_id,
            role="producer",
            external_session_id="foreign-session",
        )
        assert (
            session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=other_task,
                task_agent_session_id=foreign_session,
                connection_id=connection_id,
                retained_cost_usd=Decimal("99.00"),
            ).matched
            is True
        )

        costs = session_repositories.sum_task_retained_session_costs(pool, task_id=task_id)
        assert costs.known_total_usd == Decimal("15.35")
        assert costs.has_unobserved_sessions is False

    def test_unknown_constituents_stay_unknown_and_never_zero(self, conn: Connection[Any]) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        connection_id = _insert_connection(conn, workspace_id=workspace_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = _insert_task(conn, workspace_id=workspace_id, repository_id=repository_id)
        producer_session_id = _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="producer",
            external_session_id="external-producer-session",
        )
        _insert_ready_session(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            connection_id=connection_id,
            role="reviewer",
            external_session_id="external-reviewer-session",
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        assert (
            session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=producer_session_id,
                connection_id=connection_id,
                retained_cost_usd=Decimal("3.00"),
            ).matched
            is True
        )

        costs = session_repositories.sum_task_retained_session_costs(pool, task_id=task_id)
        assert costs.known_total_usd == Decimal("3.00")
        # The unobserved Reviewer binding keeps the aggregate truthful: it
        # is a known lower bound with unknown constituents, never billing.
        assert costs.has_unobserved_sessions is True


class TestAtomicCostLimitBlock:
    def test_the_cost_limit_block_composes_atomically_with_owner_attribution(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workspace_id, task_id, connection_id, producer_session_id = _seed_budgeted_task(conn)
        owner_profile_id = _scalar(
            conn,
            "select owner_profile_id from openorc.workspaces where id = %s",
            (workspace_id,),
        )
        producer_external = "external-producer-session"
        receipt_id = _admitted_receipt(
            conn, workspace_id=workspace_id, task_id=task_id, session_id=producer_session_id
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        assert (
            session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=producer_session_id,
                connection_id=connection_id,
                retained_cost_usd=Decimal("25.00"),
            ).matched
            is True
        )
        token_before = _scalar(
            conn, "select state_token from openorc.tasks where id = %s", (task_id,)
        )

        result = _observe_crossing(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            session_id=producer_session_id,
            connection_id=connection_id,
            receipt_id=receipt_id,
        )

        assert result.kind is SessionCostObservationKind.BLOCKED
        assert result.task is not None and result.task.status.value == "blocked"
        assert result.task_block is not None
        assert result.task_block.reason is TaskBlockReason.COST_LIMIT
        assert len(result.interrupt_dispatches) == 1
        intent, external_session_id = result.interrupt_dispatches[0]
        assert external_session_id == producer_external
        assert intent.requested_by_profile_id == owner_profile_id
        assert (
            _scalar(conn, "select state_token from openorc.tasks where id = %s", (task_id,))
            != token_before
        )

        # The committed facts: one current COST_LIMIT block with the safe
        # owner_abort context, one OWNER task_blocked audit, one unsettled
        # exact-session intent requested by the DB-derived Workspace Owner.
        block_row = conn.execute(
            "select reason, context, resolved_at from openorc.task_blocks where task_id = %s",
            (task_id,),
        ).fetchall()
        assert len(block_row) == 1
        assert block_row[0][0] == "cost_limit"
        assert block_row[0][1]["control"] == "owner_abort"
        assert block_row[0][1]["authorized_budget_usd"] == str(_BUDGET)
        assert block_row[0][2] is None
        event_row = conn.execute(
            "select actor_type, actor_id from openorc.workflow_events "
            "where task_id = %s and event_type = 'task_blocked'",
            (task_id,),
        ).fetchall()
        assert event_row == [("owner", str(owner_profile_id))]
        intent_row = conn.execute(
            "select requested_by_profile_id, status from openorc.task_interrupt_intents "
            "where task_id = %s",
            (task_id,),
        ).fetchall()
        assert intent_row == [(owner_profile_id, "unsettled")]
        # The F3 composition also committed the pending Level 3-selected
        # COST_LIMIT gate (F8b, issue #287) bound to the block as its only
        # subject, with its OWNER owner_gate_created audit, installed as
        # the Task's current gate.
        gate_row = conn.execute(
            "select id, gate_type, status, task_block_id "
            "from openorc.owner_gates where task_id = %s",
            (task_id,),
        ).fetchall()
        assert len(gate_row) == 1
        gate_id, gate_type, gate_status, gate_block_id = gate_row[0]
        assert gate_type == "cost_limit" and gate_status == "pending"
        assert gate_block_id == (
            _scalar(conn, "select id from openorc.task_blocks where task_id = %s", (task_id,))
        )
        # The installed gate is the Task's current OwnerGate pointer.
        assert (
            _scalar(
                conn, "select current_owner_gate_id from openorc.tasks where id = %s", (task_id,)
            )
            == gate_id
        )
        gate_event_row = conn.execute(
            "select actor_type, actor_id from openorc.workflow_events "
            "where task_id = %s and event_type = 'owner_gate_created'",
            (task_id,),
        ).fetchall()
        assert gate_event_row == [("owner", str(owner_profile_id))]

        # A replay (concurrent worker, restarted callback) never duplicates
        # the block, the gate, the intent, or the audit.
        replay = _observe_crossing(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            session_id=producer_session_id,
            connection_id=connection_id,
            receipt_id=receipt_id,
        )
        assert replay.kind is SessionCostObservationKind.ALREADY_BLOCKED
        assert replay.interrupt_dispatches == ()
        assert (
            _scalar(conn, "select count(*) from openorc.task_blocks where task_id = %s", (task_id,))
            == 1
        )
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.task_interrupt_intents where task_id = %s",
                (task_id,),
            )
            == 1
        )
        assert (
            _scalar(conn, "select count(*) from openorc.owner_gates where task_id = %s", (task_id,))
            == 1
        )
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.workflow_events where task_id = %s "
                "and event_type = 'task_blocked'",
                (task_id,),
            )
            == 1
        )
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.workflow_events where task_id = %s "
                "and event_type = 'owner_gate_created'",
                (task_id,),
            )
            == 1
        )

    def test_an_idle_task_crossing_is_not_blocked(self, conn: Connection[Any]) -> None:
        workspace_id, task_id, connection_id, producer_session_id = _seed_budgeted_task(conn)
        # The idle-at-a-pending-Owner-gate scenario: the Task waits for its
        # Owner with no proven observing-operation eligibility. Under the
        # amended contract (issues #291/#444) a crossing without proven
        # observing-operation eligibility composes NO block at all — the
        # truthful checkpoint stands and enforcement defers to the next
        # active turn.
        conn.execute(
            "update openorc.tasks set status = 'waiting_for_owner' where id = %s",
            (task_id,),
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        assert (
            session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=producer_session_id,
                connection_id=connection_id,
                retained_cost_usd=Decimal("25.00"),
            ).matched
            is True
        )

        result = _observe_crossing(
            pool,
            workspace_id=workspace_id,
            task_id=task_id,
            session_id=producer_session_id,
            connection_id=connection_id,
            receipt_id=None,
        )

        # No proven observing-operation eligibility: no block is composed,
        # no interrupt exists, and the Task stays exactly where it was.
        assert result.kind is SessionCostObservationKind.TASK_NOT_CURRENT
        assert result.task is not None
        assert result.task_block is None
        assert result.interrupt_dispatches == ()
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.task_blocks where task_id = %s",
                (task_id,),
            )
            == 0
        )
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.task_interrupt_intents where task_id = %s",
                (task_id,),
            )
            == 0
        )
        assert (
            _scalar(conn, "select status from openorc.tasks where id = %s", (task_id,))
            == "waiting_for_owner"
        )
        # No gate was installed and no audit event exists for a crossing
        # that composed nothing.
        assert (
            _scalar(conn, "select count(*) from openorc.owner_gates where task_id = %s", (task_id,))
            == 0
        )

    def test_a_forced_failure_rolls_back_the_whole_decision(
        self, conn: Connection[Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        workspace_id, task_id, connection_id, producer_session_id = _seed_budgeted_task(conn)
        # The eligible active-work subject (issue #291): the amended
        # composition composes no block for a target-free crossing, so the
        # forced-failure rollback needs the durable in-flight fact — the
        # same open anchored Execution the successful atomic-composition
        # test seeds — to reach the deliberately failing audit writer.
        _insert_open_execution(
            conn,
            workspace_id=workspace_id,
            task_id=task_id,
            producer_session_id=producer_session_id,
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))
        assert (
            session_repositories.checkpoint_task_agent_session_cost(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                task_agent_session_id=producer_session_id,
                connection_id=connection_id,
                retained_cost_usd=Decimal("25.00"),
            ).matched
            is True
        )
        token_before = _scalar(
            conn, "select state_token from openorc.tasks where id = %s", (task_id,)
        )

        def _explode(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("forced audit failure")

        monkeypatch.setattr(event_coordination, "record_task_blocked_event", _explode)
        receipt_id = _admitted_receipt(
            conn, workspace_id=workspace_id, task_id=task_id, session_id=producer_session_id
        )
        with pytest.raises(RuntimeError, match="forced audit failure"):
            _observe_crossing(
                pool,
                workspace_id=workspace_id,
                task_id=task_id,
                session_id=producer_session_id,
                connection_id=connection_id,
                receipt_id=receipt_id,
            )

        # The whole composition rolled back: no block, no status rotation,
        # no audit, no intent — and the checkpointed cost fact is the only
        # surviving write of the earlier transaction.
        monkeypatch.undo()
        assert (
            _scalar(conn, "select count(*) from openorc.task_blocks where task_id = %s", (task_id,))
            == 0
        )
        assert (
            _scalar(
                conn,
                "select count(*) from openorc.task_interrupt_intents where task_id = %s",
                (task_id,),
            )
            == 0
        )
        assert (
            _scalar(conn, "select count(*) from openorc.owner_gates where task_id = %s", (task_id,))
            == 0
        )
        task_row = conn.execute(
            "select status, state_token, authorized_task_budget_usd from openorc.tasks "
            "where id = %s",
            (task_id,),
        ).fetchone()
        assert task_row is not None
        assert task_row[0] == "planning"
        assert task_row[1] == token_before
        assert task_row[2] == _BUDGET

    def test_disabled_archived_and_thresholdless_subjects_are_no_ops(
        self, conn: Connection[Any]
    ) -> None:
        profile_id = _insert_profile(conn)
        workspace_id = _insert_workspace(conn, profile_id)
        installation_id = _insert_installation(conn, workspace_id=workspace_id)
        repository_id = _insert_repository(
            conn, workspace_id=workspace_id, github_installation_id=installation_id
        )
        pool = cast(DatabasePool, _SingleConnectionPool(conn))

        # No standing authorization: no policy decision is ever invented.
        unauthorized_task = _insert_task(
            conn, workspace_id=workspace_id, repository_id=repository_id
        )
        assert (
            _apply_cost_block(
                pool,
                workspace_id=workspace_id,
                task_id=unauthorized_task,
                receipt_id=uuid.uuid4(),
            ).kind
            is CostLimitBlockOutcomeKind.NOT_APPLICABLE
        )

        # A foreign Task identity under the same lock is classified, never
        # guessed around.
        _budget_task(conn, task_id=unauthorized_task, budget=_BUDGET)
        foreign_workspace = _insert_workspace(conn, profile_id)
        assert (
            _apply_cost_block(
                pool,
                workspace_id=foreign_workspace,
                task_id=unauthorized_task,
                receipt_id=uuid.uuid4(),
            ).kind
            is CostLimitBlockOutcomeKind.NOT_APPLICABLE
        )

        # A threshold no longer true under the lock refuses to manufacture
        # a blocking decision from earlier, weaker observations.
        budgeted_task = _insert_extra_task(
            conn, workspace_id=workspace_id, repository_id=repository_id, github_issue_id=7705
        )
        _budget_task(conn, task_id=budgeted_task, budget=_BUDGET)
        assert (
            _apply_cost_block(
                pool,
                workspace_id=workspace_id,
                task_id=budgeted_task,
                receipt_id=uuid.uuid4(),
            ).kind
            is CostLimitBlockOutcomeKind.NOT_APPLICABLE
        )
