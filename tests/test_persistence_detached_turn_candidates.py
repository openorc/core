"""Deterministic persistence tests for the detached-turn observation candidates (issue #608).

The ordinary suite cannot execute Postgres; these tests use a fake
pool/connection seam to prove the restart-reconciliation candidate
listing's durable contract: the owning Task's archival boundary is applied
in the same WHERE clause BEFORE the bounded limit — a retained abandoned
claimed/admitted receipt of an archived Task (issue #575) can never consume
the host's restart budget — while a terminalized Task that has not yet been
archived keeps its exact eligible receipts recoverable, and the candidate
rows map onto the typed projection with both external-identity shapes.
Database constraint and selection behavior are proven against a real
database by the integration-marked suite.
"""

from __future__ import annotations

from typing import Any, cast
from uuid import UUID, uuid4

from openorc.domain.pending_interactions import PendingTaskRuntimeInteractionOperation
from openorc.persistence.detached_turns import (
    OutstandingTurnObservationCandidate,
    list_outstanding_turn_observation_candidates,
)
from openorc.persistence.pool import DatabasePool


class FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows or [])


class FakeConnection:
    """Records executed SQL and returns canned rows."""

    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.rows = rows
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> FakeCursor:
        self.executed.append((sql, params))
        return FakeCursor(self.rows)


class FakePool:
    def __init__(self, conn: FakeConnection) -> None:
        self._conn = conn

    def connection(self) -> Any:
        from contextlib import contextmanager

        @contextmanager
        def managed() -> Any:
            yield self._conn

        return managed()


def _pool(conn: FakeConnection) -> DatabasePool:
    return cast(DatabasePool, FakePool(conn))


def _candidate_row(
    *,
    receipt_id: UUID | None = None,
    operation: str = "implementation_dispatch",
    bound_external: str | None = "external-1",
    provisional_external: str | None = None,
) -> tuple[Any, ...]:
    receipt_id = receipt_id if receipt_id is not None else uuid4()
    return (
        receipt_id,
        uuid4(),
        uuid4(),
        uuid4(),
        provisional_external,
        operation,
        uuid4(),
        bound_external,
    )


def test_the_archival_predicate_is_applied_in_the_selection_before_the_limit() -> None:
    conn = FakeConnection(rows=[])
    pool = _pool(conn)

    list_outstanding_turn_observation_candidates(pool, limit=7)

    (sql, params) = conn.executed[0]
    normalized = " ".join(sql.split())
    # The owning Task join carries the composite scoping and the archival
    # test — archival only, never primary status — inside the same WHERE
    # clause the claimed/admitted filter and the bounded limit live in.
    assert "join openorc.tasks t" in normalized
    assert "on t.id = r.task_id" in normalized
    assert "t.workspace_id = r.workspace_id" in normalized
    assert "t.archived_at is null" in normalized
    assert normalized.index("t.archived_at is null") < normalized.index("limit")
    assert normalized.index("t.archived_at is null") < normalized.index("order by")
    assert "r.status in ('claimed', 'admitted')" in normalized
    assert params == (7,)


def test_a_candidate_row_maps_both_external_identity_shapes() -> None:
    receipt_id = uuid4()
    workspace_id = uuid4()
    task_id = uuid4()
    session_id = uuid4()
    connection_id = uuid4()
    conn = FakeConnection(
        rows=[
            (
                receipt_id,
                workspace_id,
                task_id,
                session_id,
                None,
                PendingTaskRuntimeInteractionOperation.IMPLEMENTATION_EXECUTION.value,
                connection_id,
                "external-bound",
            ),
            (
                uuid4(),
                workspace_id,
                task_id,
                session_id,
                "provisional-external",
                PendingTaskRuntimeInteractionOperation.SESSION_INITIALIZATION.value,
                connection_id,
                None,
            ),
        ]
    )
    pool = _pool(conn)

    candidates = list_outstanding_turn_observation_candidates(pool, limit=10)

    assert candidates == [
        OutstandingTurnObservationCandidate(
            receipt_id=receipt_id,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            connection_id=connection_id,
            session_bound_external_session_id="external-bound",
            provisional_external_session_id=None,
        ),
        OutstandingTurnObservationCandidate(
            receipt_id=candidates[1].receipt_id,
            workspace_id=workspace_id,
            task_id=task_id,
            task_agent_session_id=session_id,
            connection_id=connection_id,
            session_bound_external_session_id=None,
            provisional_external_session_id="provisional-external",
        ),
    ]


def test_the_limit_must_be_a_positive_integer() -> None:
    conn = FakeConnection(rows=[])
    pool = _pool(conn)

    import pytest

    with pytest.raises(ValueError, match="positive integer"):
        list_outstanding_turn_observation_candidates(pool, limit=0)
    with pytest.raises(ValueError, match="positive integer"):
        list_outstanding_turn_observation_candidates(pool, limit=True)  # type: ignore[arg-type]
    assert conn.executed == []
