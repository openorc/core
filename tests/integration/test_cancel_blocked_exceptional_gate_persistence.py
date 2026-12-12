"""Durable atomicity of the Owner cancellation over an exceptional BLOCKED gate (issue #278).

The targeted real-Postgres checks the unified Owner Cancel command owns
over the #258 exceptional blocking foundation:

- the unified ``cancel_task`` command resolves a safely settled ``BLOCKED``
  Task's exact current exceptional gate ``CANCELLED`` with its ``decided_at``
  stamp, commits the exact-Task terminalization commitment ``CANCELLED``
  with its OWNER provenance on the post-resolution rotated token, clears
  the current-gate pointer, and commits exactly the gate-resolution and
  terminal audit events — all atomically; the returned Task is the
  terminalization commitment carrier (issue #317) and the final archived
  CANCELLED state is re-read from Postgres after the terminal finalization;
- the gate's bound TaskBlock stays unresolved history and the archival
  never rewrites it;
- a stale replay with the pre-cancellation token applies nothing;
- the #491 commit-boundary regression: the committed pre-archival
  intermediate state — blocked Task, resolved gate, cleared pointer,
  committed terminalization commitment — satisfies every deferred
  constraint when they are forced (``SET CONSTRAINTS ALL IMMEDIATE``),
  which is the exact committed-state boundary the deployed pre-#317
  invariant rejected at COMMIT, and the subsequent authoritative final
  archival commits atomically through the existing finalization
  submission seam (the accepted delivery defers the finalizer, so the
  intermediate state is observable before the archival);
- exceptional BLOCKED cancellation never reaches the delegating E5/E7
  ``cancel_task_composition`` seam: the unified command owns the
  canonical-PR preflight, the confirmed-merge precedence, and the durable
  close obligation.

No live GitHub, runtime, or Supabase Auth access: the fixture Task carries
no canonical pull request, so the unified command's pre-decision
reconciliation and the post-commit closure attempt never invoke the
recorded fake client. The suite consumes the explicitly supplied
non-production branch database per ``tests/integration/conftest.py``.
"""

from __future__ import annotations

import uuid
from typing import Any, cast

import pytest
from psycopg import Connection

from openorc.domain.blocks import TaskBlockReason
from openorc.domain.gates import OwnerGateStatus, OwnerGateType
from openorc.domain.tasks import TaskStatus, TaskTerminalizationOrigin
from openorc.persistence import tasks as task_repositories
from openorc.persistence.blocks import list_task_blocks
from openorc.persistence.gates import get_owner_gate
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import StaleOperationError
from openorc.services.task_cancellation import cancel_task
from openorc.services.task_terminal_finalization import (
    TerminalFinalizationKind,
    TerminalFinalizationSubmissionOutcome,
    finalize_task_terminalization,
)
from tests.integration.test_blocked_task_gate_invariant_persistence import _flush
from tests.integration.test_exceptional_block_gate_persistence import (
    _event_counts,
    _install,
    _task_fixture,
)

pytestmark = pytest.mark.integration


class _NoGithub:
    """A recording fake proving the PR-less cancellation calls GitHub never."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        def _record(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)

        return _record


def _blocked_facts(conn: Connection[Any]) -> dict[str, Any]:
    """One Workspace whose Task is exceptionally blocked with a current gate."""
    facts = _task_fixture(conn, status=TaskStatus.IMPLEMENTING)
    pool = cast(DatabasePool, facts["pool"])
    installation = _install(pool, facts)
    facts["installation"] = installation
    facts["state_token"] = installation.task.state_token
    return facts


def _cancel(
    pool: DatabasePool,
    facts: dict[str, Any],
    *,
    expected_state_token: Any,
    github: Any,
    terminal_finalization_submission: Any = None,
) -> Any:
    return cancel_task(
        pool,
        github,
        cast(Any, object()),
        profile_id=cast(uuid.UUID, facts["profile_id"]),
        workspace_id=cast(uuid.UUID, facts["workspace_id"]),
        task_id=cast(uuid.UUID, facts["task_id"]),
        expected_state_token=cast(uuid.UUID, expected_state_token),
        terminal_finalization_submission=terminal_finalization_submission,
    )


class _AcceptedFinalizationSubmission:
    """A finalization submission seam that accepts the delivery elsewhere.

    An accepted delivery means the finalizer runs later (or never — the
    accepted v1 limitation): the arranging caller performs no in-process
    archival fallback, so the committed decision's pre-archival
    intermediate state stays observable for the invariant checks below.
    """

    def submit(self, *, workspace_id: Any, task_id: Any) -> Any:
        return TerminalFinalizationSubmissionOutcome.ACCEPTED_FOR_DELIVERY


def test_the_owner_cancellation_resolves_the_exceptional_gate_and_archives_atomically(
    conn: Connection[Any],
) -> None:
    facts = _blocked_facts(conn)
    pool = cast(DatabasePool, facts["pool"])
    installation = facts["installation"]
    task_id = cast(uuid.UUID, facts["task_id"])
    github = _NoGithub()

    outcome = _cancel(
        pool,
        facts,
        expected_state_token=installation.task.state_token,
        github=github,
    )

    assert outcome.kind == "cancelled"
    # The returned Task is the terminalization commitment carrier (issue
    # #317): the set-once committed CANCELLED outcome with its OWNER
    # provenance, established strictly before the finalizer's archival.
    # The decision Task stays current BLOCKED on its rotated token.
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.task.terminalization_origin is TaskTerminalizationOrigin.OWNER_CANCELLED
    assert outcome.task.terminalization_established_at is not None
    assert outcome.task.status is TaskStatus.BLOCKED
    assert outcome.task.archived_at is None
    assert outcome.task.terminal_cause is None
    # The gate resolution cleared the current-gate pointer; the rotated
    # token is what the terminalization commitment consumed.
    assert outcome.task.current_owner_gate_id is None
    assert outcome.task.state_token != installation.task.state_token
    # The terminal finalization archives exactly the committed outcome (the
    # unwired submission seam's in-process archive-only fallback): the
    # final CANCELLED state is re-read from Postgres.
    final_task = task_repositories.get_task(pool, task_id)
    assert final_task is not None
    assert final_task.status is TaskStatus.CANCELLED
    assert final_task.archived_at is not None
    assert final_task.terminalization_outcome is TaskStatus.CANCELLED
    assert final_task.terminalization_origin is TaskTerminalizationOrigin.OWNER_CANCELLED
    assert final_task.terminal_cause is None
    assert final_task.current_owner_gate_id is None
    assert outcome.owner_gate is not None
    assert outcome.owner_gate.status is OwnerGateStatus.CANCELLED
    assert outcome.owner_gate.decided_at is not None
    gate = get_owner_gate(pool, owner_gate_id=installation.owner_gate.id)
    assert gate is not None
    assert gate.status is OwnerGateStatus.CANCELLED
    assert gate.gate_type is OwnerGateType.BLOCK_RESOLUTION
    assert gate.task_block_id == installation.task_block.id
    # The gate's exact TaskBlock subject stays unresolved history.
    blocks = list_task_blocks(pool, task_id=task_id)
    assert [block.id for block in blocks] == [installation.task_block.id]
    assert blocks[0].resolved_at is None
    assert blocks[0].reason is TaskBlockReason.OWNER_ACTION_REQUIRED
    # Exactly the truthful audit stream: the installation pair, the
    # OWNER-attributed gate resolution, and the one terminal event.
    assert _event_counts(conn, task_id) == {
        "task_blocked": 1,
        "owner_gate_created": 1,
        "owner_gate_resolved": 1,
        "task_cancelled": 1,
    }
    # A PR-less blocked cancellation touches GitHub never.
    assert github.calls == []


def test_a_stale_replay_after_the_cancellation_applies_nothing(
    conn: Connection[Any],
) -> None:
    facts = _blocked_facts(conn)
    pool = cast(DatabasePool, facts["pool"])
    installation = facts["installation"]
    task_id = cast(uuid.UUID, facts["task_id"])

    first = _cancel(
        pool,
        facts,
        expected_state_token=installation.task.state_token,
        github=_NoGithub(),
    )
    assert first.kind == "cancelled"
    # The commitment carrier stays the pre-archival decision Task (issue
    # #317); the committed terminalization reached archival through the
    # unwired seam's in-process fallback, re-read from Postgres.
    assert first.task.terminalization_outcome is TaskStatus.CANCELLED
    assert first.task.status is TaskStatus.BLOCKED
    assert first.task.archived_at is None
    archived = task_repositories.get_task(pool, task_id)
    assert archived is not None
    assert archived.status is TaskStatus.CANCELLED
    assert archived.archived_at is not None

    # A replay with the pre-cancellation token is stale history: the
    # archived Task never mutates, the gate never re-resolves, and no
    # event is appended.
    with pytest.raises(StaleOperationError):
        _cancel(
            pool,
            facts,
            expected_state_token=installation.task.state_token,
            github=_NoGithub(),
        )

    task = task_repositories.get_task(pool, task_id)
    assert task is not None
    assert task.status is TaskStatus.CANCELLED
    assert task.archived_at is not None
    assert task.state_token == archived.state_token
    gate = get_owner_gate(pool, owner_gate_id=installation.owner_gate.id)
    assert gate is not None
    assert gate.status is OwnerGateStatus.CANCELLED
    assert _event_counts(conn, task_id) == {
        "task_blocked": 1,
        "owner_gate_created": 1,
        "owner_gate_resolved": 1,
        "task_cancelled": 1,
    }


def test_the_committed_pre_archival_state_satisfies_every_deferred_constraint(
    conn: Connection[Any],
) -> None:
    """The #491 regression: the two-stage intermediate state commits cleanly.

    The Owner cancellation of a safely inactive BLOCKED Task resolves its
    exact current exceptional gate (clearing the current-gate pointer) and
    commits the exact-Task terminalization commitment while the Task
    deliberately retains its nonterminal ``blocked`` primary status until
    the finalizer's archival (issue #317). Forcing every deferred
    constraint at that intermediate state — the exact committed-state
    boundary the deployed pre-#317 invariant rejected at COMMIT and rolled
    the whole cancellation back — must not refuse (issue #491).
    """
    facts = _blocked_facts(conn)
    pool = cast(DatabasePool, facts["pool"])
    installation = facts["installation"]
    task_id = cast(uuid.UUID, facts["task_id"])

    outcome = _cancel(
        pool,
        facts,
        expected_state_token=installation.task.state_token,
        github=_NoGithub(),
        terminal_finalization_submission=_AcceptedFinalizationSubmission(),
    )

    assert outcome.kind == "cancelled"
    # The accepted delivery deferred the finalizer: the returned Task is
    # the committed decision's pre-archival intermediate state.
    assert outcome.task.status is TaskStatus.BLOCKED
    assert outcome.task.archived_at is None
    assert outcome.task.terminalization_outcome is TaskStatus.CANCELLED
    assert outcome.task.terminalization_origin is TaskTerminalizationOrigin.OWNER_CANCELLED
    assert outcome.task.terminalization_established_at is not None
    assert outcome.task.current_owner_gate_id is None
    assert outcome.task.state_token != installation.task.state_token
    # Force every pending deferred constraint event now — the exact
    # committed-state boundary production crossed. The terminalization-
    # commitment exemption accepts the state; no archival has run.
    _flush(conn)
    # The intermediate state stands exactly as the decision committed it.
    task = task_repositories.get_task(pool, task_id)
    assert task is not None
    assert task.status is TaskStatus.BLOCKED
    assert task.archived_at is None
    assert task.terminalization_outcome is TaskStatus.CANCELLED
    assert task.current_owner_gate_id is None
    gate = get_owner_gate(pool, owner_gate_id=installation.owner_gate.id)
    assert gate is not None
    assert gate.status is OwnerGateStatus.CANCELLED
    assert gate.task_block_id == installation.task_block.id
    blocks = list_task_blocks(pool, task_id=task_id)
    assert [block.id for block in blocks] == [installation.task_block.id]
    assert blocks[0].resolved_at is None


def test_the_final_archival_commits_atomically_after_the_commitment(
    conn: Connection[Any],
) -> None:
    """The full two-stage path: commitment, then the atomic final archival.

    After the committed pre-archival intermediate state is proven safe at
    the forced committed-state boundary, the authoritative finalization
    archives exactly the committed outcome — terminal CANCELLED with the
    truthful OWNER provenance, the gate and block retained as history —
    and the archival's own deferred trigger events validate at the same
    boundary.
    """
    facts = _blocked_facts(conn)
    pool = cast(DatabasePool, facts["pool"])
    installation = facts["installation"]
    task_id = cast(uuid.UUID, facts["task_id"])

    outcome = _cancel(
        pool,
        facts,
        expected_state_token=installation.task.state_token,
        github=_NoGithub(),
        terminal_finalization_submission=_AcceptedFinalizationSubmission(),
    )
    assert outcome.kind == "cancelled"
    _flush(conn)

    finalization = finalize_task_terminalization(
        pool,
        None,
        workspace_id=cast(uuid.UUID, facts["workspace_id"]),
        task_id=task_id,
    )
    assert finalization.kind is TerminalFinalizationKind.ARCHIVED
    # The archival's deferred trigger events validate at the same
    # committed-state boundary.
    _flush(conn)

    final_task = task_repositories.get_task(pool, task_id)
    assert final_task is not None
    assert final_task.status is TaskStatus.CANCELLED
    assert final_task.archived_at is not None
    assert final_task.terminalization_outcome is TaskStatus.CANCELLED
    assert final_task.terminalization_origin is TaskTerminalizationOrigin.OWNER_CANCELLED
    assert final_task.terminal_cause is None
    assert final_task.current_owner_gate_id is None
    # The fixture Task carries no session bindings, so the archival's
    # absorbing session end released nothing here.
    assert finalization.released_session_bindings == ()
    gate = get_owner_gate(pool, owner_gate_id=installation.owner_gate.id)
    assert gate is not None
    assert gate.status is OwnerGateStatus.CANCELLED
    assert gate.decided_at is not None
    blocks = list_task_blocks(pool, task_id=task_id)
    assert [block.id for block in blocks] == [installation.task_block.id]
    assert blocks[0].resolved_at is None
    assert _event_counts(conn, task_id) == {
        "task_blocked": 1,
        "owner_gate_created": 1,
        "owner_gate_resolved": 1,
        "task_cancelled": 1,
    }
