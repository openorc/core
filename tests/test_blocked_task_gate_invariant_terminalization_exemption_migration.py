"""Convention tests for the terminalization-exemption invariant migration (issue #491).

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed corrective migration
that runtime behavior does not naturally establish: it re-declares the
shared committed-state assertion through ``create or replace`` alone
(preserving the constraint triggers and revocations, which invoke the
function by name), narrows the #282 invariant with exactly one exemption
keyed on the set-once #317 terminalization commitment placed after the
universal backstop, performs no data conversion, and touches neither the
triggers, the backstop index, nor any privilege. Behavioral invariants are
proven against a real database by the integration-marked suites
``tests/integration/test_blocked_task_gate_invariant_persistence.py`` and
``tests/integration/test_cancel_blocked_exceptional_gate_persistence.py``.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"

_EXEMPTION_MARKER = "terminalization-commitment exemption"


def _migration_text_raw() -> str:
    matches = sorted(
        p.name
        for p in MIGRATIONS_DIR.glob(
            "*_except_committed_terminalization_from_blocked_gate_invariant.sql"
        )
    )
    assert len(matches) == 1, (
        f"expected exactly one terminalization-exemption migration, found {matches}"
    )
    return (MIGRATIONS_DIR / matches[0]).read_text(encoding="utf-8")


def _collapsed(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def _assertion_function_body() -> str:
    raw = _migration_text_raw()
    function_block = re.search(
        r"create or replace function openorc\.assert_blocked_task_gate_invariant"
        r" \(p_task_id uuid\)(.*?)\$assert\$;",
        raw,
        re.DOTALL,
    )
    assert function_block is not None, "expected the re-declared shared assertion function"
    return _collapsed(function_block.group(1))


def test_the_migration_carries_only_the_assertion_replacement() -> None:
    collapsed = _collapsed(_migration_text_raw())
    # Exactly one DDL statement: the create-or-replace of the shared
    # assertion. No trigger, index, table, or privilege statement appears.
    assert collapsed.count("create or replace function") == 1
    assert "create trigger" not in collapsed
    assert "create constraint trigger" not in collapsed
    assert "drop " not in collapsed
    assert "alter table" not in collapsed
    assert "create index" not in collapsed
    assert "grant " not in collapsed
    assert "revoke " not in collapsed
    assert "insert into" not in collapsed
    assert "update openorc" not in collapsed


def test_the_exemption_is_keyed_on_the_terminalization_commitment() -> None:
    body = _assertion_function_body()
    # The assertion reads the set-once commitment column.
    assert "terminalization_outcome" in body
    # The exemption is guarded on the commitment's presence and returns
    # before the pending-exceptional-gate requirement, so a committed
    # blocked Task waives exactly that requirement.
    exemption_index = body.index(_EXEMPTION_MARKER)
    guard = re.search(r"if v_terminalization_outcome is not null then return;", body)
    assert guard is not None, "expected the commitment-keyed exemption guard"
    assert guard.start() > exemption_index
    pointer_refusal_index = body.index("has no current OwnerGate pointer")
    assert guard.start() < pointer_refusal_index


def test_the_universal_backstop_stays_unconditional() -> None:
    body = _assertion_function_body()
    backstop_refusal_index = body.index("at most one is permitted")
    exemption_index = body.index(_EXEMPTION_MARKER)
    # The at-most-one-unresolved-block backstop evaluates before and
    # independently of the exemption.
    assert backstop_refusal_index < exemption_index


def test_the_ordinary_blocked_requirements_stay_in_force() -> None:
    body = _assertion_function_body()
    # The five-type pending-exceptional-gate vocabulary and the sole-block
    # binding checks are unchanged for Tasks without a commitment.
    for gate_type in (
        "block_resolution",
        "github_issue_change",
        "github_state_mismatch",
        "cost_limit",
        "owner_abort",
    ):
        assert f"'{gate_type}'" in body
    assert "is not a pending exceptional gate" in body
    assert "not bound to its sole unresolved task block" in body
