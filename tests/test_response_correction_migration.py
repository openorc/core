"""Convention tests for the one-shot corrective-response migration (issue #580).

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed migration that runtime
behavior does not naturally establish: the closed attempt-kind discriminator
that keeps the corrective authorizations out of the retry budget, the widened
``response_correction`` source-kind vocabulary, the set-once terminal outcome
stamps with their delivery-consequential consumption coherence, the retry
flavor's exclusion from any resolution, the composite identity hook, and the
exact corrective-receipt binding scoped to the in-scope planning/review
families. Behavioral invariants are proven against a real database by the
integration-marked suite in ``tests/integration/``.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"


def _migration_text_raw() -> str:
    matches = sorted(
        p.name for p in MIGRATIONS_DIR.glob("*_add_response_correction_disposition.sql")
    )
    assert len(matches) == 1, (
        f"expected exactly one add_response_correction_disposition migration, found {matches}"
    )
    return (MIGRATIONS_DIR / matches[0]).read_text(encoding="utf-8")


def _collapsed(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def test_the_attempt_kind_discriminator_is_closed_and_defaults_to_retry() -> None:
    raw = _collapsed(_migration_text_raw())
    assert (
        "alter table openorc.operational_failure_attempts add column attempt_kind text "
        "not null default 'retry'" in raw
    )
    assert (
        "constraint operational_failure_attempts_attempt_kind_check check "
        "(attempt_kind in ('retry', 'response_correction'))" in raw
    )


def test_the_source_kind_vocabulary_admits_the_correction_flavor() -> None:
    raw = _collapsed(_migration_text_raw())
    assert "drop constraint operational_failure_attempts_source_kind_check" in raw
    assert "check (source_kind in ('original', 'prior_authorized', 'response_correction'))" in raw


def test_the_resolution_stamps_are_set_once_and_delivery_coherent() -> None:
    raw = _collapsed(_migration_text_raw())
    assert "add column resolved_kind text" in raw
    assert "add column resolved_at timestamptz" in raw
    assert "'refused', 'stale_subject', 'uncertain_delivery', 'failed')" in raw
    assert "(resolved_kind is null) = (resolved_at is null)" in raw
    assert (
        "attempt_kind = 'response_correction' or "
        "(resolved_kind is null and resolved_at is null)" in raw
    )
    assert "resolved_kind not in ('uncertain_delivery', 'failed') or consumed_at is not null" in raw


def test_the_identity_hook_uses_the_established_composite_pattern() -> None:
    raw = _collapsed(_migration_text_raw())
    assert (
        "add constraint operational_failure_attempts_id_task_id_workspace_id_uniq "
        "unique (id, task_id, workspace_id)" in raw
    )


def test_the_corrective_receipt_binding_is_exact_and_scope_limited() -> None:
    raw = _collapsed(_migration_text_raw())
    assert "add column response_correction_attempt_id uuid" in raw
    assert (
        "foreign key (response_correction_attempt_id, task_id, workspace_id) references "
        "openorc.operational_failure_attempts (id, task_id, workspace_id)" in raw
    )
    assert (
        "check ( response_correction_attempt_id is null or operation in "
        "('initial_plan_dispatch', 'planning_revise_dispatch', 'reviewer_review') )" in raw
    )


def test_the_recovery_enumeration_backstop_is_the_partial_outstanding_index() -> None:
    raw = _collapsed(_migration_text_raw())
    assert "create index operational_failure_attempts_outstanding_correction_idx" in raw
    assert "where attempt_kind = 'response_correction'" in raw
    assert "and consumed_at is null" in raw
    assert "and resolved_at is null" in raw


def test_the_migration_grants_no_new_privileges() -> None:
    raw = _collapsed(_migration_text_raw())
    assert "grant" not in raw.lower()
