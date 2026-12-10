"""Convention tests for the Connection retirement migration (issue #486).

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed append-only migration
that runtime behavior does not naturally establish: the permanent-
decommissioning column defaults to non-retired so every existing row and
ordinary creation keeps the established behavior, the durable invariant
constraint makes a retired row permanently protected, disabled, and
credential-free, and the base and #483 migrations are never mutated (the
settled baseline stays append-only). Real default/invariant/roundtrip
behavior is proven by the integration-marked persistence suite.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"


def _migration_name() -> str:
    matches = sorted(p.name for p in MIGRATIONS_DIR.glob("*_add_connection_retired.sql"))
    assert len(matches) == 1, (
        f"expected exactly one add_connection_retired migration, found {matches}"
    )
    return matches[0]


def _migration_text() -> str:
    return (MIGRATIONS_DIR / _migration_name()).read_text(encoding="utf-8").lower()


def test_the_retirement_column_defaults_to_non_retired_for_every_row() -> None:
    text = _migration_text()
    assert re.search(r"add column retired boolean not null default false", text)


def test_the_retirement_invariants_are_durably_enforced() -> None:
    text = _migration_text()
    assert "connections_retired_invariants" in text
    # Retired implies protected, disabled, and credential-free; the
    # constraint makes any later re-enable or credential install on a
    # retired row unrepresentable.
    assert re.search(r"owner_editable\s*=\s*false", text)
    assert re.search(r"enabled\s*=\s*false", text)
    assert re.search(r"auth_reference\s+is\s+null", text)


def test_the_migration_is_append_only_and_runtime_neutral() -> None:
    text = _migration_text()
    # No data conversion, no backfill from operational states, and no
    # reversal path: retirement is established only by the trusted
    # retirement operation, never migrated or inferred.
    assert "update " not in text
    assert "set retired" not in text
    assert "set enabled" not in text


def test_the_base_and_configuration_authority_migrations_are_never_mutated() -> None:
    base_matches = sorted(MIGRATIONS_DIR.glob("*create_connections*.sql")) + sorted(
        MIGRATIONS_DIR.glob("*_add_connection_owner_editable.sql")
    )
    assert base_matches, "expected the base and #483 Connection migrations to exist"
    for migration in base_matches:
        assert "retired" not in migration.read_text(encoding="utf-8").lower(), migration.name
