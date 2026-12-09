"""Convention tests for the Connection configuration-authority migration (issue #483).

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed append-only migration
that runtime behavior does not naturally establish: the runtime-neutral
write-protection column defaults to editable so every existing row and
ordinary creation keeps the established bring-your-own behavior, and the
base create-table migration is never mutated (the settled baseline stays
append-only). Real default/roundtrip behavior is proven by the
integration-marked persistence suite.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"


def _migration_name() -> str:
    matches = sorted(p.name for p in MIGRATIONS_DIR.glob("*_add_connection_owner_editable.sql"))
    assert len(matches) == 1, (
        f"expected exactly one add_connection_owner_editable migration, found {matches}"
    )
    return matches[0]


def _migration_text() -> str:
    return (MIGRATIONS_DIR / _migration_name()).read_text(encoding="utf-8").lower()


def test_the_protection_column_defaults_to_editable_for_every_row() -> None:
    text = _migration_text()
    assert re.search(r"add column owner_editable boolean not null default true", text)


def test_the_migration_is_append_only_and_runtime_neutral() -> None:
    text = _migration_text()
    # No managed-runtime discriminator, no infrastructure identity, and no
    # data conversion: existing rows keep the established behavior.
    assert "alter table openorc.connections" in text
    assert "drop column" not in text
    assert "update openorc" not in text
    for forbidden in ("managed", "cloud", "infrastructure", "runtime_type"):
        assert forbidden not in text


def test_the_base_connection_migration_is_never_mutated() -> None:
    # The settled Phase 1 baseline stays append-only: the protection column
    # arrives through this later migration, never by rewriting history.
    base = sorted(p.name for p in MIGRATIONS_DIR.glob("*_create_connection_and_role_bindings.sql"))
    assert len(base) == 1
    base_text = (MIGRATIONS_DIR / base[0]).read_text(encoding="utf-8").lower()
    assert "owner_editable" not in base_text
