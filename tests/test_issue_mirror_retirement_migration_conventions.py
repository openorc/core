"""Convention tests for the #613 mirror-retirement migration.

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed retirement migration that
runtime behavior does not naturally establish: exactly the four obsolete
mirror tables are dropped, restrictively (no CASCADE), in an append-only
forward migration; the shared Workspace-owned-children hook and the bounded
refresh history are untouched; no historical migration is modified and no
privilege is granted; and nothing else in the migration history is rewritten.
Behavioral invariants are proven against a real database by the staged
integration suite
``tests/integration/test_issue_mirror_retirement_migration.py``.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"

_MIRROR_TABLES = (
    "openorc.github_issue_dependencies",
    "openorc.github_issue_hierarchy",
    "openorc.github_issue_sub_issues",
    "openorc.github_issues",
)


def _migration_text() -> str:
    matches = sorted(MIGRATIONS_DIR.glob("*_drop_obsolete_issue_mirror_storage.sql"))
    assert len(matches) == 1, (
        f"expected exactly one drop_obsolete_issue_mirror_storage migration, found {matches}"
    )
    return (MIGRATIONS_DIR / matches[0]).read_text(encoding="utf-8")


def _drop_statements() -> list[str]:
    # Comment lines are stripped first so statements are pure executable SQL.
    code = "\n".join(
        line for line in _migration_text().splitlines() if not line.lstrip().startswith("--")
    )
    statements = [statement.strip() for statement in code.split(";") if "drop table" in statement]
    assert len(statements) == len(_MIRROR_TABLES), (
        f"expected exactly one drop per mirror table, found {statements}"
    )
    return statements


def test_the_migration_drops_exactly_the_four_mirror_tables() -> None:
    statements = _drop_statements()
    dropped = set()
    for statement in statements:
        match = re.search(r"drop table\s+(\S+)", statement)
        assert match is not None
        dropped.add(match.group(1))
    assert dropped == set(_MIRROR_TABLES)


def test_the_migration_drops_the_relation_tables_before_the_projection() -> None:
    # The relation mirrors drop first, the projection last: a surprise
    # inbound dependency inside the mirror family fails loudly at the
    # earliest statement, never as a cascade surprise.
    statements = _drop_statements()
    assert "openorc.github_issues" in statements[-1]
    for statement in statements[:-1]:
        assert "openorc.github_issues" not in statement


def test_the_migration_uses_restrictive_drops_only() -> None:
    for statement in _drop_statements():
        assert "cascade" not in statement.lower()
        # Each drop is a bare restrictive table drop: exactly one schema
        # qualified name, no options and no companion statements.
        assert re.fullmatch(r"drop table (openorc\.[a-z_]+)", statement), statement


def test_the_migration_grants_no_privileges_and_carries_no_dynamic_sql() -> None:
    text = _migration_text().lower()
    assert "grant " not in text
    assert "to anon" not in text
    assert "to authenticated" not in text
    assert "format(" not in text
    assert "execute immediate" not in text


def test_the_migration_does_not_touch_shared_or_retained_storage() -> None:
    text = _migration_text()
    # The shared Workspace-owned-children hook stays; the bounded refresh
    # history stays; Task-owned evidence stays.
    for retained in (
        "repositories_id_workspace_id_key",
        "openorc.github_refreshes",
        "task_issue_evidence",
    ):
        assert f"drop table openorc.{retained}" not in text
        assert f"drop table {retained}" not in text


def test_the_migration_is_the_chain_appends_after_the_qualified_cutover() -> None:
    cutover = sorted(
        MIGRATIONS_DIR.glob("*_add_task_issue_evidence_and_retire_issue_mirror_reads.sql")
    )
    assert len(cutover) == 1
    retirement = sorted(MIGRATIONS_DIR.glob("*_drop_obsolete_issue_mirror_storage.sql"))
    assert len(retirement) == 1
    assert cutover[0].name < retirement[0].name
