"""Convention tests for the role-binding runtime configuration migrations
(#162 additive, #433 replacement).

The ordinary suite cannot execute Postgres. These tests assert only the
durable, architectural properties of the committed migrations that runtime
behavior does not naturally establish. The #162 additive migration is kept as
committed history; the #433 forward replacement migration adds the single
nullable adapter-owned ``runtime_config`` JSONB column, backfills the existing
complete pairs into the nested Cline shape, retires the universal pair columns
and their field-specific SQL constraints, and leaves ``role_prompt_override``
untouched. Behavioral invariants are proven against a real database by the
integration-marked suite in ``tests/integration/``.
"""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"
BINDINGS_TABLE = "openorc.workflow_role_bindings"


def _add_migration_text() -> str:
    matches = sorted(
        p.name for p in MIGRATIONS_DIR.glob("*_add_role_binding_runtime_configuration.sql")
    )
    assert len(matches) == 1, (
        f"expected exactly one add_role_binding_runtime_configuration migration, found {matches}"
    )
    return (MIGRATIONS_DIR / matches[0]).read_text(encoding="utf-8")


def _replace_migration_text() -> str:
    matches = sorted(
        p.name for p in MIGRATIONS_DIR.glob("*_replace_role_binding_runtime_config.sql")
    )
    assert len(matches) == 1, (
        f"expected exactly one replace_role_binding_runtime_config migration, found {matches}"
    )
    return (MIGRATIONS_DIR / matches[0]).read_text(encoding="utf-8")


# --- the historical #162 additive migration (kept as committed history) -------


def test_add_migration_extends_the_role_bindings_table() -> None:
    text = _add_migration_text()
    assert f"alter table {BINDINGS_TABLE}" in text
    assert "add column configured_provider text" in text
    assert "add column configured_model text" in text
    assert "add column role_prompt_override text" in text


def test_add_migration_columns_are_nullable_with_no_invented_defaults() -> None:
    text = _add_migration_text()
    for column in ("configured_provider", "configured_model", "role_prompt_override"):
        declaration = f"add column {column} text"
        assert declaration in text
        assert declaration + " not null" not in text
        assert declaration + " default" not in text
    # Exactly three additive columns: no other column is added, and no
    # existing column is altered with an invented default.
    assert text.count("add column") == 3
    assert "alter column" not in text
    assert "set default" not in text


def test_add_migration_provider_model_pair_completeness_is_durable() -> None:
    # The pair is complete only when both values are present: a partial
    # one-value configuration cannot be committed.
    text = _add_migration_text()
    assert "workflow_role_bindings_provider_model_pair_check" in text
    assert "check ((configured_provider is null) = (configured_model is null))" in text


def test_add_migration_configured_identifiers_must_be_nonblank_when_present() -> None:
    # Opaque Owner-supplied strings: NULL-or-nonblank, mirroring the
    # durable check pattern of the Connection's auth_reference.
    text = _add_migration_text()
    assert "workflow_role_bindings_provider_nonblank_check" in text
    assert "workflow_role_bindings_model_nonblank_check" in text
    assert "check (configured_provider is null or configured_provider ~ '\\S')" in text
    assert "check (configured_model is null or configured_model ~ '\\S')" in text


def test_add_migration_has_no_catalog_enum_or_generic_configuration_bag() -> None:
    text = _add_migration_text()
    # No provider/model enums, no foreign catalog tables, and no generic
    # runtime-configuration JSON bag.
    assert "create table" not in text
    assert "create type" not in text
    assert "jsonb" not in text
    assert "references" not in text


# --- the #433 forward replacement migration -----------------------------------


def test_replace_migration_adds_one_nullable_adapter_owned_jsonb_column() -> None:
    text = _replace_migration_text()
    assert f"alter table {BINDINGS_TABLE}" in text
    assert "add column runtime_config jsonb" in text
    assert "add column runtime_config jsonb not null" not in text
    assert "add column runtime_config jsonb default" not in text
    # Exactly one column is added: no provider/model catalog columns return.
    assert text.count("add column") == 1


def test_replace_migration_backfills_complete_pairs_into_the_nested_cline_shape() -> None:
    text = _replace_migration_text()
    # The straightforward SQL backfill maps every existing complete pair into
    # the adapter-owned nested shape; unconfigured rows remain SQL NULL and
    # nothing is invented.
    assert "jsonb_build_object(" in text
    assert "'cline'" in text
    assert "'provider'" in text
    assert "'model'" in text
    assert "where configured_provider is not null and configured_model is not null" in text


def test_replace_migration_retires_the_pair_columns_and_field_constraints() -> None:
    text = _replace_migration_text()
    assert "drop constraint workflow_role_bindings_provider_model_pair_check" in text
    assert "drop constraint workflow_role_bindings_provider_nonblank_check" in text
    assert "drop constraint workflow_role_bindings_model_nonblank_check" in text
    assert "drop column configured_provider" in text
    assert "drop column configured_model" in text


def test_replace_migration_leaves_role_prompt_override_untouched() -> None:
    text = _replace_migration_text()
    assert "role_prompt_override" not in text


def test_replace_migration_carries_no_sql_field_rules_for_runtime_config() -> None:
    # Concrete configuration field validation belongs to the adapter-owned
    # schema (issue #433), never to duplicated SQL field rules: no new check
    # constraints are created and no default is invented.
    text = _replace_migration_text()
    assert "add constraint" not in text
    assert "runtime_config check" not in text
    assert "runtime_config ~" not in text
    assert "set default" not in text
    assert "alter column" not in text


def test_replace_migration_has_no_catalog_or_new_table() -> None:
    text = _replace_migration_text()
    assert "create table" not in text
    assert "create type" not in text
    assert "references" not in text


def test_migrations_never_reference_supabase_managed_schemas_or_grant_roles() -> None:
    for text in (_add_migration_text(), _replace_migration_text()):
        assert "auth." not in text
        assert "storage." not in text
        assert "grant" not in text
