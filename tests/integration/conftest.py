"""Shared fixtures for the integration-marked persistence suites.

Every integration module in this directory consumes the explicitly supplied
non-production database — already migrated to the current checkout's committed
schema — and proves durable invariants against the real schema. They are
excluded from the ordinary deterministic baseline by the repository pytest
configuration.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied already-migrated non-production URL> \
      .venv/bin/python -m pytest -m integration tests/integration

The suite consumes the database it is given and never provisions, resets, or
migrates one. Database provisioning, migration application, and destruction
are owned by the invoking tooling — in the normal Owner local-development
flow the disposable native local Supabase environment that the Owner-only
``devserver.sh --testdb`` command provisions, migrates, and destroys (agents
never invoke it). An explicitly supplied database must already be migrated;
the session fixture fails fast when it is not.

The function-scoped ``conn`` fixture preserves per-test transaction
rollback/isolation, so no committed test state leaks between tests regardless
of which module runs.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import pytest
from psycopg import Connection, connect


@pytest.fixture(scope="session")
def database_url() -> str:
    url = os.environ.get("OPENORC_TEST_DATABASE_URL", "").strip()
    if not url:
        pytest.skip("OPENORC_TEST_DATABASE_URL is not configured")
    return url


@pytest.fixture(scope="session")
def migrated_database(database_url: str) -> str:
    """The explicitly supplied, already-migrated non-production database.

    The suite performs no schema reset and no migration replay: the supplied
    database must already carry the committed current-checkout schema, which
    the invoking tooling (``devserver.sh --testdb``) applies before the suite
    starts. A database without the committed ``openorc`` schema fails fast
    here instead of surfacing as confusing per-test relation errors.
    """
    with connect(database_url) as connection:
        row = connection.execute(
            "select exists (select 1 from pg_namespace where nspname = 'openorc')"
        ).fetchone()
    assert row is not None
    if not row[0]:
        pytest.fail(
            "the supplied OPENORC_TEST_DATABASE_URL database has no committed "
            "`openorc` schema; it must already be migrated (the Owner-only "
            "`devserver.sh --testdb` flow applies the committed migrations "
            "before the suite runs)"
        )
    return database_url


@pytest.fixture
def conn(migrated_database: str) -> Iterator[Connection[Any]]:
    """One connection per test; each test runs inside one rolled-back transaction."""
    with connect(migrated_database) as connection:
        yield connection
        connection.rollback()
