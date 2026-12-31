"""Integration-marked #610 cutover regressions (real PostgreSQL).

Three focused regressions over the explicitly supplied non-production branch
database (the suite consumes the database it is given and never provisions
one; it skips cleanly when ``OPENORC_TEST_DATABASE_URL`` is absent):

- the staged populated-backfill test: inside one rolled-back transaction the
  ``openorc`` schema is reset, the committed migrations are applied
  chronologically up to — but not including — the #610 migration, a
  representative populated pre-cutover state is seeded (current and archived
  Task attempts with exact scoped mirror rows, an accepted fingerprint, and
  a Task whose mirror row is missing), the committed #610 migration file is
  executed, and the backfill contract is asserted end to end: evidence
  joined from exact scoped rows only, archived attempts labeled
  ``legacy_retained_observation``, recorded provider instants preserved
  verbatim, missing facts never fabricated, accepted fingerprints/statuses/
  identities/history unchanged, and the old tables/data retained;
- the archival-freeze regression: an archived attempt's evidence stays
  byte-identical when the same issue is observed for a fresh independent
  attempt;
- the route-settlement publication regressions: an authorized RECONCILED
  issue-state route publishes the repository-scope hint, a DECLINED
  settlement never publishes, and a previously valid delivery whose route
  changes before settlement publishes nothing.

Run explicitly when a target has been made available:

    OPENORC_TEST_DATABASE_URL=<supplied non-production branch database URL> \\
      .venv/bin/python -m pytest -m integration \\
      tests/integration/test_task_issue_evidence_cutover_migration.py
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import Any, LiteralString, cast

import pytest
from psycopg import Connection, connect

from openorc.notifications.contract import (
    DataChangedNotification,
    NotificationResourceType,
    decode_notification_payload,
)
from tests.integration.persistence_fixtures import (
    _insert_installation,
    _insert_profile,
    _insert_repository,
    _insert_workspace,
)

pytestmark = pytest.mark.integration


class _SingleConnPoolShim:
    """Minimal DatabasePool shim over one autocommit test connection."""

    def __init__(self, connection: Connection[Any]) -> None:
        self._connection = connection

    def connection(self) -> AbstractContextManager[Connection[Any]]:
        return nullcontext(self._connection)

    def close(self) -> None:
        self._connection.close()


REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS_DIR = REPO_ROOT / "supabase" / "migrations"
CUTOVER_MIGRATION_SUFFIX = "_add_task_issue_evidence_and_retire_issue_mirror_reads.sql"
_FINGERPRINT_BASE = "a" * 64
_FINGERPRINT_NEW = "b" * 64


def _cutover_migration_path() -> Path:
    matches = sorted(MIGRATIONS_DIR.glob(f"*{CUTOVER_MIGRATION_SUFFIX}"))
    assert len(matches) == 1, f"expected exactly one #610 cutover migration, found {matches}"
    return matches[0]


def _pre_cutover_migrations(cutover_path: Path) -> list[Path]:
    """Committed migrations strictly before the #610 cutover (name order)."""
    return sorted(path for path in MIGRATIONS_DIR.glob("*.sql") if path.name < cutover_path.name)


def _apply(conn: Connection[Any], path: Path) -> None:
    conn.execute(cast(LiteralString, path.read_text(encoding="utf-8")))


@pytest.fixture
def staged_conn(database_url: str) -> Iterator[Connection[Any]]:
    """One connection per staged test; the upgrade runs in one rolled-back transaction."""
    with connect(database_url) as connection:
        yield connection
        connection.rollback()


def _seed_pre_cutover_chain(
    conn: Connection[Any],
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    """Profile -> Workspace -> Installation -> Repository chain (pre-cutover shape)."""
    profile_id = _insert_profile(conn)
    workspace_id = _insert_workspace(conn, owner_profile_id=profile_id)
    installation_id = _insert_installation(conn, workspace_id=workspace_id)
    repository_id = _insert_repository(
        conn, workspace_id=workspace_id, github_installation_id=installation_id
    )
    return profile_id, workspace_id, installation_id, repository_id


def _seed_mirror_issue(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int,
    issue_number: int,
    state: str,
    fingerprint: str,
) -> uuid.UUID:
    issue_id = uuid.uuid4()
    conn.execute(
        "insert into openorc.github_issues "
        "(id, workspace_id, repository_id, github_issue_id, issue_number, title, body, "
        "state, requirements_fingerprint, html_url, provider_updated_at) "
        "values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())",
        (
            issue_id,
            workspace_id,
            repository_id,
            github_issue_id,
            issue_number,
            f"issue {issue_number}",
            "the body",
            state,
            fingerprint,
            f"https://github.com/octocat/hello-world/issues/{issue_number}",
        ),
    )
    return issue_id


def _seed_task(
    conn: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    github_issue_id: int,
    issue_number: int,
    status: str,
    fingerprint: str | None,
) -> uuid.UUID:
    task_id = uuid.uuid4()
    if status in ("completed", "cancelled"):
        # The lifecycle CHECK requires archived_at non-null exactly on the
        # terminal statuses, and the fingerprint-status CHECK requires a
        # non-NULL accepted baseline on them: one valid statement, never an
        # update-after-insert.
        conn.execute(
            "insert into openorc.tasks "
            "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
            "source_requirements_fingerprint, archived_at) "
            "values (%s, %s, %s, %s, %s, %s, %s, now())",
            (
                task_id,
                workspace_id,
                repository_id,
                github_issue_id,
                issue_number,
                status,
                fingerprint if fingerprint is not None else _FINGERPRINT_BASE,
            ),
        )
    else:
        conn.execute(
            "insert into openorc.tasks "
            "(id, workspace_id, repository_id, github_issue_id, github_issue_number, status, "
            "source_requirements_fingerprint) values (%s, %s, %s, %s, %s, %s, %s)",
            (
                task_id,
                workspace_id,
                repository_id,
                github_issue_id,
                issue_number,
                status,
                fingerprint,
            ),
        )
    return task_id


def _reset_application_schema_preserving_extensions(conn: Connection[Any]) -> None:
    """Reset the application schema on a database with managed extension state.

    Issue #610 review: the supplied database carries managed extension state
    (pg_cron). Dropping the application schema alone can fail with
    ``DependentObjectsStillExist`` when extension-owned objects live inside
    it, and replaying the chain's pg_cron statements then fails. The reset
    therefore removes the extension-owned scheduling state FIRST — the same
    ``create extension`` statement the replayed chain re-issues restores it
    (in the chain's own documented schema) — and only then drops the
    application schema.
    """
    if _pg_cron_available(conn):
        job = conn.execute(
            "select count(*) from cron.job where jobname = 'openorc_daily_retention_cleanup'"
        ).fetchone()
        if job is not None and int(job[0]) > 0:
            conn.execute("select cron.unschedule('openorc_daily_retention_cleanup')")
    conn.execute("drop extension if exists pg_cron cascade")
    conn.execute("drop schema if exists openorc cascade")


def _pg_cron_available(conn: Connection[Any]) -> bool:
    row = conn.execute("select count(*) from pg_extension where extname = 'pg_cron'").fetchone()
    assert row is not None
    return int(row[0]) == 1


def test_the_cutover_migration_backfills_a_populated_pre_cutover_schema(
    staged_conn: Connection[Any],
) -> None:
    cutover_path = _cutover_migration_path()

    # Stage 1: the exact pre-cutover schema (managed extension state
    # preserved by dropping and letting the chain re-create it).
    _reset_application_schema_preserving_extensions(staged_conn)
    for migration_path in _pre_cutover_migrations(cutover_path):
        _apply(staged_conn, migration_path)

    # Stage 2: representative populated pre-cutover state — a current attempt
    # and an archived attempt on exact scoped mirror rows (with a recorded
    # provider instant), plus a Task whose mirror row is missing entirely.
    (_profile, workspace_id, _installation, repository_id) = _seed_pre_cutover_chain(staged_conn)
    _seed_mirror_issue(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=9701,
        issue_number=301,
        state="open",
        fingerprint=_FINGERPRINT_BASE,
    )
    _seed_mirror_issue(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=9702,
        issue_number=302,
        state="closed",
        fingerprint=_FINGERPRINT_NEW,
    )
    provider_instant = staged_conn.execute(
        "select provider_updated_at from openorc.github_issues where github_issue_id = %s "
        "and repository_id = %s",
        (9701, repository_id),
    ).fetchone()
    assert provider_instant is not None and provider_instant[0] is not None
    current_task_id = _seed_task(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=9701,
        issue_number=301,
        status="planning",
        fingerprint=_FINGERPRINT_BASE,
    )
    archived_task_id = _seed_task(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=9702,
        issue_number=302,
        status="completed",
        fingerprint=None,
    )
    orphan_task_id = _seed_task(
        staged_conn,
        workspace_id=workspace_id,
        repository_id=repository_id,
        github_issue_id=9703,
        issue_number=303,
        status="ready_to_plan",
        fingerprint=None,
    )

    # Stage 3: the committed #610 cutover migration.
    _apply(staged_conn, cutover_path)

    # Stage 4: the backfill contract, end to end.
    current_row = staged_conn.execute(
        "select workspace_id, repository_id, github_issue_id, issue_number, title, state, "
        "latest_requirements_fingerprint, provenance, provider_updated_at "
        "from openorc.task_issue_evidence where task_id = %s",
        (current_task_id,),
    ).fetchone()
    assert current_row is not None
    assert (current_row[0], current_row[1], current_row[2], current_row[3]) == (
        workspace_id,
        repository_id,
        9701,
        301,
    )
    assert current_row[4] == "issue 301"
    assert current_row[5] == "open"
    assert current_row[6] == _FINGERPRINT_BASE
    assert current_row[7] == "observed"
    # The recorded provider instant is preserved verbatim — never re-stamped.
    assert current_row[8] == provider_instant[0]

    archived_row = staged_conn.execute(
        "select github_issue_id, state, latest_requirements_fingerprint, provenance, "
        "provider_updated_at from openorc.task_issue_evidence where task_id = %s",
        (archived_task_id,),
    ).fetchone()
    assert archived_row is not None
    assert archived_row[0] == 9702
    assert archived_row[1] == "closed"
    assert archived_row[2] == _FINGERPRINT_NEW
    # The archived attempt's backfilled evidence is truthfully a legacy
    # retained observation — never a verified as-of-archive observation.
    assert archived_row[3] == "legacy_retained_observation"
    assert archived_row[4] is not None

    # A missing mirror row is missing evidence: nothing is fabricated.
    orphan_row = staged_conn.execute(
        "select count(*) from openorc.task_issue_evidence where task_id = %s",
        (orphan_task_id,),
    ).fetchone()
    assert orphan_row is not None and int(orphan_row[0]) == 0

    # The Owner-accepted baseline, statuses, and identities are untouched.
    task_row = staged_conn.execute(
        "select status, source_requirements_fingerprint, github_issue_id, github_issue_number "
        "from openorc.tasks where id = %s",
        (current_task_id,),
    ).fetchone()
    assert task_row is not None
    assert task_row[0] == "planning"
    assert task_row[1] == _FINGERPRINT_BASE
    assert (task_row[2], task_row[3]) == (9701, 301)

    # The old tables/data are retained for #613; their publications retire.
    mirror_count = staged_conn.execute("select count(*) from openorc.github_issues").fetchone()
    assert mirror_count is not None and int(mirror_count[0]) == 2
    active_mirror_triggers = staged_conn.execute(
        "select count(*) from pg_trigger where tgrelid = 'openorc.github_issues'::regclass "
        "and not tgisinternal"
    ).fetchone()
    assert active_mirror_triggers is not None and int(active_mirror_triggers[0]) == 0

    # The parent binder re-derives the child facts on EVERY write: a scope- or
    # identity-only UPDATE cannot introduce a mismatch with the parent Task.
    staged_conn.execute(
        "update openorc.task_issue_evidence set workspace_id = %s, repository_id = %s, "
        "github_issue_id = 111, issue_number = 1 where task_id = %s",
        (uuid.uuid4(), uuid.uuid4(), current_task_id),
    )
    rebound = staged_conn.execute(
        "select workspace_id, repository_id, github_issue_id, issue_number "
        "from openorc.task_issue_evidence where task_id = %s",
        (current_task_id,),
    ).fetchone()
    assert rebound is not None
    assert (rebound[0], rebound[1], rebound[2], rebound[3]) == (
        workspace_id,
        repository_id,
        9701,
        301,
    )


def test_an_archived_attempt_evidence_stays_frozen_under_a_fresh_attempt(
    migrated_database: str,
) -> None:
    """After a representative last current observation, archive the Task, create
    a fresh independent attempt for the same issue, and run the PRODUCTION
    guarded evidence operations — the archived attempt's evidence stays
    byte-identical and the production guard reports the archived skip
    (issue #610, reusing #608's guards)."""
    from openorc.domain.task_issue_evidence import (
        TaskIssueEvidence,
        TaskIssueEvidenceProvenance,
        TaskIssueEvidenceState,
    )
    from openorc.persistence.task_issue_evidence import (
        create_task_issue_evidence,
        update_task_issue_evidence,
    )
    from openorc.persistence.transactions import transaction

    with connect(migrated_database, autocommit=True) as writer:
        pool = _SingleConnPoolShim(writer)
        profile_id = _insert_profile(writer)
        workspace_id = _insert_workspace(writer, owner_profile_id=profile_id)
        installation_id = _insert_installation(writer, workspace_id=workspace_id)
        repository_id = _insert_repository(
            writer, workspace_id=workspace_id, github_installation_id=installation_id
        )
        archived_task_id = uuid.uuid4()
        writer.execute(
            "insert into openorc.tasks (id, workspace_id, repository_id, github_issue_id, "
            "github_issue_number, status, source_requirements_fingerprint, archived_at) "
            "values (%s, %s, %s, 9801, 401, 'completed', %s, now())",
            (archived_task_id, workspace_id, repository_id, _FINGERPRINT_BASE),
        )
        with transaction(pool) as conn:
            create_task_issue_evidence(
                conn,
                evidence=TaskIssueEvidence(
                    task_id=archived_task_id,
                    workspace_id=workspace_id,
                    repository_id=repository_id,
                    github_issue_id=9801,
                    issue_number=401,
                    title="archived title",
                    state=TaskIssueEvidenceState.CLOSED,
                    provenance=TaskIssueEvidenceProvenance.OBSERVED,
                    latest_requirements_fingerprint=_FINGERPRINT_BASE,
                ),
            )
        before = writer.execute(
            "select title, state, latest_requirements_fingerprint, provenance, "
            "observed_at, updated_at from openorc.task_issue_evidence where task_id = %s",
            (archived_task_id,),
        ).fetchone()
        assert before is not None

        # The fresh independent attempt for the same issue: 'planning' with
        # its accepted baseline (the fingerprint-status CHECK), carrying only
        # its own evidence via the production creation function.
        fresh_task_id = uuid.uuid4()
        writer.execute(
            "insert into openorc.tasks (id, workspace_id, repository_id, github_issue_id, "
            "github_issue_number, status, source_requirements_fingerprint) "
            "values (%s, %s, %s, 9801, 401, 'planning', %s)",
            (fresh_task_id, workspace_id, repository_id, _FINGERPRINT_NEW),
        )
        with transaction(pool) as conn:
            create_task_issue_evidence(
                conn,
                evidence=TaskIssueEvidence(
                    task_id=fresh_task_id,
                    workspace_id=workspace_id,
                    repository_id=repository_id,
                    github_issue_id=9801,
                    issue_number=401,
                    title="fresh title",
                    state=TaskIssueEvidenceState.OPEN,
                    provenance=TaskIssueEvidenceProvenance.OBSERVED,
                    latest_requirements_fingerprint=_FINGERPRINT_NEW,
                ),
            )
        # The PRODUCTION guarded update against the fresh attempt applies;
        # the same operation aimed at the ARCHIVED attempt is the truthful
        # archived skip — nothing is written.
        with transaction(pool) as conn:
            applied_fresh, _ = update_task_issue_evidence(
                conn,
                task_id=fresh_task_id,
                workspace_id=workspace_id,
                repository_id=repository_id,
                github_issue_id=9801,
                title="freshly observed",
                state=TaskIssueEvidenceState.CLOSED,
                latest_requirements_fingerprint=_FINGERPRINT_NEW,
                html_url=None,
                provider_updated_at=None,
            )
            applied_archived, archived_reported = update_task_issue_evidence(
                conn,
                task_id=archived_task_id,
                workspace_id=workspace_id,
                repository_id=repository_id,
                github_issue_id=9801,
                title="must not apply",
                state=TaskIssueEvidenceState.OPEN,
                latest_requirements_fingerprint=_FINGERPRINT_NEW,
                html_url=None,
                provider_updated_at=None,
            )
        assert applied_fresh is True
        assert (applied_archived, archived_reported) == (False, True)

        after = writer.execute(
            "select title, state, latest_requirements_fingerprint, provenance, "
            "observed_at, updated_at from openorc.task_issue_evidence where task_id = %s",
            (archived_task_id,),
        ).fetchone()
        assert after == before
        fresh = writer.execute(
            "select title, state from openorc.task_issue_evidence where task_id = %s",
            (fresh_task_id,),
        ).fetchone()
        assert fresh is not None and fresh[0] == "freshly observed" and fresh[1] == "closed"


def test_successful_intake_creates_evidence_through_the_real_persistence(
    migrated_database: str,
) -> None:
    """Issue #610 review: successful intake exercises the real evidence
    creation function against the real schema — the row exists, the DB clock
    stamps observed_at, and the parent-binding trigger derives the scope."""
    from openorc.domain.task_issue_evidence import (
        TaskIssueEvidence,
        TaskIssueEvidenceProvenance,
        TaskIssueEvidenceState,
    )
    from openorc.persistence.task_issue_evidence import (
        create_task_issue_evidence,
        find_task_issue_evidence,
    )

    with connect(migrated_database, autocommit=True) as writer:
        profile_id = _insert_profile(writer)
        workspace_id = _insert_workspace(writer, owner_profile_id=profile_id)
        installation_id = _insert_installation(writer, workspace_id=workspace_id)
        repository_id = _insert_repository(
            writer, workspace_id=workspace_id, github_installation_id=installation_id
        )
        task_id = uuid.uuid4()
        writer.execute(
            "insert into openorc.tasks (id, workspace_id, repository_id, github_issue_id, "
            "github_issue_number, status) values (%s, %s, %s, 9901, 501, 'ready_to_plan')",
            (task_id, workspace_id, repository_id),
        )
        with connect(migrated_database) as tx_connection, tx_connection.transaction():
            create_task_issue_evidence(
                tx_connection,
                evidence=TaskIssueEvidence(
                    task_id=task_id,
                    workspace_id=uuid.uuid4(),  # deliberately wrong: derived from parent
                    repository_id=uuid.uuid4(),
                    github_issue_id=111,
                    issue_number=1,
                    title="Found a bug",
                    state=TaskIssueEvidenceState.OPEN,
                    provenance=TaskIssueEvidenceProvenance.OBSERVED,
                    latest_requirements_fingerprint=_FINGERPRINT_BASE,
                ),
            )
        evidence = find_task_issue_evidence(_SingleConnPoolShim(writer), task_id=task_id)
        assert evidence is not None
        # The parent binding derived the true scope and identity; the DB
        # clock stamped the observation instant.
        assert (evidence.workspace_id, evidence.repository_id) == (workspace_id, repository_id)
        assert (evidence.github_issue_id, evidence.issue_number) == (9901, 501)
        assert evidence.observed_at is not None


class _RouteCollector:
    """One autocommit LISTEN session collecting raw notification payloads."""

    def __init__(self, database_url: str) -> None:
        self._connection = connect(database_url, autocommit=True)
        self._connection.execute("listen openorc_notifications")

    def quiesce(self, *, timeout: float = 1.0) -> list[str]:
        payloads: list[str] = []
        for notify in self._connection.notifies(timeout=timeout, stop_after=10_000):
            payloads.append(notify.payload)
        return payloads

    def close(self) -> None:
        self._connection.close()


def _seed_delivery_and_route(
    writer: Connection[Any],
    *,
    workspace_id: uuid.UUID,
    repository_id: uuid.UUID,
    routing_target: str,
    github_repository_id: int | None = None,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Seed a delivery whose stable IDs are DERIVED from the seeded route's
    installation and repository rows (issue #610 review) — unless the caller
    deliberately overrides the repository identity for a stale case."""
    if github_repository_id is None:
        bound = writer.execute(
            "select r.github_repository_id, i.github_installation_id "
            "from openorc.repositories r join openorc.github_installations i "
            "on i.id = r.github_installation_id where r.id = %s",
            (repository_id,),
        ).fetchone()
        assert bound is not None
        github_repository_id = int(bound[0])
        external_installation_id = int(bound[1])
    else:
        bound = writer.execute(
            "select i.github_installation_id from openorc.repositories r "
            "join openorc.github_installations i on i.id = r.github_installation_id "
            "where r.id = %s",
            (repository_id,),
        ).fetchone()
        assert bound is not None
        external_installation_id = int(bound[0])
    delivery_id = uuid.uuid4()
    writer.execute(
        "insert into openorc.github_webhook_deliveries "
        "(id, delivery_guid, event_name, action, classification, routing_target, "
        "routing_resolution, github_installation_id, github_repository_id, "
        "github_issue_number) values (%s, %s, 'issues', 'edited', 'relevant', %s, "
        "'resolved', %s, %s, 42)",
        (
            delivery_id,
            f"guid-{uuid.uuid4()}",
            routing_target,
            external_installation_id,
            github_repository_id,
        ),
    )
    route_id = uuid.uuid4()
    writer.execute(
        "insert into openorc.github_webhook_delivery_routes "
        "(id, delivery_id, workspace_id, repository_id) values (%s, %s, %s, %s)",
        (route_id, delivery_id, workspace_id, repository_id),
    )
    return delivery_id, route_id


def _settle_route(writer: Connection[Any], route_id: uuid.UUID, outcome: str) -> None:
    writer.execute(
        "update openorc.github_webhook_delivery_routes "
        "set resolved_at = now(), settlement_outcome = %s where id = %s and resolved_at is null",
        (outcome, route_id),
    )


def test_route_settlement_publishes_the_repository_hint_exactly_when_authorized(
    migrated_database: str,
) -> None:
    collector = _RouteCollector(migrated_database)
    try:
        with connect(migrated_database, autocommit=True) as writer:
            profile_id = _insert_profile(writer)
            workspace_id = _insert_workspace(writer, owner_profile_id=profile_id)
            _installation_id = _insert_installation(writer, workspace_id=workspace_id)
            repository_id = _insert_repository(
                writer, workspace_id=workspace_id, github_installation_id=_installation_id
            )
            collector.quiesce()

            # Authorized reconciled issue-state settlement: the repository
            # hint publishes for the exact bound subject.
            _delivery, route_id = _seed_delivery_and_route(
                writer,
                workspace_id=workspace_id,
                repository_id=repository_id,
                routing_target="issue_state",
            )
            _settle_route(writer, route_id, "reconciled")
            payloads = collector.quiesce()
            assert payloads != []
            # The exact authorized envelope: the repository-scope hint for
            # the EXACT bound Workspace and Repository — never a workspace-
            # only or foreign-scope publication.
            decoded = [decode_notification_payload(payload) for payload in payloads]
            assert (workspace_id, NotificationResourceType.REPOSITORY, repository_id) in {
                (hint.workspace_id, hint.resource_type, hint.resource_id)
                for hint in decoded
                if isinstance(hint, DataChangedNotification)
            }

            # A declined settlement never publishes.
            _delivery, declined_route = _seed_delivery_and_route(
                writer,
                workspace_id=workspace_id,
                repository_id=repository_id,
                routing_target="issue_state",
            )
            _settle_route(writer, declined_route, "declined")
            assert collector.quiesce() == []

            # A stale settlement — the delivery's stable repository identity
            # no longer matches the current binding — never publishes.
            _delivery, stale_route = _seed_delivery_and_route(
                writer,
                workspace_id=workspace_id,
                repository_id=repository_id,
                routing_target="issue_state",
                github_repository_id=77_000_099,
            )  # the delivery's stable repository identity is foreign
            _settle_route(writer, stale_route, "reconciled")
            assert collector.quiesce() == []

            # A non-issue-state route never publishes, even when reconciled.
            _delivery, metadata_route = _seed_delivery_and_route(
                writer,
                workspace_id=workspace_id,
                repository_id=repository_id,
                routing_target="repository_metadata",
            )
            _settle_route(writer, metadata_route, "reconciled")
            assert collector.quiesce() == []
    finally:
        collector.close()
