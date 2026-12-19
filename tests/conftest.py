"""Shared fixtures for OpenOrc tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from openorc.config import ExecutionMode, Settings

_TEST_SETTINGS: dict[str, Any] = {
    "environment": "test",
    "api_host": "127.0.0.1",
    "api_port": 3999,
    "api_reload": False,
    "valkey_url": "redis://127.0.0.1:6379/0",
    "database_url": "postgresql://postgres:postgres@127.0.0.1:54322/postgres",
    "db_pool_min": 1,
    "db_pool_max": 5,
    "db_pool_timeout": 5.0,
}


@pytest.fixture
def settings_factory() -> Callable[..., Settings]:
    """Return a factory that builds test Settings with optional overrides."""

    def factory(**overrides: Any) -> Settings:
        kwargs: dict[str, Any] = dict(_TEST_SETTINGS)
        kwargs.update(overrides)
        return Settings(**kwargs)

    return factory


def install_startup_recovery_dependencies(
    monkeypatch: pytest.MonkeyPatch, settings: Settings
) -> None:
    """Bind deterministic startup dependencies for a serving lifespan.

    Deterministic tests that enter the application lifespan must inject
    fakes for the startup dependencies, including the workflow-recovery
    database access: request-level mocking alone leaves the F11 Task-queue
    and F12 authorized-retry recovery passes acquiring a real process-local
    pool connection against unavailable infrastructure and blocking on the
    configured pool timeout (twice per lifespan). The installer wires the
    mode-appropriate providers exactly as the real composition root does —
    the executor, observation host, and submitter binding stay real — and
    swaps only the database pool for a scripted connection whose
    startup-recovery enumerations answer with no candidates. Any other
    unscripted pool use fails loudly instead of silently touching
    infrastructure. Lifespan tests whose subject is recovery, timeout, or
    failure behavior script their own candidates and never use this helper.
    """
    from openorc.api import app as app_module
    from openorc.workers.invocation import (
        LateBoundDetachedTurnObserver,
        LateBoundProcessSubmitter,
        OperationDependencies,
        QueueDetachedTurnObserverRegistration,
        RQQueueOperationSubmission,
    )
    from tests.test_services_task_detached_turn_observation import (
        ScriptedConnection,
        _pool,
        _sql_has,
    )

    connection = ScriptedConnection()
    # The queue-mode durable restart reconciliation (issue #346) reads the
    # outstanding hub-run receipts; the F11 Task-queue recovery (issue #257)
    # enumerates queued Tasks and unclaimed planning-bootstrap handoffs; the
    # F12 authorized-retry recovery (issue #316) enumerates the outstanding
    # authorized-retry attempts. A freshly restarted process with no durable
    # work finds no candidates in any of them.
    connection.on_repeat(
        _sql_has("from openorc.task_hub_run_receipts r", "limit %s"),
        [],
    )
    connection.on_repeat(_sql_has("select distinct workspace_id from openorc.tasks"), [])
    connection.on_repeat(_sql_has("planning_bootstrap_claim_token is null"), [])
    connection.on_repeat(_sql_has("from openorc.operational_failure_attempts a"), [])

    if settings.execution_mode is ExecutionMode.REGULAR:
        continuation_provider: Any = LateBoundProcessSubmitter()
        observer_provider: Any = LateBoundDetachedTurnObserver()
    else:
        continuation_provider = RQQueueOperationSubmission
        observer_provider = QueueDetachedTurnObserverRegistration()
    monkeypatch.setattr(
        app_module,
        "build_default_operation_dependencies",
        lambda _settings: OperationDependencies(
            settings=settings,
            database_pool_provider=lambda _pool_settings: _pool(connection),
            continuation_submitter_provider=continuation_provider,
            detached_turn_observer_provider=observer_provider,
        ),
        raising=True,
    )
