"""Lifespan tests for the MCP event delivery engine (issue #529).

The serving lifespan owns exactly one MCP event delivery engine per serving
process, and only when the MCP transport is enabled, in either execution
mode — never at import or factory construction. Module-level factory seams
inject deterministic fakes for both the notification listener and the
delivery engine; no database and no real connection is touched. The
engine's entire started lifetime is enclosed by the listener's cleanup
boundary, and the engine is disposed FIRST — before the MCP session
manager's exit stack closes and the listener stops.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest
from fastapi.testclient import TestClient

from openorc.api import app as app_module
from openorc.api.app import create_app
from openorc.api.mcp import build_mcp_surface
from openorc.config import ExecutionMode, Settings
from openorc.observability import shutdown_observability
from openorc.workers.invocation import OperationDependencies
from tests.conftest import install_startup_recovery_dependencies
from tests.test_services_task_detached_turn_observation import (
    ScriptedConnection,
    _pool,
    _sql_has,
)

_RESOURCE = "https://mcp.example.com/mcp"
_PROJECT_URL = "https://issuer.example.com"


class FakeDeliveryEngine:
    """Deterministic lifespan seam: records composition/start/dispose order."""

    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.start_calls = 0
        self.dispose_calls = 0

    def start(self) -> None:
        self.start_calls += 1
        self._events.append("engine-start")

    def dispose(self) -> None:
        self.dispose_calls += 1
        self._events.append("engine-dispose")


class FakeNotificationListener:
    """The established deterministic listener seam, ordering-aware."""

    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.start_calls = 0
        self.stop_calls = 0
        self.built_with: list[Settings] = []

    def start(self) -> None:
        self.start_calls += 1
        self._events.append("listener-start")

    def stop(self) -> None:
        self.stop_calls += 1
        self._events.append("listener-stop")


def _install_seams(
    monkeypatch: pytest.MonkeyPatch, settings: Settings, events: list[str]
) -> tuple[FakeNotificationListener, list[FakeDeliveryEngine]]:
    listener = FakeNotificationListener(events)

    def listener_factory(built_settings: Settings) -> FakeNotificationListener:
        listener.built_with.append(built_settings)
        return listener

    built: list[FakeDeliveryEngine] = []

    def engine_factory(built_settings: Settings, _listener: object) -> FakeDeliveryEngine:
        assert built_settings is settings
        engine = FakeDeliveryEngine(events)
        built.append(engine)
        return engine

    monkeypatch.setattr(app_module, "_build_notification_listener", listener_factory, raising=True)
    monkeypatch.setattr(
        app_module, "_build_mcp_event_delivery_engine", engine_factory, raising=True
    )
    return listener, built


def _mcp_settings(settings_factory: Callable[..., Settings]) -> Settings:
    return settings_factory(
        supabase_url=_PROJECT_URL,
        mcp_resource_url=_RESOURCE,
    )


def test_no_delivery_engine_is_composed_without_the_mcp_transport(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = settings_factory()
    _install_seams(monkeypatch, settings, [])
    install_startup_recovery_dependencies(monkeypatch, settings)
    app = create_app(settings)

    with TestClient(app):
        pass

    assert getattr(app.state, "mcp_event_delivery_engine", "missing") is None
    shutdown_observability()


def test_the_engine_is_composed_once_in_regular_mode_and_disposed_first(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    settings = _mcp_settings(settings_factory)
    listener, built = _install_seams(monkeypatch, settings, events)
    install_startup_recovery_dependencies(monkeypatch, settings)
    app = create_app(settings)

    with TestClient(app) as client:
        engine = app.state.mcp_event_delivery_engine
        assert isinstance(engine, FakeDeliveryEngine)
        assert built == [engine]
        assert engine.start_calls == 1
        assert listener.built_with == [settings]
        assert client.get("/healthz").status_code == 200

    assert engine.dispose_calls == 1
    assert events == [
        "listener-start",
        "engine-start",
        "engine-dispose",
        "listener-stop",
    ]
    shutdown_observability()


def test_the_engine_is_composed_once_in_queue_mode_and_disposed_first(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    conn = ScriptedConnection()
    conn.on_repeat(
        _sql_has("from openorc.task_hub_run_receipts r", "limit %s"),
        [],
    )
    settings = _mcp_settings(settings_factory)  # placeholder, replaced below
    settings = settings_factory(
        supabase_url=_PROJECT_URL,
        mcp_resource_url=_RESOURCE,
        execution_mode=ExecutionMode.QUEUE,
        valkey_url="redis://127.0.0.1:6379/9",
        queue_observer_registration_url="http://127.0.0.1:3999",
        queue_observer_registration_secret="deployment-registration-secret",
    )
    monkeypatch.setattr(
        app_module,
        "build_default_operation_dependencies",
        lambda _settings: OperationDependencies(
            settings=_settings,
            database_pool_provider=lambda _s: _pool(conn),
        ),
        raising=True,
    )
    listener, built = _install_seams(monkeypatch, settings, events)
    app = create_app(settings)

    with TestClient(app):
        engine = app.state.mcp_event_delivery_engine
        assert built == [engine]
        assert engine.start_calls == 1

    assert engine.dispose_calls == 1
    assert events.index("engine-dispose") < events.index("listener-stop")
    shutdown_observability()


def test_a_startup_failure_still_disposes_the_engine(
    settings_factory: Callable[..., Settings],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    settings = _mcp_settings(settings_factory)
    _install_seams(monkeypatch, settings, events)

    def raising_dependencies(_settings: Settings) -> OperationDependencies:
        raise RuntimeError("dependencies unavailable")

    monkeypatch.setattr(
        app_module,
        "build_default_operation_dependencies",
        raising_dependencies,
        raising=True,
    )
    app = create_app(settings)
    # The direct drive must bind the same MCP surface create_app resolved,
    # otherwise the engine composition (the subject under test) never runs.
    surface = build_mcp_surface(settings)
    assert surface is not None

    async def drive() -> None:
        async with app_module._serving_lifespan(settings, surface)(app):
            pass  # never reached: initialization raises

    with pytest.raises(RuntimeError, match="dependencies unavailable"):
        asyncio.run(drive())

    # The engine's entire started lifetime is enclosed by the cleanup
    # boundary: the startup failure after start() still reaches the dispose,
    # ordered before the listener's clean stop.
    assert events == [
        "listener-start",
        "engine-start",
        "engine-dispose",
        "listener-stop",
    ]
    shutdown_observability()
