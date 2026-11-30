"""Deterministic tests for the Connection discovery service (issue #409).

The ordinary suite cannot execute Postgres or a live runtime: the
authorization/eligibility seam is monkeypatched with recorded doubles and
the deferred discovery attachment factory leases fake capabilities. The
covered contract: command shape validated before any database work; the
authorization preflight (account-operational barrier + exact
Profile/Workspace/Connection ownership) completing strictly before any
runtime I/O; the eligibility classification (non-Cline = unsupported
conflict, disabled = not-attachable conflict) refusing with no native call
at all; the duck-typed fail-closed capability check; the stable safe
unsupported/unavailable distinction; opaque provider identifiers preserved
verbatim; the honest empty catalog; and lease disposal on every exit path.
No audit event, no durable record, and no session prerequisite exist
anywhere on this surface.
"""

from __future__ import annotations

import uuid
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast

import pytest

from openorc.adapters.agent_runtime.discovery import (
    ProviderDiscoveryUnavailableError,
    ProviderDiscoveryUnsupportedError,
    RuntimeProvider,
    RuntimeProviderModel,
)
from openorc.domain.connections import AdapterType
from openorc.persistence.pool import DatabasePool
from openorc.services import connection_discovery as discovery_module
from openorc.services.errors import (
    ConflictError,
    ExternalOperationFailedError,
    InvalidCommandError,
    NotFoundError,
)

_UNSUPPORTED_MESSAGE = "the addressed connection's runtime does not support provider discovery"
_UNAVAILABLE_MESSAGE = "provider discovery is currently unavailable for the addressed connection"

_PROFILE_ID = uuid.uuid4()
_WORKSPACE_ID = uuid.uuid4()
_CONNECTION_ID = uuid.uuid4()


def _connection(*, adapter: Any = AdapterType.CLINE, enabled: bool = True) -> SimpleNamespace:
    return SimpleNamespace(adapter=adapter, enabled=enabled)


def _pool() -> DatabasePool:
    """A pool double: the patched seam never touches it."""
    return cast(DatabasePool, object())


class _Wiring:
    """The monkeypatched authorization seam with call records."""

    def __init__(self) -> None:
        self.account_calls = 0
        self.connection_calls: list[tuple[Any, Any, Any]] = []


def _wire(
    monkeypatch: pytest.MonkeyPatch,
    *,
    connection: Any,
    connection_error: Exception | None = None,
) -> _Wiring:
    wiring = _Wiring()

    @contextmanager
    def _fake_tx(pool: Any) -> Any:
        yield pool

    monkeypatch.setattr(discovery_module, "composed_transaction", _fake_tx)
    monkeypatch.setattr(
        discovery_module,
        "require_account_operational",
        lambda pool, *, profile_id: setattr(wiring, "account_calls", wiring.account_calls + 1),
    )

    def _scoped(pool: Any, *, profile_id: Any, workspace_id: Any, connection_id: Any) -> Any:
        if connection_error is not None:
            raise connection_error
        wiring.connection_calls.append((profile_id, workspace_id, connection_id))
        return connection

    monkeypatch.setattr(discovery_module, "require_workspace_connection", _scoped)
    return wiring


class _FakeCapability:
    """A supported discovery capability double with scripted outcomes."""

    def __init__(
        self,
        providers: list[RuntimeProvider] | Exception | None = None,
        models: list[RuntimeProviderModel] | Exception | None = None,
    ) -> None:
        self._providers = providers
        self._models = models
        self.provider_calls: list[str] = []
        self.released = 0

    def list_providers(self) -> list[RuntimeProvider]:
        if isinstance(self._providers, Exception):
            raise self._providers
        return list(self._providers or [])

    def list_provider_models(self, provider_id: str) -> list[RuntimeProviderModel]:
        self.provider_calls.append(provider_id)
        if isinstance(self._models, Exception):
            raise self._models
        return list(self._models or [])


class _RecordingFactory:
    """The deferred attachment factory double: records and leases fakes."""

    def __init__(self, capability: Any) -> None:
        self._capability = capability
        self.acquired = 0

    def __call__(self) -> Any:
        self.acquired += 1

        @contextmanager
        def lease() -> Any:
            try:
                yield self._capability
            finally:
                self._capability.released += 1

        return lease()


def _provider(identifier: str = "anthropic") -> RuntimeProvider:
    return RuntimeProvider(
        id=identifier, name="Anthropic", enabled=True, configured=True, model_count=2
    )


def _model(identifier: str = "anthropic/claude-3") -> RuntimeProviderModel:
    return RuntimeProviderModel(
        id=identifier,
        name="Claude 3",
        description=None,
        context_window=200000,
        supports_attachments=None,
        supports_vision=None,
        supports_reasoning=None,
        operation=None,
        operation_modes=None,
        input_modalities=None,
        output_modalities=None,
    )


def test_providers_authorization_precedes_the_read_and_projects_verbatim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wiring = _wire(monkeypatch, connection=_connection())
    capability = _FakeCapability(providers=[_provider()])
    factory = _RecordingFactory(capability)

    providers = discovery_module.list_workspace_connection_providers(
        _pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        connection_id=_CONNECTION_ID,
        runtime_attachment=factory,
    )

    assert providers == [_provider()]
    # The exact authenticated scope was authorized exactly once, strictly
    # before the single capability acquisition and read.
    assert wiring.account_calls == 1
    assert wiring.connection_calls == [(_PROFILE_ID, _WORKSPACE_ID, _CONNECTION_ID)]
    assert factory.acquired == 1
    assert capability.released == 1


def test_models_forward_the_opaque_provider_identifier_verbatim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection())
    opaque = "openrouter/anthropic/claude-3.5"
    capability = _FakeCapability(models=[_model(opaque)])
    factory = _RecordingFactory(capability)

    models = discovery_module.list_workspace_connection_provider_models(
        _pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        connection_id=_CONNECTION_ID,
        provider_id=opaque,
        runtime_attachment=factory,
    )

    assert models == [_model(opaque)]
    assert capability.provider_calls == [opaque]


def test_an_empty_catalog_is_the_honest_success(monkeypatch: pytest.MonkeyPatch) -> None:
    _wire(monkeypatch, connection=_connection())
    capability = _FakeCapability(providers=[], models=[])
    factory = _RecordingFactory(capability)

    providers = discovery_module.list_workspace_connection_providers(
        _pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        connection_id=_CONNECTION_ID,
        runtime_attachment=factory,
    )
    models = discovery_module.list_workspace_connection_provider_models(
        _pool(),
        profile_id=_PROFILE_ID,
        workspace_id=_WORKSPACE_ID,
        connection_id=_CONNECTION_ID,
        provider_id="empty-provider",
        runtime_attachment=factory,
    )

    assert providers == []
    assert models == []


def test_a_non_cline_connection_is_unsupported_with_no_native_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection(adapter="not-a-runtime"))
    factory = _RecordingFactory(_FakeCapability())

    with pytest.raises(ConflictError) as providers_error:
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )

    assert str(providers_error.value) == _UNSUPPORTED_MESSAGE
    assert factory.acquired == 0  # no native effect on rejected access


def test_a_disabled_connection_is_the_not_attachable_conflict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection(enabled=False))
    factory = _RecordingFactory(_FakeCapability())

    with pytest.raises(ConflictError) as error:
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )

    assert str(error.value) == "the addressed connection is not an enabled cline connection"
    assert factory.acquired == 0


def test_a_missing_or_foreign_connection_is_the_uniform_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(
        monkeypatch,
        connection=_connection(),
        connection_error=NotFoundError(
            "the requested connection is not available in this workspace"
        ),
    )
    factory = _RecordingFactory(_FakeCapability())

    with pytest.raises(NotFoundError):
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )

    assert factory.acquired == 0


def test_a_capability_without_the_methods_fails_closed_unsupported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection())
    capability = SimpleNamespace(released=0)
    factory = _RecordingFactory(capability)

    with pytest.raises(ConflictError) as error:
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )

    assert str(error.value) == _UNSUPPORTED_MESSAGE
    assert capability.released == 1  # the lease still disposed


def test_an_unavailable_read_maps_to_the_stable_safe_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection())
    capability = _FakeCapability(
        providers=ProviderDiscoveryUnavailableError(),
        models=ProviderDiscoveryUnavailableError(),
    )
    factory = _RecordingFactory(capability)

    with pytest.raises(ExternalOperationFailedError) as providers_error:
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )
    with pytest.raises(ExternalOperationFailedError) as models_error:
        discovery_module.list_workspace_connection_provider_models(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            provider_id="anthropic",
            runtime_attachment=factory,
        )

    assert str(providers_error.value) == _UNAVAILABLE_MESSAGE
    assert str(models_error.value) == _UNAVAILABLE_MESSAGE
    # The lease still disposed on the exceptional exit path.
    assert capability.released == 2


def test_an_unsupported_runtime_declaration_maps_to_the_conflict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wire(monkeypatch, connection=_connection())
    factory = _RecordingFactory(_FakeCapability(providers=ProviderDiscoveryUnsupportedError()))

    with pytest.raises(ConflictError) as error:
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )

    assert str(error.value) == _UNSUPPORTED_MESSAGE


def test_malformed_commands_are_rejected_before_any_authorization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wiring = _wire(monkeypatch, connection=_connection())
    factory = _RecordingFactory(_FakeCapability())

    with pytest.raises(InvalidCommandError):
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=cast(uuid.UUID, "not-a-uuid"),
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=factory,
        )
    with pytest.raises(InvalidCommandError):
        discovery_module.list_workspace_connection_provider_models(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            provider_id="   ",
            runtime_attachment=factory,
        )
    with pytest.raises(InvalidCommandError):
        discovery_module.list_workspace_connection_providers(
            _pool(),
            profile_id=_PROFILE_ID,
            workspace_id=_WORKSPACE_ID,
            connection_id=_CONNECTION_ID,
            runtime_attachment=cast(Any, object()),  # not callable
        )

    # No authorization read and no native acquisition ever happened.
    assert wiring.account_calls == 0
    assert factory.acquired == 0
