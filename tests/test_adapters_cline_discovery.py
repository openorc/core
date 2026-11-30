"""Deterministic tests for the Cline provider/model discovery capability (issue #409).

``ClineProviderDiscovery`` is exercised over the deterministic fake backend
(``tests/fakes/cline_sdk_backend.py``): the neutral record projection with
verbatim identifiers and absent-optional-fact nulls, the conservative
unavailable classification of every backend failure (with the sanitized
empty exception chain), the opaque provider-identifier validation, and the
session independence of the reads — no session interaction, no send lock,
and no durable anything. Secret-bearing containment is proven one layer
down, at the bridge/Node projection and the typed backend values.
"""

from __future__ import annotations

import pytest

from openorc.adapters.agent_runtime.discovery import (
    ProviderDiscoveryUnavailableError,
    RuntimeProvider,
    RuntimeProviderModel,
)
from openorc.adapters.cline.discovery import ClineProviderDiscovery
from openorc.adapters.cline.errors import (
    ClineBackendUncertainOutcomeError,
    ClineRemoteAttachmentUnavailableError,
    ClineSdkBackendError,
    ClineSdkOperationRejectedError,
)
from openorc.adapters.cline.values import ClineProvider, ClineProviderModel
from tests.fakes.cline_sdk_backend import FakeClineSdkBackend


def _discovery(backend: FakeClineSdkBackend) -> ClineProviderDiscovery:
    return ClineProviderDiscovery(backend)


def test_the_capability_is_the_runtime_neutral_structural_protocol() -> None:
    discovery = _discovery(FakeClineSdkBackend())
    # Structural conformance: the shared service duck-types exactly these
    # methods fail-closed; no universal AgentRuntimeAdapter method is
    # required or present here.
    assert callable(getattr(discovery, "list_providers", None))
    assert callable(getattr(discovery, "list_provider_models", None))
    assert not hasattr(discovery, "send")
    assert not hasattr(discovery, "create_session")


def test_list_providers_projects_the_native_facts_verbatim_in_native_order() -> None:
    backend = FakeClineSdkBackend()
    backend.queue_list_providers(
        [
            ClineProvider(
                id="anthropic", name="Anthropic", enabled=True, configured=True, model_count=12
            ),
            ClineProvider(
                id="bare", name="Bare", enabled=False, configured=False, model_count=None
            ),
        ]
    )
    providers = _discovery(backend).list_providers()
    assert providers == [
        RuntimeProvider(
            id="anthropic", name="Anthropic", enabled=True, configured=True, model_count=12
        ),
        RuntimeProvider(id="bare", name="Bare", enabled=False, configured=False, model_count=None),
    ]
    # The read is session-independent: no session was ever addressed.
    assert [call.operation for call in backend.calls()] == ["list_providers"]
    assert all(call.session_id is None for call in backend.calls())


def test_list_provider_models_projects_the_native_facts_and_absent_nulls() -> None:
    backend = FakeClineSdkBackend()
    backend.queue_list_provider_models(
        "openrouter/anthropic/claude-3",
        [
            ClineProviderModel(
                id="openrouter/anthropic/claude-3",
                name="Claude 3",
                description="balanced",
                context_window=200000,
                supports_attachments=True,
                supports_vision=True,
                supports_reasoning=False,
                operation="completion",
                operation_modes=("plan", "act"),
                input_modalities=("text", "image"),
                output_modalities=("text",),
            ),
            ClineProviderModel(
                id="m2",
                name="Minimal",
                description=None,
                context_window=None,
                supports_attachments=None,
                supports_vision=None,
                supports_reasoning=None,
                operation=None,
                operation_modes=None,
                input_modalities=None,
                output_modalities=None,
            ),
        ],
    )
    models = _discovery(backend).list_provider_models("openrouter/anthropic/claude-3")
    assert models[0] == RuntimeProviderModel(
        id="openrouter/anthropic/claude-3",
        name="Claude 3",
        description="balanced",
        context_window=200000,
        supports_attachments=True,
        supports_vision=True,
        supports_reasoning=False,
        operation="completion",
        operation_modes=("plan", "act"),
        input_modalities=("text", "image"),
        output_modalities=("text",),
    )
    assert models[1].context_window is None
    assert models[1].supports_attachments is None
    assert models[1].operation_modes is None
    # The exact opaque identifier was forwarded verbatim, once.
    assert [call.provider_id for call in backend.calls()] == ["openrouter/anthropic/claude-3"]


@pytest.mark.parametrize(
    "failure",
    [
        ClineBackendUncertainOutcomeError(),
        ClineRemoteAttachmentUnavailableError(),
        ClineSdkOperationRejectedError("provider_error"),
    ],
)
def test_every_backend_failure_classifies_as_unavailable_with_a_clean_chain(
    failure: ClineSdkBackendError,
) -> None:
    backend = FakeClineSdkBackend()
    backend.queue_list_providers(failure)
    backend.queue_list_provider_models("anthropic", failure)
    discovery = _discovery(backend)
    with pytest.raises(ProviderDiscoveryUnavailableError) as providers_error:
        discovery.list_providers()
    with pytest.raises(ProviderDiscoveryUnavailableError) as models_error:
        discovery.list_provider_models("anthropic")
    # The backend error object is discarded: no native text or chain leaks
    # through __cause__/__context__, and the message is the stable safe one.
    for error in (providers_error.value, models_error.value):
        assert error.__cause__ is None
        assert error.__context__ is None
        assert "provider_error" not in str(error)
        assert str(error) == (
            "the cline runtime's provider discovery read did not succeed; no result was fabricated"
        )


def test_a_blank_provider_identifier_is_rejected_before_any_backend_call() -> None:
    backend = FakeClineSdkBackend()
    discovery = _discovery(backend)
    with pytest.raises(ValueError):
        discovery.list_provider_models("   ")
    with pytest.raises(ValueError):
        discovery.list_provider_models("")  # type: ignore[arg-type]
    assert backend.calls() == ()
