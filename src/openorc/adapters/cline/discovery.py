"""The Cline provider/model discovery capability (issue #409).

The concrete Cline implementation of the runtime-neutral optional
``ProviderModelDiscovery`` protocol
(:mod:`openorc.adapters.agent_runtime.discovery`): authorized, read-only,
session-independent reads of the attached runtime's currently visible
provider catalog and one provider's model catalog, consumed by the shared
Connection-scoped discovery service.

The reads run over the already-established ``ClineSdkBackend`` attachment —
this class never connects, reconnects, or manages transport state, never
creates or addresses a session, takes no send/reconstruction lock, and never
disturbs existing session/observer authority. The backend has already
projected the pinned public replies to the allowlisted typed facts
(``ClineProvider``/``ClineProviderModel``); this capability validates the
addressed provider identifier and projects those facts onto the neutral
records verbatim, preserving native order and treating every absent
optional fact as honestly unknown.

Failure discipline: the backend taxonomy is the only native boundary, so
only ``ClineSdkBackendError`` is translated. Discovery is purely
observational — no external effect exists to be uncertain about — so every
backend failure (a native provider error, an attachment/transport failure,
or a malformed/unattributed reply) classifies as
``ProviderDiscoveryUnavailableError``. The backend error object is
discarded and the normalized error is raised after the failing handler
exits, keeping ``__cause__`` and ``__context__`` empty; no raw payload,
credential, or provider-native diagnostic ever enters an error message,
span, or log. A malformed catalog is never reshaped into a partial or empty
answer.
"""

from __future__ import annotations

from typing import Final

from openorc.adapters.agent_runtime.discovery import (
    ProviderDiscoveryUnavailableError,
    RuntimeProvider,
    RuntimeProviderModel,
)
from openorc.adapters.cline.contract import ClineSdkBackend
from openorc.adapters.cline.errors import ClineSdkBackendError
from openorc.observability import annotate_span, application_span

__all__ = ["ClineProviderDiscovery"]

_TRACER_SCOPE: Final = "openorc.adapters.cline"
_LIST_PROVIDERS_SPAN_NAME: Final = "cline_discovery.list_providers"
_LIST_PROVIDER_MODELS_SPAN_NAME: Final = "cline_discovery.list_provider_models"

_UNAVAILABLE_MESSAGE: Final = (
    "the cline runtime's provider discovery read did not succeed; no result was fabricated"
)


class ClineProviderDiscovery:
    """The session-independent Cline discovery capability over one backend."""

    def __init__(self, backend: ClineSdkBackend) -> None:
        self._backend = backend

    def list_providers(self) -> list[RuntimeProvider]:
        """Project the runtime's currently visible providers, in native order."""
        with application_span(_TRACER_SCOPE, _LIST_PROVIDERS_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_PROVIDERS_SPAN_NAME)
            failure: ClineSdkBackendError | None = None
            try:
                providers = self._backend.list_providers()
            except ClineSdkBackendError as error:
                failure = error
            else:
                return [
                    RuntimeProvider(
                        id=provider.id,
                        name=provider.name,
                        enabled=provider.enabled,
                        configured=provider.configured,
                        model_count=provider.model_count,
                    )
                    for provider in providers
                ]
        assert failure is not None  # classified above
        # Raised after the failing handler exited: the backend error object
        # is discarded, so __cause__/__context__ stay clean.
        raise ProviderDiscoveryUnavailableError(_UNAVAILABLE_MESSAGE)

    def list_provider_models(self, provider_id: str) -> list[RuntimeProviderModel]:
        """Project one addressed provider's currently visible models, in
        native order.

        The identifier is the exact opaque nonblank string supplied by the
        caller, preserved verbatim; it is never validated against another
        native listing and never rewritten."""
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ValueError("provider_id must be a non-empty string")
        with application_span(_TRACER_SCOPE, _LIST_PROVIDER_MODELS_SPAN_NAME) as span:
            annotate_span(span, operation=_LIST_PROVIDER_MODELS_SPAN_NAME)
            failure: ClineSdkBackendError | None = None
            try:
                models = self._backend.list_provider_models(provider_id)
            except ClineSdkBackendError as error:
                failure = error
            else:
                return [
                    RuntimeProviderModel(
                        id=model.id,
                        name=model.name,
                        description=model.description,
                        context_window=model.context_window,
                        supports_attachments=model.supports_attachments,
                        supports_vision=model.supports_vision,
                        supports_reasoning=model.supports_reasoning,
                        operation=model.operation,
                        operation_modes=model.operation_modes,
                        input_modalities=model.input_modalities,
                        output_modalities=model.output_modalities,
                    )
                    for model in models
                ]
        assert failure is not None  # classified above
        # Raised after the failing handler exited: the backend error object
        # is discarded, so __cause__/__context__ stay clean.
        raise ProviderDiscoveryUnavailableError(_UNAVAILABLE_MESSAGE)
