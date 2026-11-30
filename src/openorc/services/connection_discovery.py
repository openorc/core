"""Connection-scoped provider/model discovery application service (issue #409).

The shared, client-independent discovery use cases behind the two public
Connection-scoped read routes: the authorized Owner lists the addressed
Connection runtime's currently visible providers and one provider's models
for role selection. The typed role-binding runtime configuration (issue
#433) stays the sole selection authority — discovery never writes, never
mutates a binding, and a saved opaque provider/model pair never depends on
catalog membership or on discovery succeeding here.

Authorization and composition: the account-operational barrier and the
exact authenticated Profile/Workspace/Connection ownership resolve first in
one short transaction that closes strictly before any runtime I/O; the
Connection is then classified against the established eligibility guards
(a non-Cline adapter is an unsupported-discovery conflict, a disabled
Connection is the established not-attachable conflict). The runtime's
discovery capability is acquired through the deferred attachment factory
exactly like the conversation projection acquires its adapter — the service
decides WHEN (strictly after authorization), the composition owns HOW — and
duck-typed fail-closed before reading.

The reads are pure observational runtime reads: no session prerequisite, no
Task state, no audit event, no durable record, and no external effect — so
an unauthorized or refused caller never causes any native call at all, and
a failed read is typed ``unavailable`` evidence, never a fabricated empty
list. Native provider/model facts arrive already projected to the neutral
allowlisted records by the adapter boundary; this service never interprets
raw native payloads and never surfaces native error text.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import Final, cast
from uuid import UUID

from openorc.adapters.agent_runtime.discovery import (
    ProviderDiscoveryUnavailableError,
    ProviderDiscoveryUnsupportedError,
    ProviderModelDiscovery,
    RuntimeProvider,
    RuntimeProviderModel,
)
from openorc.domain.connections import AdapterType
from openorc.observability import annotate_span, application_span
from openorc.persistence.pool import DatabasePool
from openorc.services.cline_attachment import build_cline_discovery_factory
from openorc.services.errors import ConflictError, ExternalOperationFailedError, InvalidCommandError
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import require_workspace_connection

__all__ = [
    "DiscoveryRuntimeAttachmentFactory",
    "list_workspace_connection_provider_models",
    "list_workspace_connection_providers",
]

_TRACER_SCOPE: Final = "openorc.services.connection_discovery"
_PROVIDERS_SPAN_NAME: Final = "connection_discovery.list_workspace_connection_providers"
_MODELS_SPAN_NAME: Final = "connection_discovery.list_workspace_connection_provider_models"

# The stable safe unsupported-discovery conflict: a durable configuration
# fact about the addressed Connection's runtime, decided before any
# runtime I/O and never carrying native error text.
_UNSUPPORTED_MESSAGE: Final = (
    "the addressed connection's runtime does not support provider discovery"
)

# The stable safe unavailable-discovery failure: the read was offered and
# attempted but did not succeed (a native provider error, an
# attachment/transport failure, or a malformed native response); the
# native cause is never surfaced.
_UNAVAILABLE_MESSAGE: Final = (
    "provider discovery is currently unavailable for the addressed connection"
)

DiscoveryRuntimeAttachmentFactory = Callable[[], AbstractContextManager[ProviderModelDiscovery]]


def _require_uuid_command(value: object, name: str) -> UUID:
    """Reject a malformed command identifier before any read or effect."""
    if not isinstance(value, UUID):
        raise InvalidCommandError(f"{name} must be a UUID")
    return value


def _require_provider_id(value: object) -> str:
    """Reject a malformed provider identifier before any read or effect.

    Provider identifiers are opaque nonblank strings preserved verbatim;
    no shape beyond nonblankness is ever assumed."""
    if not isinstance(value, str) or not value.strip():
        raise InvalidCommandError("provider_id must be a non-empty string")
    return value


def _require_discovery_factory(value: object) -> DiscoveryRuntimeAttachmentFactory:
    """Require the deferred discovery attachment factory dependency."""
    if not callable(value):
        raise InvalidCommandError(
            "runtime_attachment must be a callable returning one discovery "
            "capability attachment context manager for the exact addressed Connection"
        )
    return cast(DiscoveryRuntimeAttachmentFactory, value)


def _require_supported_connection(adapter: object) -> None:
    """Classify the addressed Connection's runtime against discovery support.

    A non-Cline Connection is the stable unsupported-discovery conflict —
    a durable configuration fact decided before any runtime I/O — and a
    disabled Connection is the established not-attachable conflict. Both
    fail closed before any secret access, dial, or native call."""
    if adapter is not AdapterType.CLINE:
        raise ConflictError(_UNSUPPORTED_MESSAGE)


def _authorize(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    connection_id: UUID,
) -> None:
    """Run the shared authorization/eligibility preflight (issue #409).

    One short transaction closes strictly before any runtime I/O: the
    account-operational barrier, the exact authenticated
    Profile/Workspace/Connection ownership (uniform not-found for missing
    and cross-Workspace subjects), and the eligibility classification.
    Returns nothing — the attachment composition re-proves the durable
    eligibility fail-closed at acquisition time, so no between-reads
    configuration change can ever be guessed around."""
    with composed_transaction(pool) as transaction_pool:
        require_account_operational(transaction_pool, profile_id=profile_id)
        connection = require_workspace_connection(
            transaction_pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
        )
        _require_supported_connection(connection.adapter)
        if not connection.enabled:
            raise ConflictError("the addressed connection is not an enabled cline connection")


def _read_discovery(
    factory: DiscoveryRuntimeAttachmentFactory,
    read: Callable[[ProviderModelDiscovery], list[RuntimeProvider] | list[RuntimeProviderModel]],
) -> list[RuntimeProvider] | list[RuntimeProviderModel]:
    """Acquire the capability and run one observational discovery read.

    The capability is duck-typed fail-closed before any read: a runtime
    without the capability is the unsupported-discovery conflict, never an
    exception escaping as a server error. A typed unavailable outcome maps
    to the stable safe external-operation failure; no native error text or
    payload ever crosses."""
    with factory() as capability:
        list_providers = getattr(capability, "list_providers", None)
        list_provider_models = getattr(capability, "list_provider_models", None)
        if not callable(list_providers) or not callable(list_provider_models):
            raise ConflictError(_UNSUPPORTED_MESSAGE)
        reader = cast(ProviderModelDiscovery, capability)
        try:
            return read(reader)
        except ProviderDiscoveryUnavailableError as error:
            raise ExternalOperationFailedError(_UNAVAILABLE_MESSAGE) from error
        except ProviderDiscoveryUnsupportedError as error:
            raise ConflictError(_UNSUPPORTED_MESSAGE) from error


def list_workspace_connection_providers(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    connection_id: UUID,
    runtime_attachment: DiscoveryRuntimeAttachmentFactory | None = None,
) -> list[RuntimeProvider]:
    """List the addressed Connection runtime's currently visible providers.

    Authorization and eligibility complete strictly before any runtime I/O;
    the read itself is one pure observational session-independent capability
    call over the exact addressed Connection's current authenticated
    attachment. Success returns the runtime's own providers in native order
    — an empty list is an honest empty catalog — and no result ever implies
    inference readiness or usability. Nothing is recorded durably and no
    audit event exists."""
    with application_span(_TRACER_SCOPE, _PROVIDERS_SPAN_NAME) as span:
        # --- Phase 0: command shape (no I/O). ---
        _require_uuid_command(profile_id, "profile_id")
        _require_uuid_command(workspace_id, "workspace_id")
        _require_uuid_command(connection_id, "connection_id")
        factory = _require_discovery_factory(
            runtime_attachment
            if runtime_attachment is not None
            else build_cline_discovery_factory(
                pool, workspace_id=workspace_id, connection_id=connection_id
            )
        )
        annotate_span(
            span,
            operation=_PROVIDERS_SPAN_NAME,
            workspace_id=str(workspace_id),
            connection_id=str(connection_id),
        )

        # --- Phase 1: authorization and eligibility (one short
        # transaction, closed before any runtime I/O). ---
        _authorize(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
        )

        # --- Phase 2: the observational read (no transaction open). ---
        results = _read_discovery(factory, lambda reader: reader.list_providers())
        return cast("list[RuntimeProvider]", results)


def list_workspace_connection_provider_models(
    pool: DatabasePool,
    *,
    profile_id: UUID,
    workspace_id: UUID,
    connection_id: UUID,
    provider_id: str,
    runtime_attachment: DiscoveryRuntimeAttachmentFactory | None = None,
) -> list[RuntimeProviderModel]:
    """List one addressed provider's currently visible models.

    The provider identifier is the exact opaque nonblank string supplied by
    the caller, preserved verbatim and never validated against another
    native listing. Only the addressed provider's models are fetched. Same
    authorization, eligibility, observational, and failure disciplines as
    :func:`list_workspace_connection_providers`."""
    with application_span(_TRACER_SCOPE, _MODELS_SPAN_NAME) as span:
        # --- Phase 0: command shape (no I/O). ---
        _require_uuid_command(profile_id, "profile_id")
        _require_uuid_command(workspace_id, "workspace_id")
        _require_uuid_command(connection_id, "connection_id")
        provider_id = _require_provider_id(provider_id)
        factory = _require_discovery_factory(
            runtime_attachment
            if runtime_attachment is not None
            else build_cline_discovery_factory(
                pool, workspace_id=workspace_id, connection_id=connection_id
            )
        )
        annotate_span(
            span,
            operation=_MODELS_SPAN_NAME,
            workspace_id=str(workspace_id),
            connection_id=str(connection_id),
        )

        # --- Phase 1: authorization and eligibility (one short
        # transaction, closed before any runtime I/O). ---
        _authorize(
            pool,
            profile_id=profile_id,
            workspace_id=workspace_id,
            connection_id=connection_id,
        )

        # --- Phase 2: the observational read (no transaction open). ---
        results = _read_discovery(factory, lambda reader: reader.list_provider_models(provider_id))
        return cast("list[RuntimeProviderModel]", results)
