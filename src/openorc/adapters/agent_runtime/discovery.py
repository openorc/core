"""The optional runtime-neutral provider/model discovery capability (issue #409).

Beside the universal ``AgentRuntimeAdapter`` contract — never expanding its
three required blocking v1 operations — concrete adapters may implement the
provider/model discovery capability structurally: authorized, read-only,
session-independent listing of the runtime's currently visible providers and
one provider's models, projected into small neutral record shapes for
Connection-scoped role selection. The capability is deliberately optional in
the universal runtime integration and required for supported Cline v1; a
runtime without it keeps provider/model selection opaque (issue #433's
configured identifiers stay authoritative either way).

Discovery is a pure read of runtime-owned provider state: it takes no
external effect, creates no session, records nothing durable, and never
implies inference readiness or usability. The projection is an allowlist —
identifiers, names, and the native model facts the runtime itself declares —
never credentials, configuration values, raw native payloads, or promotional
metadata. Absent optional facts project as ``None``, never as invented
false/zero values, and the runtime's own ordering is retained.

Failure classification is compact: ``ProviderDiscoveryUnsupportedError``
means the addressed runtime does not offer the capability at all (a durable
configuration fact, decided before any runtime I/O), while
``ProviderDiscoveryUnavailableError`` means discovery was offered but this
read failed (native provider errors, attachment/transport failures, or
malformed native responses). The distinction is the only workflow-relevant
fact; no native error text ever crosses this boundary.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from openorc.adapters.agent_runtime.errors import AgentRuntimeError

__all__ = [
    "ProviderDiscoveryUnavailableError",
    "ProviderDiscoveryUnsupportedError",
    "ProviderModelDiscovery",
    "RuntimeProvider",
    "RuntimeProviderModel",
]


def _require_nonblank_identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _optional_string(value: object, field: str) -> str | None:
    """Absent projects as None; a present value must carry its declared
    type verbatim — a malformed declared value is never rewritten."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field} must be None or a string")
    return value


def _optional_boolean(value: object, field: str) -> bool | None:
    if value is None:
        return None
    if not isinstance(value, bool):
        raise ValueError(f"{field} must be None or a boolean")
    return value


def _optional_integer(value: object, field: str) -> int | None:
    if value is None:
        return None
    if type(value) is not int:
        raise ValueError(f"{field} must be None or an integer")
    return value


def _optional_non_negative_integer(value: object, field: str) -> int | None:
    if value is None:
        return None
    if type(value) is not int or value < 0:
        raise ValueError(f"{field} must be None or a non-negative integer")
    return value


def _optional_string_values(value: object, field: str) -> tuple[str, ...] | None:
    if value is None:
        return None
    if not isinstance(value, (list, tuple)):
        raise ValueError(f"{field} must be None or a sequence of strings")
    for element in value:
        if not isinstance(element, str):
            raise ValueError(f"{field} must be None or a sequence of strings")


@dataclass(frozen=True)
class RuntimeProvider:
    """One projected provider of the runtime's currently visible catalog.

    ``id`` and ``name`` are the runtime's own opaque identifiers preserved
    verbatim; ``enabled`` and ``configured`` are the runtime's own boolean
    state facts; ``model_count`` is the runtime's own count of the
    provider's models when it declares one (``None`` when absent — never
    invented zero). A provider fact outside its declared type is a
    malformed native response, never silently rewritten.
    """

    id: str
    name: str
    enabled: bool
    configured: bool
    model_count: int | None

    def __post_init__(self) -> None:
        _require_nonblank_identifier(self.id, "RuntimeProvider.id")
        _require_nonblank_identifier(self.name, "RuntimeProvider.name")
        if not isinstance(self.enabled, bool):
            raise ValueError("RuntimeProvider.enabled must be a boolean")
        if not isinstance(self.configured, bool):
            raise ValueError("RuntimeProvider.configured must be a boolean")
        _optional_non_negative_integer(self.model_count, "RuntimeProvider.model_count")


@dataclass(frozen=True)
class RuntimeProviderModel:
    """One projected model of one provider's runtime-visible catalog.

    ``id`` and ``name`` are the runtime's own opaque identifiers preserved
    verbatim. Every other field is an optional native model fact projected
    with the runtime's own type and meaning, or ``None`` when the runtime
    declares no value — never an invented default. A present fact outside
    its declared type is a malformed native response, never silently
    rewritten. ``operation``, ``operation_modes``, ``input_modalities``, and
    ``output_modalities`` carry the runtime's own category tokens verbatim.
    """

    id: str
    name: str
    description: str | None
    context_window: int | None
    supports_attachments: bool | None
    supports_vision: bool | None
    supports_reasoning: bool | None
    operation: str | None
    operation_modes: tuple[str, ...] | None
    input_modalities: tuple[str, ...] | None
    output_modalities: tuple[str, ...] | None

    def __post_init__(self) -> None:
        _require_nonblank_identifier(self.id, "RuntimeProviderModel.id")
        _require_nonblank_identifier(self.name, "RuntimeProviderModel.name")
        _optional_string(self.description, "RuntimeProviderModel.description")
        _optional_integer(self.context_window, "RuntimeProviderModel.context_window")
        _optional_boolean(self.supports_attachments, "RuntimeProviderModel.supports_attachments")
        _optional_boolean(self.supports_vision, "RuntimeProviderModel.supports_vision")
        _optional_boolean(self.supports_reasoning, "RuntimeProviderModel.supports_reasoning")
        _optional_string(self.operation, "RuntimeProviderModel.operation")
        _optional_string_values(self.operation_modes, "RuntimeProviderModel.operation_modes")
        _optional_string_values(self.input_modalities, "RuntimeProviderModel.input_modalities")
        _optional_string_values(self.output_modalities, "RuntimeProviderModel.output_modalities")


class ProviderModelDiscovery(Protocol):
    """Structural protocol of the optional provider/model discovery capability.

    Concrete adapters implement the two capability methods (the universal
    ``AgentRuntimeAdapter`` surface is never expanded); application services
    duck-type the capability fail-closed before reading.
    """

    def list_providers(self) -> list[RuntimeProvider]:
        """Project the runtime's currently visible providers, in native order."""
        ...

    def list_provider_models(self, provider_id: str) -> list[RuntimeProviderModel]:
        """Project one addressed provider's currently visible models, in
        native order."""
        ...


class ProviderDiscoveryUnsupportedError(AgentRuntimeError):
    """The addressed runtime does not offer provider/model discovery.

    A durable configuration fact decided before any runtime I/O: the
    capability is absent or the runtime declared it unsupported. Distinct
    from unavailability — nothing was attempted against the runtime.
    """


class ProviderDiscoveryUnavailableError(AgentRuntimeError):
    """Discovery was offered but this read did not succeed.

    A native provider error, an attachment/transport failure, or a
    malformed/unattributable native response. Purely read-only: no external
    effect exists to be uncertain about, so every such failure classifies
    as unavailable, never as fabricated empty evidence.
    """
